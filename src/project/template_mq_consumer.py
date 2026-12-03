import copy
import functools
import json
import os
from abc import ABC, abstractmethod
from concurrent.futures import ThreadPoolExecutor
from threading import Thread
import time

from adapter.mq_manager import AMQPConnectionError, MqManager, StreamLostError
from modules.pipeline_types import (
    DatabaseError,
    DeliveryAction,
    InvalidStateTransitionError,
    PreconditionError,
    RateLimiterUnavailableError,
    RecordNotFoundError,
    TaskOutcome,
    TaskResult,
    UncertainSideEffectError,
    ValidationError,
)
from utils.config import BaseConfig, MessageQueue
from utils.logger import StageEventLogger, setup_logger
from utils.video_id import validate_video_id


class MqConsumerTemplate(ABC, Thread):
    def __init__(
        self,
        consume_queue,
        dead_queue,
        retry_field,
        *,
        retry_queue=None,
        manual_review_queue=None,
        max_attempts=None,
        retry_delay_ms=None,
        mq_manager=None,
        executor=None,
        event_logger=None,
    ):
        self.job_name = type(self).__name__
        super().__init__(name=f"{self.job_name}-Thread")
        self.logger = setup_logger(
            name=self.job_name,
            log_file=os.path.join(
                BaseConfig.LOCAL_BASE_DIR, "logs", f"{self.job_name.lower()}.log"
            ),
        )
        self.event_logger = event_logger or StageEventLogger()
        self.consume_queue = consume_queue
        self.dead_queue = dead_queue
        self.retry_field = retry_field
        self.retry_queue = retry_queue
        self.manual_review_queue = manual_review_queue
        self.max_attempts = (
            MessageQueue.MQ_MAX_ATTEMPTS if max_attempts is None else int(max_attempts)
        )
        self.retry_delay_ms = (
            MessageQueue.MQ_RETRY_DELAY_MS if retry_delay_ms is None else int(retry_delay_ms)
        )
        self.mq_manager = mq_manager or MqManager
        self._owns_executor = executor is None
        self._executor = executor or ThreadPoolExecutor(
            max_workers=1,
            thread_name_prefix=f"{self.job_name}-Worker",
        )
        self.connection = None
        self.channel = None

    def run(self):
        self.logger.info(f"consumer {self.job_name} started...")
        try:
            self.connection = self.mq_manager.connect_rabbitmq()
            self.channel = self.connection.channel()
            self.mq_manager.configure_channel(self.channel)
            self.mq_manager.declare_queue(self.channel, self.consume_queue)
            self.mq_manager.declare_queue(self.channel, self.dead_queue)
            if self.retry_queue:
                self.mq_manager.declare_retry_queue(
                    self.channel,
                    self.retry_queue,
                    self.consume_queue,
                    ttl_ms=self.retry_delay_ms,
                )
            if self.manual_review_queue:
                self.mq_manager.declare_queue(self.channel, self.manual_review_queue)
            self.channel.basic_qos(prefetch_count=1)

            def callback(ch, method, properties, body):
                self.on_message(method.delivery_tag, body)

            self.channel.basic_consume(
                queue=self.consume_queue,
                on_message_callback=callback,
                auto_ack=False,
            )
            self.logger.info(f"Starting to consume from {self.consume_queue}")
            self.channel.start_consuming()
        except StreamLostError as exc:
            self.logger.error(f"Stream connection lost: {exc}.")
        except AMQPConnectionError as exc:
            self.logger.error(f"RabbitMQ connection error: {exc}.")
        except Exception as exc:
            self.logger.error(f"Unexpected error in consume_queue {self.consume_queue}: {exc}.")
        finally:
            if self._owns_executor:
                self._executor.shutdown(wait=True)
            if self.connection and getattr(self.connection, "is_open", False):
                self.connection.close()
            self.logger.info("Connection closed, and exit.")

    def on_message(self, delivery_tag, body):
        """
        连接线程入口：将耗时任务交由单工作线程执行，保持连接线程持续处理心跳。
        """
        return self._executor.submit(self._run_message_and_schedule, delivery_tag, body)

    def _run_message_and_schedule(self, delivery_tag, body):
        try:
            action = self.process_raw_message(body)
        except Exception as exc:  # pragma: no cover - defensive guard
            self.logger.error(f"Unhandled exception in worker wrapper: {exc}")
            action = DeliveryAction(
                ack=False,
                requeue=True,
                outcome=TaskOutcome.RETRYABLE_FAILURE,
                error_type=type(exc).__name__,
                error_message=str(exc),
            )

        if self.connection is None or not getattr(self.connection, "is_open", True):
            self.logger.warning(
                f"Connection closed before scheduling delivery_tag={delivery_tag}, video={action.video_id}"
            )
            return action

        try:
            self.connection.add_callback_threadsafe(
                functools.partial(self.finalize_delivery, delivery_tag, action)
            )
        except Exception as exc:
            self.logger.warning(
                f"Failed to schedule callback for delivery_tag={delivery_tag}: {exc}"
            )
        return action

    def finalize_delivery(self, delivery_tag, action: DeliveryAction):
        """
        仅在连接线程中执行：先完成下游/重试/死信发布确认，再 ACK 原消息。
        """
        if self.connection is None or not getattr(self.connection, "is_open", True):
            self.logger.warning(f"Skip finalize_delivery for tag={delivery_tag}: connection closed")
            return
        if self.channel is None or not getattr(self.channel, "is_open", True):
            self.logger.warning(f"Skip finalize_delivery for tag={delivery_tag}: channel closed")
            return

        if action.publish_queue is not None:
            try:
                self.mq_manager.push_message_to_channel(
                    self.channel,
                    action.publish_queue,
                    action.publish_message,
                    declare=action.publish_declare,
                )
            except Exception as exc:
                self.logger.error(
                    f"Publish confirmation failed for video={action.video_id} -> "
                    f"{action.publish_queue}; nack with requeue=True: {exc}"
                )
                try:
                    self.channel.basic_nack(delivery_tag=delivery_tag, requeue=True)
                except Exception as nack_exc:
                    self.logger.error(f"Failed to nack delivery_tag={delivery_tag}: {nack_exc}")
                return

        if action.ack:
            self.channel.basic_ack(delivery_tag=delivery_tag)
            self.logger.info(
                f"Acked delivery_tag={delivery_tag}, video={action.video_id}, "
                f"outcome={action.outcome.value}, attempt={action.attempt}"
            )
        else:
            self.channel.basic_nack(delivery_tag=delivery_tag, requeue=action.requeue)
            self.logger.warning(
                f"Nacked delivery_tag={delivery_tag}, requeue={action.requeue}, "
                f"video={action.video_id}, outcome={action.outcome.value}"
            )

    def process_raw_message(self, body) -> DeliveryAction:
        started_at = time.perf_counter()

        def elapsed_ms() -> float:
            return round((time.perf_counter() - started_at) * 1000.0, 2)

        video_message, parse_error = self._parse_and_validate_message(body)
        if parse_error is not None:
            self.logger.error(
                f"Malformed message routed to dead queue {self.dead_queue}: {parse_error}"
            )
            dead_payload = {
                "raw_body": body.decode("utf-8", errors="replace")
                if isinstance(body, bytes)
                else str(body),
                "last_error": {
                    "stage": self.job_name,
                    "attempt": 1,
                    "error_type": "MalformedMessageError",
                    "error_message": parse_error,
                },
            }
            self.event_logger.emit(
                video_id=None,
                stage=self.job_name,
                event="stage_failed_malformed",
                outcome=TaskOutcome.NON_RETRYABLE_FAILURE,
                attempt=1,
                duration_ms=elapsed_ms(),
                queue=self.consume_queue,
                next_queue=self.dead_queue,
                error_type="MalformedMessageError",
                error_message=parse_error,
            )
            return DeliveryAction(
                ack=True,
                publish_queue=self.dead_queue,
                publish_message=dead_payload,
                publish_declare=True,
                outcome=TaskOutcome.NON_RETRYABLE_FAILURE,
                video_id=None,
                attempt=1,
                error_type="MalformedMessageError",
                error_message=parse_error,
            )

        video_id = video_message["id"]
        retries = video_message[self.retry_field]
        attempt = retries + 1

        if retries >= self.max_attempts:
            err_msg = f"Retries already at {retries} >= max_attempts {self.max_attempts}"
            self.logger.error(f"Video {video_id}: {err_msg}, routing directly to {self.dead_queue}")
            dead_msg = self._with_error_meta(
                video_message,
                "MaxAttemptsExceeded",
                err_msg,
                attempt=attempt,
            )
            self.event_logger.emit(
                video_id=video_id,
                stage=self.job_name,
                event="stage_exhausted_entry",
                outcome=TaskOutcome.NON_RETRYABLE_FAILURE,
                attempt=attempt,
                duration_ms=elapsed_ms(),
                queue=self.consume_queue,
                next_queue=self.dead_queue,
                error_type="MaxAttemptsExceeded",
                error_message=err_msg,
            )
            return DeliveryAction(
                ack=True,
                publish_queue=self.dead_queue,
                publish_message=dead_msg,
                publish_declare=True,
                outcome=TaskOutcome.NON_RETRYABLE_FAILURE,
                video_id=video_id,
                attempt=attempt,
                error_type="MaxAttemptsExceeded",
                error_message=err_msg,
            )

        try:
            result = self.execute_task(video_message)
        except RateLimiterUnavailableError as exc:
            self.logger.warning(
                f"Video {video_id} paused due to rate limiter unavailability: {exc}"
            )
            self.event_logger.emit(
                video_id=video_id,
                stage=self.job_name,
                event="stage_paused_rate_limiter",
                outcome="rate_limiter_unavailable",
                attempt=attempt,
                duration_ms=elapsed_ms(),
                queue=self.consume_queue,
                next_queue=self.consume_queue,
                error_type=type(exc).__name__,
                error_message=str(exc),
            )
            return DeliveryAction(
                ack=False,
                requeue=True,
                outcome=TaskOutcome.RETRYABLE_FAILURE,
                video_id=video_id,
                attempt=attempt,
                error_type=type(exc).__name__,
                error_message=str(exc),
            )
        except UncertainSideEffectError as exc:
            result = TaskResult.uncertain(type(exc).__name__, str(exc))
        except (RecordNotFoundError, InvalidStateTransitionError, PreconditionError) as exc:
            result = TaskResult.non_retryable(type(exc).__name__, str(exc))
        except (DatabaseError, ValidationError) as exc:
            result = TaskResult.retryable(type(exc).__name__, str(exc))
        except Exception as exc:
            result = TaskResult.retryable(type(exc).__name__, str(exc))

        if result.outcome in (TaskOutcome.SUCCESS, TaskOutcome.SKIPPED_IDEMPOTENT):
            event_name = (
                "stage_skipped"
                if result.outcome == TaskOutcome.SKIPPED_IDEMPOTENT
                else "stage_completed"
            )
            self.event_logger.emit(
                video_id=video_id,
                stage=self.job_name,
                event=event_name,
                outcome=result.outcome,
                attempt=attempt,
                duration_ms=elapsed_ms(),
                queue=self.consume_queue,
                next_queue=result.next_queue,
                extra=result.metadata,
            )
            return DeliveryAction(
                ack=True,
                publish_queue=result.next_queue,
                publish_message=result.next_message,
                publish_declare=True,
                outcome=result.outcome,
                video_id=video_id,
                attempt=attempt,
            )

        if result.outcome == TaskOutcome.UNCERTAIN_FAILURE:
            target_queue = self.manual_review_queue or self.dead_queue
            enriched = self._with_error_meta(
                video_message,
                result.error_type or "UncertainSideEffectError",
                result.error_message or "External side effect uncertain",
                attempt=attempt,
                extra=result.metadata,
            )
            self.logger.error(
                f"Video {video_id} uncertain failure on attempt {attempt}; routing to {target_queue}: "
                f"{result.error_message}"
            )
            self.event_logger.emit(
                video_id=video_id,
                stage=self.job_name,
                event="stage_uncertain",
                outcome=TaskOutcome.UNCERTAIN_FAILURE,
                attempt=attempt,
                duration_ms=elapsed_ms(),
                queue=self.consume_queue,
                next_queue=target_queue,
                error_type=result.error_type,
                error_message=result.error_message,
                extra=result.metadata,
            )
            return DeliveryAction(
                ack=True,
                publish_queue=target_queue,
                publish_message=enriched,
                publish_declare=True,
                outcome=TaskOutcome.UNCERTAIN_FAILURE,
                video_id=video_id,
                attempt=attempt,
                error_type=result.error_type,
                error_message=result.error_message,
            )

        if result.outcome == TaskOutcome.NON_RETRYABLE_FAILURE:
            enriched = self._with_error_meta(
                video_message,
                result.error_type or "NonRetryableError",
                result.error_message or "Non-retryable task failure",
                attempt=attempt,
                extra=result.metadata,
            )
            self.logger.error(
                f"Video {video_id} non-retryable failure on attempt {attempt}; routing to {self.dead_queue}: "
                f"{result.error_message}"
            )
            self.event_logger.emit(
                video_id=video_id,
                stage=self.job_name,
                event="stage_failed_non_retryable",
                outcome=TaskOutcome.NON_RETRYABLE_FAILURE,
                attempt=attempt,
                duration_ms=elapsed_ms(),
                queue=self.consume_queue,
                next_queue=self.dead_queue,
                error_type=result.error_type,
                error_message=result.error_message,
                extra=result.metadata,
            )
            return DeliveryAction(
                ack=True,
                publish_queue=self.dead_queue,
                publish_message=enriched,
                publish_declare=True,
                outcome=TaskOutcome.NON_RETRYABLE_FAILURE,
                video_id=video_id,
                attempt=attempt,
                error_type=result.error_type,
                error_message=result.error_message,
            )

        # RETRYABLE_FAILURE: 最多执行 max_attempts 次（第 1、2、3 次）
        next_retries = retries + 1
        updated_message = copy.deepcopy(video_message)
        updated_message[self.retry_field] = next_retries
        enriched = self._with_error_meta(
            updated_message,
            result.error_type or "RetryableError",
            result.error_message or "Retryable task failure",
            attempt=attempt,
            extra=result.metadata,
        )

        if next_retries >= self.max_attempts:
            self.logger.error(
                f"Video {video_id} exhausted {self.max_attempts} attempts; routing to {self.dead_queue}"
            )
            self.event_logger.emit(
                video_id=video_id,
                stage=self.job_name,
                event="stage_dead_lettered",
                outcome=TaskOutcome.RETRYABLE_FAILURE,
                attempt=attempt,
                duration_ms=elapsed_ms(),
                queue=self.consume_queue,
                next_queue=self.dead_queue,
                error_type=result.error_type,
                error_message=result.error_message,
                extra=result.metadata,
            )
            return DeliveryAction(
                ack=True,
                publish_queue=self.dead_queue,
                publish_message=enriched,
                publish_declare=True,
                outcome=TaskOutcome.RETRYABLE_FAILURE,
                video_id=video_id,
                attempt=attempt,
                error_type=result.error_type,
                error_message=result.error_message,
            )

        target_retry_queue = self.retry_queue or self.consume_queue
        declare_target = self.retry_queue is None
        self.logger.warning(
            f"Video {video_id} failed on attempt {attempt}/{self.max_attempts}; "
            f"republishing with {self.retry_field}={next_retries} to {target_retry_queue}"
        )
        self.event_logger.emit(
            video_id=video_id,
            stage=self.job_name,
            event="stage_retry_scheduled",
            outcome=TaskOutcome.RETRYABLE_FAILURE,
            attempt=attempt,
            duration_ms=elapsed_ms(),
            queue=self.consume_queue,
            next_queue=target_retry_queue,
            error_type=result.error_type,
            error_message=result.error_message,
            extra=result.metadata,
        )
        return DeliveryAction(
            ack=True,
            publish_queue=target_retry_queue,
            publish_message=enriched,
            publish_declare=declare_target,
            outcome=TaskOutcome.RETRYABLE_FAILURE,
            video_id=video_id,
            attempt=attempt,
            error_type=result.error_type,
            error_message=result.error_message,
        )

    def execute_task(self, video_message) -> TaskResult:
        work_outcome = self.do_work(video_message)
        if isinstance(work_outcome, TaskResult):
            return work_outcome
        if not work_outcome:
            return TaskResult.retryable(
                "WorkFailed",
                f"{self.job_name} returned False for video {video_message.get('id')}",
            )

        after_outcome = self.after_success_process(video_message)
        if isinstance(after_outcome, TaskResult):
            return after_outcome
        if isinstance(after_outcome, tuple) and len(after_outcome) == 2:
            next_queue, next_message = after_outcome
            return TaskResult.ok(next_queue=next_queue, next_message=next_message)
        return TaskResult.ok()

    def _parse_and_validate_message(self, body):
        if isinstance(body, bytes):
            try:
                text = body.decode("utf-8")
            except UnicodeDecodeError as exc:
                return None, f"Invalid UTF-8 payload: {exc}"
        elif isinstance(body, str):
            text = body
        else:
            return None, f"Unsupported payload type: {type(body).__name__}"

        try:
            parsed = json.loads(text)
        except Exception as exc:
            return None, f"Invalid JSON payload: {exc}"

        if not isinstance(parsed, dict):
            return None, f"Expected JSON object, got {type(parsed).__name__}"

        try:
            video_id = validate_video_id(parsed.get("id"))
        except ValidationError as exc:
            return None, str(exc)

        raw_retries = parsed.get(self.retry_field, 0)
        if isinstance(raw_retries, bool) or not isinstance(raw_retries, int) or raw_retries < 0:
            return None, f"Invalid retry counter '{self.retry_field}': {raw_retries!r}"

        normalized = copy.deepcopy(parsed)
        normalized["id"] = video_id
        normalized[self.retry_field] = raw_retries
        return normalized, None

    def _with_error_meta(self, message, error_type, error_message, *, attempt, extra=None):
        enriched = copy.deepcopy(message)
        error_payload = {
            "stage": self.job_name,
            "attempt": attempt,
            "error_type": error_type,
            "error_message": error_message,
        }
        if extra:
            error_payload.update(extra)
        enriched["last_error"] = error_payload
        return enriched

    @abstractmethod
    def do_work(self, video_message):
        pass

    @abstractmethod
    def after_success_process(self, video_message):
        pass
