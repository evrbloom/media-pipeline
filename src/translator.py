import os
import time

from adapter.db_operator import DbOperator
from adapter.model_gateway import ModelCallError, request_translation
from adapter.rate_limiter import RedisRateLimiter
from modules.pipeline_types import (
    PreconditionError,
    RecordNotFoundError,
    TaskResult,
    ValidationError,
    VideoStatus,
)
from policies.contracts import MediaPolicy
from policies.example import DEFAULT_POLICY
from project.template_mq_consumer import MqConsumerTemplate
from utils.config import BaseConfig, MessageQueue, ModelConfig, RateLimitConfig
from utils.logger import setup_logger
from utils.validators import validate_translation_output

logger = setup_logger(
    name="VideoTranslator",
    log_file=os.path.join(BaseConfig.LOCAL_BASE_DIR, "logs", "translator.log"),
)


class VideoTranslator(MqConsumerTemplate):
    def __init__(
        self,
        consume_queue,
        dead_queue,
        retry_field,
        publish_queue,
        *,
        retry_queue=None,
        db_operator=None,
        llm_client=None,
        policy: MediaPolicy | None = None,
        rate_limiter=None,
        base_dir=None,
        model=None,
        request_timeout_seconds=None,
        throttle_seconds=None,
        sleep_fn=time.sleep,
        **consumer_kwargs,
    ):
        self.publish_queue = publish_queue
        self.db = db_operator or DbOperator
        self.llm_client = llm_client
        self.policy = policy if policy is not None else DEFAULT_POLICY
        self.rate_limiter = rate_limiter
        self.base_dir = base_dir or BaseConfig.LOCAL_BASE_DIR
        self.model = RateLimitConfig.MODEL if model is None else model
        self.request_timeout_seconds = (
            ModelConfig.REQUEST_TIMEOUT_SECONDS
            if request_timeout_seconds is None
            else request_timeout_seconds
        )
        self.throttle_seconds = (
            BaseConfig.TRANSLATE_THROTTLE_SECONDS
            if throttle_seconds is None
            else float(throttle_seconds)
        )
        self.sleep_fn = sleep_fn
        super().__init__(
            consume_queue,
            dead_queue,
            retry_field,
            retry_queue=retry_queue,
            **consumer_kwargs,
        )
        if (
            self.rate_limiter is not None
            and getattr(self.rate_limiter, "event_logger", None) is None
        ):
            self.rate_limiter.event_logger = self.event_logger

    def do_work(self, video_message) -> TaskResult:
        v_id = video_message["id"]
        video_info = self.db.query_video_info_by_id(v_id)
        if video_info is None:
            raise RecordNotFoundError(f"Video {v_id} not found in database")

        current_status = video_info.get("status")
        if current_status in (
            VideoStatus.DOWNLOADED.value,
            VideoStatus.UPLOADING.value,
            VideoStatus.UPLOADED.value,
            VideoStatus.UPLOAD_UNCERTAIN.value,
        ):
            logger.info(
                f"Skipping translation for video {v_id} already in status '{current_status}'"
            )
            return TaskResult.skipped(
                reason=f"already_at_status_{current_status}",
                metadata={"status": current_status},
            )

        url = video_info.get("url") or ""
        channel = video_info.get("channel")
        title = video_info.get("title")
        description = video_info.get("description") or ""
        if not isinstance(channel, str) or not channel.strip():
            raise PreconditionError(f"Video {v_id} missing valid 'channel' in database")
        if not isinstance(title, str) or not title.strip():
            raise PreconditionError(f"Video {v_id} missing valid 'title' in database")

        rate_limit_meta = {}
        if self.rate_limiter is not None:
            rate_limit_meta = self.rate_limiter.acquire_or_wait(video_id=v_id)

        try:
            raw_output = self.invoke_openai({"title": title, "description": description})
        except ModelCallError as exc:
            return exc.result
        try:
            validated = validate_translation_output(
                raw_output,
                base_dir=self.base_dir,
                channel=channel,
                video_id=v_id,
                original_title=title,
                original_description=description,
                url=url,
                policy=self.policy,
            )
        except ValidationError:
            return TaskResult.retryable(
                "ModelOutputInvalid", "Model output failed required field or path validation."
            )
        except Exception:
            return TaskResult.non_retryable(
                "TranslationPolicyError",
                "Translation content policy failed; manual review required.",
            )

        self.db.save_translation_result(
            v_id,
            validated.title_zh,
            validated.description_zh,
            validated.title_bili,
            validated.description_bili,
            validated.local_path,
        )

        if self.throttle_seconds > 0:
            self.sleep_fn(self.throttle_seconds)

        return TaskResult.ok(
            next_queue=self.publish_queue,
            next_message=video_message,
            metadata={"local_path": validated.local_path, **rate_limit_meta},
        )

    def invoke_openai(self, video):
        return request_translation(
            video,
            policy=self.policy,
            model=self.model,
            timeout_seconds=self.request_timeout_seconds,
            client=self.llm_client,
        )

    def after_success_process(self, video_message):
        return self.publish_queue, video_message


if __name__ == "__main__":
    limiter = RedisRateLimiter() if RateLimitConfig.ENABLED else None
    translator = VideoTranslator(
        consume_queue=MessageQueue.MQ_TO_TRANSLATE,
        dead_queue=MessageQueue.MQ_DEAD_TRANSLATE,
        publish_queue=MessageQueue.MQ_TO_DOWNLOAD,
        retry_field="translate_retries",
        retry_queue=MessageQueue.MQ_RETRY_TRANSLATE,
        rate_limiter=limiter,
    )
    translator.start()
    translator.join()
