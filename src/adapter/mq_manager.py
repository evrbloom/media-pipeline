import json
import os
from time import sleep
from types import SimpleNamespace

from modules.pipeline_types import MessagePublishError
from utils.config import BaseConfig, MessageQueue
from utils.logger import setup_logger

try:
    import pika
    from pika.exceptions import AMQPConnectionError, NackError, StreamLostError, UnroutableError
except ImportError:  # pragma: no cover - optional in pure offline test environments
    pika = None

    class AMQPConnectionError(Exception):
        pass

    class StreamLostError(Exception):
        pass

    class UnroutableError(Exception):
        pass

    class NackError(Exception):
        pass


logger = setup_logger(
    name="MqManager",
    log_file=os.path.join(BaseConfig.LOCAL_BASE_DIR, "logs", "mq_manager.log"),
)


class MqManager:
    def __init__(self):
        pass

    @staticmethod
    def connect_rabbitmq(max_retries=None, retry_delay=None, sleep_fn=sleep):
        """
        建立 RabbitMQ 连接；重试耗尽后抛出连接异常，不返回 None。
        """
        if pika is None:
            raise AMQPConnectionError("pika is not installed")

        attempts = (
            MessageQueue.MQ_CONNECT_RETRIES if max_retries is None else max(1, int(max_retries))
        )
        delay = MessageQueue.MQ_CONNECT_RETRY_DELAY if retry_delay is None else float(retry_delay)
        mq_host = os.getenv("MQ_HOST", "rabbitmq")
        mq_port = int(os.getenv("MQ_PORT", "5672"))
        last_exc = None

        for attempt in range(1, attempts + 1):
            try:
                credentials = pika.PlainCredentials(
                    os.getenv("MQ_USER", "user"),
                    os.environ["MQ_PASSWORD"],
                )
                connection = pika.BlockingConnection(
                    pika.ConnectionParameters(
                        host=mq_host,
                        port=mq_port,
                        credentials=credentials,
                        heartbeat=MessageQueue.MQ_HEARTBEAT,
                        blocked_connection_timeout=MessageQueue.MQ_BLOCKED_CONNECTION_TIMEOUT,
                    )
                )
                logger.info(f"已连接到 RabbitMQ ({mq_host}:{mq_port})。")
                return connection
            except AMQPConnectionError as exc:
                last_exc = exc
                logger.error(f"连接 RabbitMQ 失败 (attempt {attempt}/{attempts}): {exc}")
            except Exception as exc:
                last_exc = exc
                logger.error(f"连接 RabbitMQ 时发生意外错误 (attempt {attempt}/{attempts}): {exc}")

            if attempt < attempts and delay > 0:
                sleep_fn(delay)

        raise last_exc

    @staticmethod
    def configure_channel(channel):
        channel.confirm_delivery()
        return channel

    @staticmethod
    def declare_queue(channel, queue_name, *, quorum=None, arguments=None):
        use_quorum = MessageQueue.MQ_USE_QUORUM_QUEUES if quorum is None else bool(quorum)
        args = dict(arguments) if arguments else {}
        if use_quorum:
            args.setdefault("x-queue-type", "quorum")

        kwargs = {"queue": queue_name, "durable": True}
        if args:
            kwargs["arguments"] = args
        channel.queue_declare(**kwargs)

    @staticmethod
    def declare_retry_queue(
        channel, retry_queue_name, target_queue_name, *, ttl_ms=None, quorum=None
    ):
        use_quorum = MessageQueue.MQ_USE_QUORUM_QUEUES if quorum is None else bool(quorum)
        delay_ms = MessageQueue.MQ_RETRY_DELAY_MS if ttl_ms is None else int(ttl_ms)
        args = {
            "x-message-ttl": delay_ms,
            "x-dead-letter-exchange": "",
            "x-dead-letter-routing-key": target_queue_name,
        }
        if use_quorum:
            args["x-queue-type"] = "quorum"
            args["x-dead-letter-strategy"] = "at-least-once"
            args["x-overflow"] = "reject-publish"

        channel.queue_declare(queue=retry_queue_name, durable=True, arguments=args)

    @classmethod
    def push_message_to_channel(cls, channel, queue_name, message, *, declare=True, quorum=None):
        if declare:
            cls.declare_queue(channel, queue_name, quorum=quorum)

        if pika is not None:
            properties = pika.BasicProperties(
                delivery_mode=2,
                content_type="application/json",
            )
        else:
            properties = SimpleNamespace(
                delivery_mode=2,
                content_type="application/json",
            )

        body = json.dumps(message, ensure_ascii=False)
        try:
            channel.basic_publish(
                exchange="",
                routing_key=queue_name,
                body=body,
                properties=properties,
                mandatory=True,
            )
            logger.info("Pushed to MQ, queue_name=%s", queue_name)
        except (UnroutableError, NackError, Exception):
            logger.error("Failed to publish message to queue_name=%s", queue_name)
            raise MessagePublishError("Broker did not confirm message publication") from None
