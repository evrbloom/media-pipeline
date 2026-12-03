import os


class MessageQueue:
    MQ_HOST = "localhost"
    MQ_HEARTBEAT = 60  # 60 秒心跳超时
    MQ_BLOCKED_CONNECTION_TIMEOUT = 120

    MQ_TO_DOWNLOAD = "video_to_download"
    MQ_TO_UPLOAD = "video_to_upload"
    MQ_TO_TRANSLATE = "video_to_translate"

    MQ_RETRY_TRANSLATE = "video_to_translate.retry"
    MQ_RETRY_DOWNLOAD = "video_to_download.retry"

    MQ_DEAD_DOWNLOAD = "dead_download_queue"
    MQ_DEAD_UPLOAD = "dead_upload_queue"
    MQ_DEAD_TRANSLATE = "dead_translate_queue"

    MQ_MANUAL_REVIEW_UPLOAD = "manual_review_upload_queue"

    MQ_MAX_ATTEMPTS = int(os.getenv("MQ_MAX_ATTEMPTS", "3"))
    MQ_RETRY_DELAY_MS = int(os.getenv("MQ_RETRY_DELAY_MS", "5000"))
    MQ_USE_QUORUM_QUEUES = os.getenv("MQ_USE_QUORUM_QUEUES", "true").lower() in ("1", "true", "yes")
    MQ_CONNECT_RETRIES = int(os.getenv("MQ_CONNECT_RETRIES", "3"))
    MQ_CONNECT_RETRY_DELAY = float(os.getenv("MQ_CONNECT_RETRY_DELAY", "5"))


class RedisConfig:
    REDIS_HOST = os.getenv("REDIS_HOST", "redis")
    REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))
    REDIS_DB = int(os.getenv("REDIS_DB", "0"))
    REDIS_PASSWORD = os.getenv("REDIS_PASSWORD") or None
    REDIS_SOCKET_TIMEOUT = float(os.getenv("REDIS_SOCKET_TIMEOUT", "2.0"))


class RateLimitConfig:
    ENABLED = os.getenv("TRANSLATE_RATE_LIMIT_ENABLED", "true").lower() in ("1", "true", "yes")
    SERVICE = os.getenv("TRANSLATE_RATE_LIMIT_SERVICE", "openai")
    MODEL = os.getenv("TRANSLATE_MODEL", "gpt-3.5-turbo")
    ACCOUNT_ALIAS = os.getenv("TRANSLATE_ACCOUNT_ALIAS", "default")
    MAX_REQUESTS = int(os.getenv("TRANSLATE_RATE_LIMIT_REQUESTS", "10"))
    WINDOW_SECONDS = float(os.getenv("TRANSLATE_RATE_LIMIT_WINDOW_SEC", "60"))
    MAX_WAIT_SECONDS = float(os.getenv("TRANSLATE_RATE_LIMIT_MAX_WAIT_SEC", "30"))
    UNAVAILABLE_PAUSE_SECONDS = float(os.getenv("TRANSLATE_RATE_LIMIT_UNAVAILABLE_PAUSE_SEC", "5"))


class ModelConfig:
    # Parse at task time so malformed configuration is retained in the dead queue.
    REQUEST_TIMEOUT_SECONDS = os.getenv("TRANSLATE_REQUEST_TIMEOUT_SEC", "60")


class BaseConfig:
    BASE_URL = "https://www.youtube.com"
    VIDEO_URL = os.path.join(BASE_URL, "watch?v=")

    LOCAL_BASE_DIR = os.getenv("MEDIA_BASE_DIR", "/app/data")
    COOKIES_PATH = os.getenv("BILIUP_COOKIES_PATH", "/run/secrets/biliup_cookies.json")

    UPLOAD_TIMEOUT_SECONDS = int(os.getenv("UPLOAD_TIMEOUT_SECONDS", "1800"))
    DOWNLOAD_TIMEOUT_SECONDS = int(os.getenv("DOWNLOAD_TIMEOUT_SECONDS", "1800"))
    TRANSLATE_THROTTLE_SECONDS = float(os.getenv("TRANSLATE_THROTTLE_SECONDS", "0"))
    UPLOAD_THROTTLE_SECONDS = float(os.getenv("UPLOAD_THROTTLE_SECONDS", "40"))
