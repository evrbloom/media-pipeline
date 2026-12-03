from datetime import datetime, timezone
import json
import logging
from logging.handlers import RotatingFileHandler
import os
import threading
from typing import Any, Dict, Optional

from utils.config import BaseConfig


def setup_logger(name, log_file, level=logging.INFO, max_bytes=10 * 1024 * 1024, backup_count=10):
    """
    设置并返回一个日志记录器。

    :param name: 日志记录器的名称。
    :param log_file: 日志文件的路径。
    :param level: 日志级别。
    :param max_bytes: 日志文件的最大字节数，用于日志轮转。
    :param backup_count: 保留的备份日志文件的数量。
    :return: 配置好的日志记录器。
    """
    logger = logging.getLogger(name)
    logger.setLevel(level)
    logger.propagate = False  # 防止日志信息被传递到父记录器

    if logger.hasHandlers():
        return logger

    formatter = logging.Formatter(
        "%(asctime)s - %(levelname)s - [Thread %(thread)d - %(threadName)s] - %(message)s"
    )

    console_handler = logging.StreamHandler()
    console_handler.setLevel(level)
    console_handler.setFormatter(formatter)
    logger.addHandler(console_handler)

    try:
        log_dir = os.path.dirname(log_file)
        if log_dir:
            os.makedirs(log_dir, exist_ok=True)
        file_handler = RotatingFileHandler(log_file, maxBytes=max_bytes, backupCount=backup_count)
        file_handler.setLevel(level)
        file_handler.setFormatter(formatter)
        logger.addHandler(file_handler)
    except OSError as exc:
        logger.warning(f"File logging disabled for {log_file}: {exc}")

    return logger


class StageEventLogger:
    """Thread-safe JSONL structured event logger keyed by video_id."""

    def __init__(self, log_file: Optional[str] = None):
        if log_file is not None:
            self.log_file = log_file
        else:
            env_log = os.getenv("PIPELINE_EVENTS_LOG")
            base_dir = os.getenv("MEDIA_BASE_DIR", BaseConfig.LOCAL_BASE_DIR)
            self.log_file = env_log or os.path.join(base_dir, "logs", "pipeline_events.jsonl")
        self._lock = threading.Lock()
        self._warned_os_error = False
        self._fallback_logger = logging.getLogger("StageEventLogger")

    def emit(
        self,
        *,
        video_id: Optional[str],
        stage: str,
        event: str,
        outcome: Any,
        attempt: Optional[int] = None,
        duration_ms: Optional[float] = None,
        queue: Optional[str] = None,
        next_queue: Optional[str] = None,
        error_type: Optional[str] = None,
        error_message: Optional[str] = None,
        extra: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        outcome_val = outcome.value if hasattr(outcome, "value") else outcome
        record: Dict[str, Any] = {
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "video_id": video_id,
            "stage": stage,
            "event": event,
            "outcome": outcome_val,
            "attempt": attempt,
            "duration_ms": duration_ms,
            "queue": queue,
            "next_queue": next_queue,
            "error_type": error_type,
            "error_message": error_message,
        }
        if isinstance(extra, dict):
            for key, value in extra.items():
                if key not in record and value is not None:
                    record[key] = value

        line = json.dumps(record, ensure_ascii=False, default=str) + "\n"
        with self._lock:
            try:
                log_dir = os.path.dirname(self.log_file)
                if log_dir:
                    os.makedirs(log_dir, exist_ok=True)
                with open(self.log_file, "a", encoding="utf-8") as fh:
                    fh.write(line)
            except OSError as exc:
                if not self._warned_os_error:
                    self._warned_os_error = True
                    self._fallback_logger.warning(
                        f"JSONL event logging disabled for {self.log_file}: {exc}"
                    )
        return record
