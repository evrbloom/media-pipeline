import os

from adapter.db_operator import DbOperator
from adapter.system_invoker import SystemInvoker
from modules.pipeline_types import (
    InvalidStateTransitionError,
    PreconditionError,
    RecordNotFoundError,
    TaskResult,
    ValidationError,
    VideoStatus,
)
from project.template_mq_consumer import MqConsumerTemplate
from utils.config import BaseConfig, MessageQueue
from utils.logger import setup_logger
from utils.validators import validate_media_path_within_base

logger = setup_logger(
    name="VideoDownloader",
    log_file=os.path.join(BaseConfig.LOCAL_BASE_DIR, "logs", "download.log"),
)


class VideoDownloader(MqConsumerTemplate):
    def __init__(
        self,
        consume_queue,
        dead_queue,
        retry_field,
        publish_queue,
        *,
        retry_queue=None,
        db_operator=None,
        command_runner=None,
        base_dir=None,
        timeout_seconds=None,
        **consumer_kwargs,
    ):
        self.publish_queue = publish_queue
        self.db = db_operator or DbOperator
        self.command_runner = command_runner or SystemInvoker.run_command
        self.base_dir = base_dir or BaseConfig.LOCAL_BASE_DIR
        self.timeout_seconds = (
            BaseConfig.DOWNLOAD_TIMEOUT_SECONDS if timeout_seconds is None else int(timeout_seconds)
        )
        super().__init__(
            consume_queue,
            dead_queue,
            retry_field,
            retry_queue=retry_queue,
            **consumer_kwargs,
        )

    def do_work(self, video_message) -> TaskResult:
        v_id = video_message["id"]
        video_info = self.db.query_video_info_by_id(v_id)
        if video_info is None:
            raise RecordNotFoundError(f"Video {v_id} not found in database")

        current_status = video_info.get("status")
        if current_status in (
            VideoStatus.UPLOADING.value,
            VideoStatus.UPLOADED.value,
            VideoStatus.UPLOAD_UNCERTAIN.value,
        ):
            logger.info(f"Skipping download for video {v_id} already in status '{current_status}'")
            return TaskResult.skipped(
                reason=f"already_at_status_{current_status}",
                metadata={"status": current_status},
            )
        if current_status not in (
            VideoStatus.TRANSLATED.value,
            VideoStatus.DOWNLOADED.value,
        ):
            raise InvalidStateTransitionError(
                f"Cannot download video {v_id} from status '{current_status}'"
            )

        local_filename = video_info.get("local_path")
        channel_id = video_info.get("channel_id")
        if not isinstance(local_filename, str) or not local_filename.strip():
            raise PreconditionError(f"Video {v_id} missing local_path")
        if not isinstance(channel_id, str) or not channel_id.strip():
            raise PreconditionError(f"Video {v_id} missing channel_id")

        try:
            safe_path = validate_media_path_within_base(local_filename, self.base_dir)
        except ValidationError as exc:
            raise PreconditionError(str(exc)) from exc

        safe_path.parent.mkdir(parents=True, exist_ok=True)

        command = [
            "yt-dlp",
            "--verbose",
            "--continue",
            "--socket-timeout",
            "600",
            "--sleep-interval",
            "10",
            "--max-sleep-interval",
            "20",
            "--limit-rate",
            "2M",
            "--user-agent",
            "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 "
            "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
            "--add-header",
            f"Referer: {os.path.join(BaseConfig.BASE_URL, channel_id, 'videos')}",
            "--write-thumbnail",
            "--convert-thumbnails",
            "png",
            "-f",
            "bestvideo[protocol^=http]+bestaudio[protocol^=http]",
            "--merge-output-format",
            "mp4",
            "-o",
            f"{safe_path}.mp4",
            f"{BaseConfig.VIDEO_URL}{v_id}",
        ]
        cmd_result = self.command_runner(command, timeout=self.timeout_seconds)
        if not cmd_result.ok:
            err_detail = (
                cmd_result.exception
                or cmd_result.stderr[-300:]
                or f"returncode={cmd_result.returncode}"
            )
            return TaskResult.retryable(
                "DownloadCommandFailed",
                f"Download failed for video {v_id}: {err_detail}",
                metadata={"returncode": cmd_result.returncode, "timed_out": cmd_result.timed_out},
            )

        self.db.mark_video_downloaded(v_id)
        return TaskResult.ok(
            next_queue=self.publish_queue,
            next_message=video_message,
            metadata={"local_path": str(safe_path)},
        )

    def after_success_process(self, video_message):
        return self.publish_queue, video_message


if __name__ == "__main__":
    downloader = VideoDownloader(
        consume_queue=MessageQueue.MQ_TO_DOWNLOAD,
        dead_queue=MessageQueue.MQ_DEAD_DOWNLOAD,
        publish_queue=MessageQueue.MQ_TO_UPLOAD,
        retry_field="download_retries",
        retry_queue=MessageQueue.MQ_RETRY_DOWNLOAD,
    )
    downloader.start()
    downloader.join()
