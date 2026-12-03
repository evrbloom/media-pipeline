import os
import time

from adapter.db_operator import DbOperator
from adapter.system_invoker import SystemInvoker
from modules.pipeline_types import (
    DatabaseError,
    InvalidStateTransitionError,
    PreconditionError,
    RecordNotFoundError,
    TaskResult,
    ValidationError,
    VideoStatus,
)
from policies.contracts import MediaPolicy
from policies.example import DEFAULT_POLICY
from project.template_mq_consumer import MqConsumerTemplate
from utils.config import BaseConfig, MessageQueue
from utils.logger import setup_logger
from utils.validators import (
    parse_biliup_platform_id,
    validate_command_arguments,
    validate_media_path_within_base,
)

logger = setup_logger(
    name="VideoUploader",
    log_file=os.path.join(BaseConfig.LOCAL_BASE_DIR, "logs", "upload.log"),
)


class VideoUploader(MqConsumerTemplate):
    def __init__(
        self,
        consume_queue,
        dead_queue,
        retry_field,
        *,
        manual_review_queue=None,
        db_operator=None,
        command_runner=None,
        policy: MediaPolicy | None = None,
        base_dir=None,
        cookies_path=None,
        timeout_seconds=None,
        throttle_seconds=None,
        sleep_fn=time.sleep,
        **consumer_kwargs,
    ):
        self.db = db_operator or DbOperator
        self.policy = policy if policy is not None else DEFAULT_POLICY
        self.command_runner = command_runner or SystemInvoker.run_command
        self.base_dir = base_dir or BaseConfig.LOCAL_BASE_DIR
        self.cookies_path = cookies_path or BaseConfig.COOKIES_PATH
        self.timeout_seconds = (
            BaseConfig.UPLOAD_TIMEOUT_SECONDS if timeout_seconds is None else int(timeout_seconds)
        )
        self.throttle_seconds = (
            BaseConfig.UPLOAD_THROTTLE_SECONDS
            if throttle_seconds is None
            else float(throttle_seconds)
        )
        self.sleep_fn = sleep_fn
        review_queue = manual_review_queue or MessageQueue.MQ_MANUAL_REVIEW_UPLOAD
        super().__init__(
            consume_queue,
            dead_queue,
            retry_field,
            manual_review_queue=review_queue,
            **consumer_kwargs,
        )

    def do_work(self, video_message) -> TaskResult:
        v_id = video_message["id"]
        video_info = self.db.query_video_info_by_id(v_id)
        if video_info is None:
            raise RecordNotFoundError(f"Video {v_id} not found in database")

        current_status = video_info.get("status")
        if current_status == VideoStatus.UPLOADED.value:
            logger.info(f"Skipping upload for video {v_id}: already uploaded")
            return TaskResult.skipped(
                reason="already_uploaded",
                metadata={"platform_video_id": video_info.get("platform_video_id")},
            )
        if current_status == VideoStatus.UPLOAD_UNCERTAIN.value:
            return TaskResult.uncertain(
                "UploadAlreadyUncertain",
                f"Video {v_id} is already in upload_uncertain; awaiting manual review",
                metadata={"local_path": video_info.get("local_path"), "files_preserved": True},
            )
        if current_status == VideoStatus.UPLOADING.value:
            reason = f"Recovered incomplete upload from 'uploading' state for video {v_id}"
            self.db.mark_upload_uncertain(v_id, reason)
            return TaskResult.uncertain(
                "UploadCrashRecovery",
                reason,
                metadata={"local_path": video_info.get("local_path"), "files_preserved": True},
            )
        if current_status != VideoStatus.DOWNLOADED.value:
            raise InvalidStateTransitionError(
                f"Cannot upload video {v_id} from status '{current_status}'"
            )

        # 上传前前置检查（尚未产生外部副作用）
        title_bili = video_info.get("title_bili")
        description_bili = video_info.get("description_bili")
        local_path = video_info.get("local_path")

        if not isinstance(title_bili, str) or not title_bili.strip():
            raise PreconditionError(f"Video {v_id} missing title_bili")
        if not isinstance(description_bili, str) or not description_bili.strip():
            raise PreconditionError(f"Video {v_id} missing description_bili")
        if not isinstance(local_path, str) or not local_path.strip():
            raise PreconditionError(f"Video {v_id} missing local_path")

        try:
            safe_path = validate_media_path_within_base(local_path, self.base_dir)
        except ValidationError as exc:
            raise PreconditionError(str(exc)) from exc

        video_file = f"{safe_path}.mp4"
        cover_file = f"{safe_path}.png"
        try:
            upload_options = self.policy.upload_options()
        except Exception:
            raise PreconditionError("Upload policy could not prepare command options") from None
        upload_options = validate_command_arguments(upload_options, label="Upload options")
        command = validate_command_arguments(
            [
                "biliup",
                "-u",
                self.cookies_path,
                "upload",
                video_file,
                *upload_options,
                "--title",
                title_bili,
                "--desc",
                description_bili,
                "--cover",
                cover_file,
            ],
            label="Upload command",
        )

        if not os.path.exists(video_file):
            raise PreconditionError(f"Missing local video file: {video_file}")
        if not os.path.exists(cover_file):
            raise PreconditionError(f"Missing local cover file: {cover_file}")
        if not self.cookies_path or not os.path.exists(self.cookies_path):
            raise PreconditionError(f"Missing biliup cookies file: {self.cookies_path}")

        # 原子抢占上传执行意图：downloaded -> uploading
        claimed, cas_status = self.db.try_claim_upload_intent(v_id)
        if not claimed:
            if cas_status == VideoStatus.UPLOADED.value:
                return TaskResult.skipped(reason="already_uploaded")
            if cas_status == VideoStatus.UPLOADING.value:
                reason = f"Concurrent or recovered incomplete upload for video {v_id}"
                self.db.mark_upload_uncertain(v_id, reason)
                return TaskResult.uncertain(
                    "UploadCrashRecovery",
                    reason,
                    metadata={"local_path": str(safe_path), "files_preserved": True},
                )
            if cas_status == VideoStatus.UPLOAD_UNCERTAIN.value:
                return TaskResult.uncertain(
                    "UploadAlreadyUncertain",
                    f"Video {v_id} entered upload_uncertain",
                    metadata={"local_path": str(safe_path), "files_preserved": True},
                )
            raise InvalidStateTransitionError(
                f"Cannot claim upload intent for video {v_id} from status '{cas_status}'"
            )

        # 启动外部投稿（此点之后任何失败或未确认结果都严禁自动重试与删文件）
        cmd_result = self.command_runner(command, timeout=self.timeout_seconds)

        if not cmd_result.ok:
            detail = (
                cmd_result.exception
                or cmd_result.stderr[-300:]
                or f"returncode={cmd_result.returncode}"
            )
            reason = (
                f"biliup execution failed (timed_out={cmd_result.timed_out}, "
                f"rc={cmd_result.returncode}): {detail}"
            )
            self.db.mark_upload_uncertain(v_id, reason)
            return TaskResult.uncertain(
                "UploadExecutionUncertain",
                reason,
                metadata={
                    "local_path": str(safe_path),
                    "files_preserved": True,
                    "timed_out": cmd_result.timed_out,
                    "returncode": cmd_result.returncode,
                    "stderr_tail": cmd_result.stderr[-300:],
                },
            )

        platform_video_id = parse_biliup_platform_id(cmd_result.stdout, cmd_result.stderr)
        if platform_video_id is None:
            reason = (
                "biliup exited 0 but no confirmable platform_video_id (bvid/aid) was found; "
                "preserving local files for manual confirmation"
            )
            self.db.mark_upload_uncertain(v_id, reason)
            return TaskResult.uncertain(
                "UploadResultUnconfirmed",
                reason,
                metadata={
                    "local_path": str(safe_path),
                    "files_preserved": True,
                    "stdout_tail": cmd_result.stdout[-300:],
                },
            )

        try:
            self.db.mark_upload_succeeded(v_id, platform_video_id)
        except DatabaseError as exc:
            return TaskResult.uncertain(
                "UploadDbCommitFailed",
                f"Upload confirmed ({platform_video_id}) but DB commit failed: {exc}",
                metadata={
                    "local_path": str(safe_path),
                    "platform_video_id": platform_video_id,
                    "files_preserved": True,
                },
            )

        # 确认平台 ID 与 DB uploaded 状态均落库后，再清理本地源文件
        cleanup_failed_artifacts = self._cleanup_local_files(video_file, cover_file)
        metadata = {"platform_video_id": platform_video_id, "local_path": str(safe_path)}
        if cleanup_failed_artifacts:
            logger.warning(
                "Video %s uploaded; local cleanup failed for %s",
                v_id,
                ", ".join(cleanup_failed_artifacts),
            )
            metadata["cleanup_failed_artifacts"] = cleanup_failed_artifacts
        if self.throttle_seconds > 0:
            self.sleep_fn(self.throttle_seconds)

        return TaskResult.ok(metadata=metadata)

    @staticmethod
    def _cleanup_local_files(video_file: str, cover_file: str) -> list[str]:
        # The upload is already committed. Each artifact can be cleaned independently.
        failed = []
        for artifact, path in (("video", video_file), ("cover", cover_file)):
            try:
                os.remove(path)
            except FileNotFoundError:
                continue
            except OSError:
                failed.append(artifact)
        return failed

    def after_success_process(self, video_message):
        return None


if __name__ == "__main__":
    uploader = VideoUploader(
        consume_queue=MessageQueue.MQ_TO_UPLOAD,
        dead_queue=MessageQueue.MQ_DEAD_UPLOAD,
        retry_field="upload_retries",
        manual_review_queue=MessageQueue.MQ_MANUAL_REVIEW_UPLOAD,
    )
    uploader.start()
    uploader.join()
