#!/usr/bin/env python3
"""
[OFFLINE DEMO - IN-MEMORY FAKES FOR DB/MQ/REDIS/LLM/CLI]

Zero-dependency offline demonstration of media-pipeline reliability controls:
1. End-to-end success (Translate -> Download -> Upload with platform ID & cleanup)
2. Invalid LLM output rejected, retried 3 times, routed to dead_translate_queue
3. Download failures retried via retry queue then dead_download_queue
4. Database failure blocks downstream MQ publish
5. Upload uncertain & crash-recovery preserve local files and route to manual_review_upload_queue
6. Malformed message isolation does not stop subsequent valid tasks
7. Two concurrent translation workers share a Fake Redis token bucket without counting waits as failures
"""

import argparse
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
import json
import math
from pathlib import Path
import shutil
import sys
import tempfile
import threading
from types import SimpleNamespace

REPO_ROOT = Path(__file__).resolve().parent.parent
SRC_DIR = REPO_ROOT / "src"


class OfflineFakeMq:
    """In-memory Fake RabbitMQ channel/connection routing helper."""

    def __init__(self):
        self.queues = defaultdict(list)
        self.lock = threading.Lock()
        self.acked = []
        self.nacked = []
        self._tag = 0

    def next_tag(self):
        with self.lock:
            self._tag += 1
            return self._tag

    def enqueue(self, queue_name, payload):
        with self.lock:
            self.queues[queue_name].append(payload)

    def pop(self, queue_name):
        with self.lock:
            if not self.queues[queue_name]:
                return None
            return self.queues[queue_name].pop(0)

    def drain_with_consumer(self, consumer, queue_name):
        """Consume messages from queue_name, forwarding *.retry back to queue_name."""
        while True:
            payload = self.pop(queue_name)
            if payload is None:
                break
            raw = payload if isinstance(payload, (str, bytes)) else json.dumps(payload)
            action = consumer.process_raw_message(raw)
            tag = self.next_tag()
            if action.publish_queue:
                target = (
                    queue_name
                    if action.publish_queue == consumer.retry_queue
                    else action.publish_queue
                )
                self.enqueue(target, action.publish_message)
            if action.ack:
                self.acked.append((queue_name, tag))
            else:
                self.nacked.append((queue_name, tag, action.requeue))


class OfflineFakeRedis:
    """In-memory Fake Redis Lua token bucket backend."""

    def __init__(self):
        self.buckets = {}
        self.now_ms = 1_000_000.0
        self.lock = threading.Lock()

    def advance_ms(self, delta_ms):
        with self.lock:
            self.now_ms += delta_ms

    def eval(self, script, numkeys, key, capacity, refill_per_ms, ttl_ms):
        with self.lock:
            cap = float(capacity)
            rate = float(refill_per_ms)
            bucket = self.buckets.get(key)
            if bucket is None:
                tokens = cap
                last_refill = self.now_ms
            else:
                elapsed = max(0.0, self.now_ms - bucket["last_refill"])
                tokens = min(cap, bucket["tokens"] + elapsed * rate)
                last_refill = self.now_ms

            if tokens >= 1.0:
                tokens -= 1.0
                self.buckets[key] = {"tokens": tokens, "last_refill": last_refill}
                return [1, 0]
            wait_ms = math.ceil((1.0 - tokens) / rate)
            self.buckets[key] = {"tokens": tokens, "last_refill": last_refill}
            return [0, wait_ms]


class OfflineFakeLLM:
    """In-memory Fake OpenAI client keyed by video title."""

    def __init__(self):
        self.chat = SimpleNamespace(completions=SimpleNamespace(create=self._create))

    def _create(self, **kwargs):
        user_prompt = kwargs["messages"][1]["content"]
        if "Core Stability Drill" in user_prompt:
            # Invalid JSON/schema to trigger validation rejection across all 3 attempts
            content = '{"title": "", "description": 123}'
        else:
            content = json.dumps(
                {
                    "title": "全身灵活性训练",
                    "description": "15分钟晨间拉伸与关节活动度练习。",
                },
                ensure_ascii=False,
            )
        return SimpleNamespace(choices=[SimpleNamespace(message=SimpleNamespace(content=content))])


def run_demo(work_dir: Path) -> int:
    print("=" * 80)
    print("[OFFLINE DEMO - IN-MEMORY FAKES FOR DB/MQ/REDIS/LLM/CLI]")
    print(f"Work directory: {work_dir}")
    print("=" * 80)

    fixtures_path = REPO_ROOT / "fixtures" / "sample_videos.json"
    sample_videos = json.loads(fixtures_path.read_text(encoding="utf-8"))

    cookies_file = work_dir / "biliup_cookies.json"
    try:
        # An exclusive create prevents two demos that both saw an empty directory from sharing it.
        with cookies_file.open("x", encoding="utf-8") as handle:
            handle.write('{"demo": true}')
    except FileExistsError:
        print(f"error: --work-dir already contains demo credentials: {work_dir}", file=sys.stderr)
        return 2

    # Worker imports open log files. Load them only after the directory has been accepted.
    if str(SRC_DIR) not in sys.path:
        sys.path.insert(0, str(SRC_DIR))
    if str(REPO_ROOT / "scripts") not in sys.path:
        sys.path.insert(0, str(REPO_ROOT / "scripts"))

    from adapter.rate_limiter import RedisRateLimiter
    from adapter.system_invoker import CommandResult
    from downloader import VideoDownloader
    from modules.pipeline_types import DatabaseError, VideoStatus
    from translator import VideoTranslator
    from uploader import VideoUploader
    from utils.config import MessageQueue
    from utils.logger import StageEventLogger
    import trace_video

    class OfflineFakeDb:
        """In-memory Fake DbOperator."""

        def __init__(self, rows, *, fail_save_ids=None):
            self.rows = {r["id"]: dict(r) for r in rows}
            self.fail_save_ids = set(fail_save_ids or [])
            self.lock = threading.Lock()

        def query_video_info_by_id(self, video_id):
            with self.lock:
                row = self.rows.get(video_id)
                return dict(row) if row is not None else None

        def save_translation_result(
            self, video_id, title_zh, description_zh, title_bili, description_bili, local_path
        ):
            if video_id in self.fail_save_ids:
                raise DatabaseError(f"Simulated PostgreSQL write failure for {video_id}")
            with self.lock:
                self.rows[video_id].update(
                    {
                        "title_zh": title_zh,
                        "description_zh": description_zh,
                        "title_bili": title_bili,
                        "description_bili": description_bili,
                        "local_path": local_path,
                        "status": VideoStatus.TRANSLATED.value,
                        "last_error": None,
                    }
                )

        def mark_video_downloaded(self, video_id):
            with self.lock:
                self.rows[video_id]["status"] = VideoStatus.DOWNLOADED.value
                self.rows[video_id]["last_error"] = None

        def try_claim_upload_intent(self, video_id):
            with self.lock:
                row = self.rows[video_id]
                if row["status"] == VideoStatus.DOWNLOADED.value:
                    row["status"] = VideoStatus.UPLOADING.value
                    row["last_error"] = None
                    return True, VideoStatus.UPLOADING.value
                return False, row["status"]

        def mark_upload_succeeded(self, video_id, platform_video_id):
            with self.lock:
                self.rows[video_id].update(
                    {
                        "status": VideoStatus.UPLOADED.value,
                        "platform_video_id": platform_video_id,
                        "last_error": None,
                    }
                )

        def mark_upload_uncertain(self, video_id, error_message):
            with self.lock:
                self.rows[video_id].update(
                    {
                        "status": VideoStatus.UPLOAD_UNCERTAIN.value,
                        "last_error": error_message,
                    }
                )

    events_log = work_dir / "logs" / "pipeline_events.jsonl"
    event_logger = StageEventLogger(log_file=str(events_log))

    # Prepare crash-recovery item local files & pre-populated paths
    crash_local_path = str((work_dir / "DemoFitness" / "demo_up_crash_006").resolve())
    Path(crash_local_path).parent.mkdir(parents=True, exist_ok=True)
    Path(f"{crash_local_path}.mp4").write_bytes(b"crash-mp4")
    Path(f"{crash_local_path}.png").write_bytes(b"crash-png")
    for row in sample_videos:
        if row["id"] == "demo_up_crash_006":
            row["local_path"] = crash_local_path
            row["title_bili"] = "[DemoFitness]踝关节灵活性练习"
            row["description_bili"] = "Demo crash recovery item"

    db = OfflineFakeDb(sample_videos, fail_save_ids={"demo_db_fail_004"})
    mq = OfflineFakeMq()
    fake_redis = OfflineFakeRedis()

    def make_limiter():
        return RedisRateLimiter(
            redis_client=fake_redis,
            service="openai",
            model="gpt-3.5-turbo",
            account_alias="demo-shared",
            max_requests=2,
            window_seconds=1.0,
            max_wait_seconds=10.0,
            sleep_fn=lambda s: fake_redis.advance_ms(s * 1000.0),
            clock_fn=lambda: fake_redis.now_ms / 1000.0,
            event_logger=event_logger,
        )

    def fake_downloader_cmd(cmd, timeout=None):
        output_flag_idx = cmd.index("-o") + 1
        mp4_path = Path(cmd[output_flag_idx])
        vid = mp4_path.stem
        if vid == "demo_dl_retry_003":
            return CommandResult(command=cmd, returncode=1, stderr="simulated 429 rate limit")
        mp4_path.parent.mkdir(parents=True, exist_ok=True)
        mp4_path.write_bytes(b"fake-mp4-data")
        mp4_path.with_suffix(".png").write_bytes(b"fake-png-data")
        return CommandResult(command=cmd, returncode=0, stdout=f"downloaded {vid}")

    def fake_uploader_cmd(cmd, timeout=None):
        mp4_arg = Path(cmd[cmd.index("upload") + 1])
        vid = mp4_arg.stem
        if vid == "demo_up_unknown_005":
            return CommandResult(
                command=cmd,
                returncode=None,
                stderr="socket closed after upload stream",
                timed_out=True,
                exception="timed out",
            )
        return CommandResult(
            command=cmd,
            returncode=0,
            stdout=json.dumps({"code": 0, "data": {"bvid": "BV1demo00001"}}),
        )

    def make_translator():
        return VideoTranslator(
            consume_queue=MessageQueue.MQ_TO_TRANSLATE,
            dead_queue=MessageQueue.MQ_DEAD_TRANSLATE,
            retry_field="translate_retries",
            publish_queue=MessageQueue.MQ_TO_DOWNLOAD,
            retry_queue=MessageQueue.MQ_RETRY_TRANSLATE,
            db_operator=db,
            llm_client=OfflineFakeLLM(),
            rate_limiter=make_limiter(),
            base_dir=str(work_dir),
            throttle_seconds=0,
            event_logger=event_logger,
        )

    translator_a = make_translator()
    translator_b = make_translator()
    downloader = VideoDownloader(
        consume_queue=MessageQueue.MQ_TO_DOWNLOAD,
        dead_queue=MessageQueue.MQ_DEAD_DOWNLOAD,
        retry_field="download_retries",
        publish_queue=MessageQueue.MQ_TO_UPLOAD,
        retry_queue=MessageQueue.MQ_RETRY_DOWNLOAD,
        db_operator=db,
        command_runner=fake_downloader_cmd,
        base_dir=str(work_dir),
        event_logger=event_logger,
    )
    uploader = VideoUploader(
        consume_queue=MessageQueue.MQ_TO_UPLOAD,
        dead_queue=MessageQueue.MQ_DEAD_UPLOAD,
        retry_field="upload_retries",
        manual_review_queue=MessageQueue.MQ_MANUAL_REVIEW_UPLOAD,
        db_operator=db,
        command_runner=fake_uploader_cmd,
        base_dir=str(work_dir),
        cookies_path=str(cookies_file),
        throttle_seconds=0,
        event_logger=event_logger,
    )

    # Seed translation queue with malformed message + 5 fetched videos
    mq.enqueue(MessageQueue.MQ_TO_TRANSLATE, "{malformed-json-payload")
    for vid in [
        "demo_ok_001",
        "demo_llm_bad_002",
        "demo_dl_retry_003",
        "demo_db_fail_004",
        "demo_up_unknown_005",
    ]:
        mq.enqueue(
            MessageQueue.MQ_TO_TRANSLATE,
            {"id": vid, "translate_retries": 0, "download_retries": 0, "upload_retries": 0},
        )

    # Run 2 concurrent translators sharing the Fake Redis rate limiter
    def run_translator_worker(worker):
        mq.drain_with_consumer(worker, MessageQueue.MQ_TO_TRANSLATE)

    with ThreadPoolExecutor(max_workers=2) as pool:
        f1 = pool.submit(run_translator_worker, translator_a)
        f2 = pool.submit(run_translator_worker, translator_b)
        f1.result(timeout=10)
        f2.result(timeout=10)

    # Drain download stage
    mq.drain_with_consumer(downloader, MessageQueue.MQ_TO_DOWNLOAD)

    # Add crash-recovery message directly to upload queue and drain upload stage
    mq.enqueue(
        MessageQueue.MQ_TO_UPLOAD,
        {"id": "demo_up_crash_006", "upload_retries": 0},
    )
    mq.drain_with_consumer(uploader, MessageQueue.MQ_TO_UPLOAD)

    # Verify all engineering-evidence assertions
    assert db.rows["demo_ok_001"]["status"] == VideoStatus.UPLOADED.value
    assert db.rows["demo_ok_001"]["platform_video_id"] == "BV1demo00001"
    ok_base = Path(db.rows["demo_ok_001"]["local_path"])
    assert not ok_base.with_suffix(".mp4").exists()
    assert not ok_base.with_suffix(".png").exists()

    dead_translate_ids = [m.get("id") for m in mq.queues[MessageQueue.MQ_DEAD_TRANSLATE]]
    assert None in dead_translate_ids  # malformed payload isolated to dead queue
    assert "demo_llm_bad_002" in dead_translate_ids
    assert "demo_db_fail_004" in dead_translate_ids
    assert db.rows["demo_db_fail_004"]["status"] == VideoStatus.FETCHED.value

    dead_download_ids = [m.get("id") for m in mq.queues[MessageQueue.MQ_DEAD_DOWNLOAD]]
    assert dead_download_ids == ["demo_dl_retry_003"]

    manual_ids = [m.get("id") for m in mq.queues[MessageQueue.MQ_MANUAL_REVIEW_UPLOAD]]
    assert set(manual_ids) == {"demo_up_unknown_005", "demo_up_crash_006"}
    assert db.rows["demo_up_unknown_005"]["status"] == VideoStatus.UPLOAD_UNCERTAIN.value
    assert db.rows["demo_up_crash_006"]["status"] == VideoStatus.UPLOAD_UNCERTAIN.value
    uncertain_base = Path(db.rows["demo_up_unknown_005"]["local_path"])
    assert uncertain_base.with_suffix(".mp4").exists()
    assert uncertain_base.with_suffix(".png").exists()
    assert Path(f"{crash_local_path}.mp4").exists()

    events, skipped = trace_video.load_events(str(events_log))
    assert skipped == 0
    assert any(ev.get("event") == "rate_limited_wait" for ev in events)

    print("\n--- Pipeline Trace Summary ---")
    print(trace_video.format_summary_table(events))
    print("\n--- Single-Video Full Trace (demo_ok_001) ---")
    print(trace_video.format_video_timeline("demo_ok_001", events))
    print("\n--- Single-Video Upload Uncertain Trace (demo_up_unknown_005) ---")
    print(trace_video.format_video_timeline("demo_up_unknown_005", events))
    print("\n[PASS] All 7 offline demonstration assertions succeeded.")
    return 0


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="Run offline media-pipeline demo.")
    parser.add_argument(
        "--work-dir",
        default=None,
        help="New or empty directory for demo artifacts and logs (non-empty directories are rejected)",
    )
    parser.add_argument(
        "--keep-artifacts", action="store_true", help="Keep temporary work directory"
    )
    args = parser.parse_args(argv)

    if args.work_dir is not None:
        try:
            work_dir = Path(args.work_dir).resolve()
            work_dir.mkdir(parents=True, exist_ok=True)
            if any(work_dir.iterdir()):
                parser.error(f"--work-dir must be a new or empty directory: {work_dir}")
        except (OSError, RuntimeError) as exc:
            parser.error(f"cannot use --work-dir {args.work_dir!r}: {exc}")
        return run_demo(work_dir)

    tmp_dir = Path(tempfile.mkdtemp(prefix="media_pipeline_demo_"))
    try:
        return run_demo(tmp_dir)
    finally:
        if not args.keep_artifacts:
            shutil.rmtree(tmp_dir, ignore_errors=True)


if __name__ == "__main__":
    raise SystemExit(main())
