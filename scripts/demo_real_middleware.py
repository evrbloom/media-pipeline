#!/usr/bin/env python3
"""
[EXPERIMENTAL L2 / REAL MIDDLEWARE: PostgreSQL + RabbitMQ + Redis | FAKE EXTERNAL STUBS: LLM/yt-dlp/biliup]

Unverified integration probe for isolated PostgreSQL, RabbitMQ, and Redis.
It writes schema and synthetic state and skips the downloader worker.
Intended observations:
1. Two VideoTranslator workers sharing a real Redis Lua token-bucket rate limiter
2. Delayed retry delivery through Quorum Queue + TTL + at-least-once DLX
3. Pausing one worker to observe RabbitMQ backlog, then resuming drain
4. Upload uncertain outcome preserving local files, DB status='upload_uncertain',
   and routing an inspection message to manual_review_upload_queue
"""

import json
from pathlib import Path
import sys
import tempfile
import threading
import time
from types import SimpleNamespace

REPO_ROOT = Path(__file__).resolve().parent.parent
SRC_DIR = REPO_ROOT / "src"
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))
if str(REPO_ROOT / "scripts") not in sys.path:
    sys.path.insert(0, str(REPO_ROOT / "scripts"))

from adapter.db_operator import DbOperator
from adapter.mq_manager import MqManager
from adapter.rate_limiter import RedisRateLimiter
from adapter.system_invoker import CommandResult
from modules.pipeline_types import VideoStatus
from translator import VideoTranslator
from uploader import VideoUploader
from utils.config import MessageQueue
from utils.logger import StageEventLogger
import trace_video


class StubLLMClient:
    """Fake OpenAI stub for real-middleware demonstration (avoids paid API calls)."""

    def __init__(self, fail_once_ids=None):
        self.fail_once_ids = set(fail_once_ids or [])
        self._seen = set()
        self._lock = threading.Lock()
        self.chat = SimpleNamespace(completions=SimpleNamespace(create=self._create))

    def _create(self, **kwargs):
        prompt = kwargs["messages"][1]["content"]
        with self._lock:
            for vid in list(self.fail_once_ids):
                if vid in prompt and vid not in self._seen:
                    self._seen.add(vid)
                    return SimpleNamespace(
                        choices=[
                            SimpleNamespace(message=SimpleNamespace(content="not-json-retry-once"))
                        ]
                    )
        content = json.dumps(
            {
                "title": "真实中间件联调译文",
                "description": "通过真实 Redis 共享限流与 RabbitMQ 延迟重试处理",
            },
            ensure_ascii=False,
        )
        return SimpleNamespace(choices=[SimpleNamespace(message=SimpleNamespace(content=content))])


def apply_schema():
    sql_path = REPO_ROOT / "etc" / "create_table.sql"
    mig_path = REPO_ROOT / "etc" / "migrations" / "001_add_pipeline_tracking.sql"
    cursor, conn = DbOperator.conn_db()
    try:
        cursor.execute(sql_path.read_text(encoding="utf-8"))
        conn.commit()
        cursor.execute(mig_path.read_text(encoding="utf-8"))
        conn.commit()
    finally:
        DbOperator.close_db(cursor, conn)


def inspect_queue_counts(queue_name: str):
    conn = MqManager.connect_rabbitmq()
    try:
        ch = conn.channel()
        res = ch.queue_declare(queue=queue_name, passive=True)
        return res.method.message_count, res.method.consumer_count
    finally:
        conn.close()


def main() -> int:
    print("=" * 88)
    print(
        "[EXPERIMENTAL L2 / REAL MIDDLEWARE: PostgreSQL + RabbitMQ + Redis | FAKE EXTERNAL STUBS: LLM/yt-dlp/biliup]"
    )
    print("=" * 88)

    work_dir = Path(tempfile.mkdtemp(prefix="real_mw_demo_"))
    events_log = work_dir / "logs" / "pipeline_events.jsonl"
    event_logger = StageEventLogger(log_file=str(events_log))
    cookies_file = work_dir / "biliup_cookies.json"
    cookies_file.write_text('{"demo": true}', encoding="utf-8")

    apply_schema()

    demo_ids = ["mw_demo_001", "mw_demo_002", "mw_demo_003", "mw_demo_004"]
    for idx, vid in enumerate(demo_ids, start=1):
        DbOperator.insert_video_info(
            {
                "id": vid,
                "url": f"https://www.youtube.com/watch?v={vid}",
                "title": f"Middleware Demo Video {idx} ({vid})",
                "description": f"Synthetic integration video {idx}",
                "status": VideoStatus.FETCHED.value,
                "uploader": "DemoChannel",
                "uploader_id": "@democh",
                "channel": "DemoChannel",
                "channel_id": "@democh",
                "duration": 120,
                "duration_string": "2:00",
                "view_count": 100,
                "playlist": "DemoPL",
                "playlist_id": "PL_MW",
                "playlist_title": "DemoPL",
                "playlist_index": idx,
                "last_playlist_index": len(demo_ids),
            }
        )

    # Clear or declare queues & push initial translation batch
    conn = MqManager.connect_rabbitmq()
    ch = conn.channel()
    MqManager.configure_channel(ch)
    for q in (
        MessageQueue.MQ_TO_TRANSLATE,
        MessageQueue.MQ_DEAD_TRANSLATE,
        MessageQueue.MQ_TO_DOWNLOAD,
        MessageQueue.MQ_TO_UPLOAD,
        MessageQueue.MQ_DEAD_UPLOAD,
        MessageQueue.MQ_MANUAL_REVIEW_UPLOAD,
    ):
        MqManager.declare_queue(ch, q)
    MqManager.declare_retry_queue(
        ch,
        MessageQueue.MQ_RETRY_TRANSLATE,
        MessageQueue.MQ_TO_TRANSLATE,
        ttl_ms=3000,
    )
    for vid in demo_ids:
        MqManager.push_message_to_channel(
            ch,
            MessageQueue.MQ_TO_TRANSLATE,
            {"id": vid, "translate_retries": 0, "download_retries": 0, "upload_retries": 0},
        )
    conn.close()

    llm_stub = StubLLMClient(fail_once_ids={"mw_demo_002"})
    workers = []
    for _ in range(2):
        limiter = RedisRateLimiter(
            service="openai",
            model="gpt-3.5-turbo",
            account_alias="real-mw-demo",
            max_requests=2,
            window_seconds=4.0,
            max_wait_seconds=15.0,
            event_logger=event_logger,
        )
        worker = VideoTranslator(
            consume_queue=MessageQueue.MQ_TO_TRANSLATE,
            dead_queue=MessageQueue.MQ_DEAD_TRANSLATE,
            retry_field="translate_retries",
            publish_queue=MessageQueue.MQ_TO_DOWNLOAD,
            retry_queue=MessageQueue.MQ_RETRY_TRANSLATE,
            retry_delay_ms=3000,
            llm_client=llm_stub,
            rate_limiter=limiter,
            base_dir=str(work_dir),
            throttle_seconds=0,
            event_logger=event_logger,
        )
        worker.start()
        workers.append(worker)

    # Wait briefly to let shared Redis rate limiting + delayed retry execute, then pause worker[0]
    time.sleep(6.0)
    if workers[0].connection and workers[0].connection.is_open:
        workers[0].connection.add_callback_threadsafe(workers[0].channel.stop_consuming)
    workers[0].join(timeout=5)
    msg_cnt, cons_cnt = inspect_queue_counts(MessageQueue.MQ_TO_TRANSLATE)
    print(
        f"After pausing worker-0: queue={MessageQueue.MQ_TO_TRANSLATE}, ready={msg_cnt}, consumers={cons_cnt}"
    )

    # Wait for remaining worker to drain retries & backlog, then stop it
    time.sleep(5.0)
    if workers[1].connection and workers[1].connection.is_open:
        workers[1].connection.add_callback_threadsafe(workers[1].channel.stop_consuming)
    workers[1].join(timeout=5)

    # Verify upload uncertain flow with real PostgreSQL & RabbitMQ
    target_id = "mw_demo_001"
    row = DbOperator.query_video_info_by_id(target_id)
    local_path = Path(row["local_path"])
    local_path.parent.mkdir(parents=True, exist_ok=True)
    local_path.with_suffix(".mp4").write_bytes(b"real-mw-demo-mp4")
    local_path.with_suffix(".png").write_bytes(b"real-mw-demo-png")
    DbOperator.mark_video_downloaded(target_id)

    uploader = VideoUploader(
        consume_queue=MessageQueue.MQ_TO_UPLOAD,
        dead_queue=MessageQueue.MQ_DEAD_UPLOAD,
        retry_field="upload_retries",
        manual_review_queue=MessageQueue.MQ_MANUAL_REVIEW_UPLOAD,
        command_runner=lambda cmd, timeout=None: CommandResult(
            command=cmd, returncode=1, stderr="simulated upload network interruption"
        ),
        base_dir=str(work_dir),
        cookies_path=str(cookies_file),
        throttle_seconds=0,
        event_logger=event_logger,
    )
    action = uploader.process_raw_message(json.dumps({"id": target_id, "upload_retries": 0}))
    conn = MqManager.connect_rabbitmq()
    ch = conn.channel()
    MqManager.configure_channel(ch)
    MqManager.push_message_to_channel(ch, action.publish_queue, action.publish_message)
    conn.close()

    final_row = DbOperator.query_video_info_by_id(target_id)
    print(
        f"Upload uncertain check: status={final_row['status']}, "
        f"mp4_exists={local_path.with_suffix('.mp4').exists()}, "
        f"png_exists={local_path.with_suffix('.png').exists()}"
    )
    review_cnt, _ = inspect_queue_counts(MessageQueue.MQ_MANUAL_REVIEW_UPLOAD)
    print(f"Manual review queue depth: {review_cnt}")

    events, _ = trace_video.load_events(str(events_log))
    print("\n--- Real Middleware Trace Summary ---")
    print(trace_video.format_summary_table(events))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
