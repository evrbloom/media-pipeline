from concurrent.futures import ThreadPoolExecutor
import json
import math
import subprocess
import threading
from types import SimpleNamespace

import pytest

from adapter.rate_limiter import RedisRateLimiter, build_rate_limit_key
from adapter.system_invoker import CommandResult, SystemInvoker
from modules.pipeline_types import (
    DatabaseError,
    TaskOutcome,
    ValidationError,
    VideoStatus,
)
from translator import VideoTranslator
from downloader import VideoDownloader
from uploader import VideoUploader
from utils.validators import (
    build_safe_media_path,
    parse_biliup_platform_id,
    validate_media_path_within_base,
    validate_translation_output,
)


class FakeDbOperator:
    """Offline Fake DbOperator storing video rows in memory for Batch 2 tests."""

    def __init__(self, rows=None, *, fail_on=None):
        self.rows = {k: dict(v) for k, v in (rows or {}).items()}
        self.fail_on = set(fail_on or [])
        self.lock = threading.Lock()
        self.calls = []

    def query_video_info_by_id(self, video_id):
        self.calls.append(("query", video_id))
        if "query" in self.fail_on:
            raise DatabaseError("simulated query failure")
        with self.lock:
            row = self.rows.get(video_id)
            return dict(row) if row is not None else None

    def save_translation_result(
        self, video_id, title_zh, description_zh, title_bili, description_bili, local_path
    ):
        self.calls.append(("save_translation_result", video_id))
        if "save_translation_result" in self.fail_on:
            raise DatabaseError("simulated save_translation_result failure")
        with self.lock:
            row = self.rows[video_id]
            row.update(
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
        self.calls.append(("mark_video_downloaded", video_id))
        if "mark_video_downloaded" in self.fail_on:
            raise DatabaseError("simulated mark_video_downloaded failure")
        with self.lock:
            self.rows[video_id]["status"] = VideoStatus.DOWNLOADED.value
            self.rows[video_id]["last_error"] = None

    def try_claim_upload_intent(self, video_id):
        self.calls.append(("try_claim_upload_intent", video_id))
        if "try_claim_upload_intent" in self.fail_on:
            raise DatabaseError("simulated try_claim_upload_intent failure")
        with self.lock:
            row = self.rows[video_id]
            if row["status"] == VideoStatus.DOWNLOADED.value:
                row["status"] = VideoStatus.UPLOADING.value
                row["last_error"] = None
                return True, VideoStatus.UPLOADING.value
            return False, row["status"]

    def mark_upload_succeeded(self, video_id, platform_video_id):
        self.calls.append(("mark_upload_succeeded", video_id, platform_video_id))
        if "mark_upload_succeeded" in self.fail_on:
            raise DatabaseError("simulated mark_upload_succeeded failure")
        with self.lock:
            row = self.rows[video_id]
            row["status"] = VideoStatus.UPLOADED.value
            row["platform_video_id"] = platform_video_id
            row["last_error"] = None

    def mark_upload_uncertain(self, video_id, error_message):
        self.calls.append(("mark_upload_uncertain", video_id, error_message))
        if "mark_upload_uncertain" in self.fail_on:
            raise DatabaseError("simulated mark_upload_uncertain failure")
        with self.lock:
            row = self.rows[video_id]
            row["status"] = VideoStatus.UPLOAD_UNCERTAIN.value
            row["last_error"] = error_message


class FakeLLMClient:
    """Offline Fake OpenAI chat completions client."""

    def __init__(self, responses):
        self._responses = list(responses)
        self.calls = []
        self._lock = threading.Lock()
        self.chat = SimpleNamespace(completions=SimpleNamespace(create=self._create))

    def _create(self, **kwargs):
        with self._lock:
            self.calls.append(kwargs)
            idx = len(self.calls) - 1
            text = self._responses[idx] if idx < len(self._responses) else self._responses[-1]
        if isinstance(text, Exception):
            raise text
        return SimpleNamespace(choices=[SimpleNamespace(message=SimpleNamespace(content=text))])


class FakeRedisBackend:
    """Offline Fake Redis client simulating Lua token bucket atomically in memory."""

    def __init__(self, *, fail_error=None):
        self.buckets = {}
        self.now_ms = 1_000_000.0
        self.lock = threading.Lock()
        self.fail_error = fail_error
        self.eval_calls = 0

    def advance_ms(self, delta_ms: float):
        with self.lock:
            self.now_ms += delta_ms

    def eval(self, script, numkeys, key, capacity, refill_per_ms, ttl_ms):
        self.eval_calls += 1
        if self.fail_error is not None:
            raise self.fail_error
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
            missing = 1.0 - tokens
            wait_ms = math.ceil(missing / rate)
            self.buckets[key] = {"tokens": tokens, "last_refill": last_refill}
            return [0, wait_ms]


def test_llm_validation_rules_and_path_traversal_protection(tmp_path):
    base_dir = str(tmp_path)

    # Valid JSON + video_id-based local_path
    res = validate_translation_output(
        json.dumps({"title": "早晨力量训练\n第一天", "description": "完整热身与深蹲练习"}),
        base_dir=base_dir,
        channel="ExampleChannel",
        video_id="vid_001",
        original_title="Morning Strength",
        original_description="Full warmup",
        url="https://www.youtube.com/watch?v=vid_001",
    )
    assert res.title_zh == "早晨力量训练 第一天"
    assert res.title_bili == "ExampleChannel: 早晨力量训练 第一天"
    assert res.local_path == str((tmp_path / "ExampleChannel" / "vid_001").resolve())

    # Outer markdown JSON code fence stripped then validated strictly
    fenced = '```json\n{"title": "代码包裹标题", "description": "中文描述"}\n```'
    res_fenced = validate_translation_output(
        fenced,
        base_dir=base_dir,
        channel="ChannelA",
        video_id="vid_002",
        original_title="Src",
        original_description="SrcDesc",
        url="https://youtu.be/vid_002",
    )
    assert res_fenced.title_zh == "代码包裹标题"

    # Empty description allowed ONLY when source description is empty
    res_empty_src = validate_translation_output(
        '{"title": "纯标题", "description": ""}',
        base_dir=base_dir,
        channel="ChannelA",
        video_id="vid_003",
        original_title="Src",
        original_description="",
        url="https://youtu.be/vid_003",
    )
    assert res_empty_src.description_zh == ""

    bad_outputs = [
        "",
        "not json",
        'Here is result:\n```json\n{"title": "a", "description": "b"}\n```',
        '["array", "not", "object"]',
        '{"title": "missing description"}',
        '{"description": "missing title"}',
        '{"title": null, "description": "ok"}',
        '{"title": 123, "description": "ok"}',
        '{"title": true, "description": "ok"}',
        '{"title": "   ", "description": "ok"}',
        '{"title": "ok", "description": "   "}',  # non-empty original_description below
    ]
    for bad in bad_outputs:
        with pytest.raises(ValidationError):
            validate_translation_output(
                bad,
                base_dir=base_dir,
                channel="ChannelA",
                video_id="vid_bad",
                original_title="Src",
                original_description="non-empty original",
                url="https://youtu.be/vid_bad",
            )

    # Path traversal blocked in channel, video_id, and validate_media_path_within_base
    for bad_channel in ["../../etc", "foo/bar", r"foo\bar", "..", "."]:
        with pytest.raises(ValidationError):
            build_safe_media_path(base_dir, bad_channel, "vid_ok")

    for bad_vid in ["../escape", "a/b", "bad id", "."]:
        with pytest.raises(ValidationError):
            build_safe_media_path(base_dir, "SafeChannel", bad_vid)

    with pytest.raises(ValidationError):
        validate_media_path_within_base("/etc/passwd", base_dir)
    with pytest.raises(ValidationError):
        validate_media_path_within_base("../../etc/passwd", base_dir)
    with pytest.raises(ValidationError):
        validate_media_path_within_base(base_dir, base_dir)


def test_translator_controlled_chain_retry_exhaustion_and_db_block(tmp_path):
    rows = {
        "v_ok": {
            "id": "v_ok",
            "url": "https://www.youtube.com/watch?v=v_ok",
            "title": "Leg Day",
            "description": "Squats",
            "channel": "FitnessCh",
            "status": VideoStatus.FETCHED.value,
        },
        "v_bad_llm": {
            "id": "v_bad_llm",
            "url": "https://www.youtube.com/watch?v=v_bad_llm",
            "title": "Arm Day",
            "description": "Curls",
            "channel": "FitnessCh",
            "status": VideoStatus.FETCHED.value,
        },
        "v_already_dl": {
            "id": "v_already_dl",
            "url": "https://www.youtube.com/watch?v=v_already_dl",
            "title": "Done",
            "description": "Done",
            "channel": "FitnessCh",
            "status": VideoStatus.DOWNLOADED.value,
        },
    }

    # 1. Valid path
    db = FakeDbOperator(rows)
    llm = FakeLLMClient([json.dumps({"title": "练腿日", "description": "深蹲训练"})])
    translator = VideoTranslator(
        consume_queue="video_to_translate",
        dead_queue="dead_translate_queue",
        retry_field="translate_retries",
        publish_queue="video_to_download",
        retry_queue="video_to_translate.retry",
        db_operator=db,
        llm_client=llm,
        base_dir=str(tmp_path),
        throttle_seconds=0,
    )
    action = translator.process_raw_message(json.dumps({"id": "v_ok", "translate_retries": 0}))
    assert action.outcome == TaskOutcome.SUCCESS
    assert action.publish_queue == "video_to_download"
    assert db.rows["v_ok"]["status"] == VideoStatus.TRANSLATED.value
    assert db.rows["v_ok"]["local_path"] == str((tmp_path / "FitnessCh" / "v_ok").resolve())

    # 2. Bad LLM output retries 3 times then routes to dead_translate_queue, never video_to_download
    bad_llm = FakeLLMClient(["not-json", '{"title": ""}', '{"title": 1, "description": "x"}'])
    bad_translator = VideoTranslator(
        consume_queue="video_to_translate",
        dead_queue="dead_translate_queue",
        retry_field="translate_retries",
        publish_queue="video_to_download",
        retry_queue="video_to_translate.retry",
        db_operator=db,
        llm_client=bad_llm,
        base_dir=str(tmp_path),
        throttle_seconds=0,
    )
    msg = {"id": "v_bad_llm", "translate_retries": 0}
    a1 = bad_translator.process_raw_message(json.dumps(msg))
    assert a1.publish_queue == "video_to_translate.retry"
    assert a1.publish_message["translate_retries"] == 1
    a2 = bad_translator.process_raw_message(json.dumps(a1.publish_message))
    assert a2.publish_queue == "video_to_translate.retry"
    assert a2.publish_message["translate_retries"] == 2
    a3 = bad_translator.process_raw_message(json.dumps(a2.publish_message))
    assert a3.publish_queue == "dead_translate_queue"
    assert a3.publish_message["translate_retries"] == 3
    assert db.rows["v_bad_llm"]["status"] == VideoStatus.FETCHED.value

    # 3. DB failure blocks downstream publish
    failing_db = FakeDbOperator(rows, fail_on={"save_translation_result"})
    db_fail_translator = VideoTranslator(
        consume_queue="video_to_translate",
        dead_queue="dead_translate_queue",
        retry_field="translate_retries",
        publish_queue="video_to_download",
        retry_queue="video_to_translate.retry",
        db_operator=failing_db,
        llm_client=FakeLLMClient([json.dumps({"title": "ok", "description": "ok"})]),
        base_dir=str(tmp_path),
        throttle_seconds=0,
    )
    a_db_fail = db_fail_translator.process_raw_message(
        json.dumps({"id": "v_ok", "translate_retries": 0})
    )
    assert a_db_fail.outcome == TaskOutcome.RETRYABLE_FAILURE
    assert a_db_fail.publish_queue == "video_to_translate.retry"

    # 4. Already downloaded video skipped without calling LLM
    skip_llm = FakeLLMClient(["should not be called"])
    skip_translator = VideoTranslator(
        consume_queue="video_to_translate",
        dead_queue="dead_translate_queue",
        retry_field="translate_retries",
        publish_queue="video_to_download",
        retry_queue="video_to_translate.retry",
        db_operator=db,
        llm_client=skip_llm,
        base_dir=str(tmp_path),
        throttle_seconds=0,
    )
    a_skip = skip_translator.process_raw_message(
        json.dumps({"id": "v_already_dl", "translate_retries": 0})
    )
    assert a_skip.outcome == TaskOutcome.SKIPPED_IDEMPOTENT
    assert a_skip.ack is True
    assert a_skip.publish_queue is None
    assert skip_llm.calls == []


def test_biliup_platform_id_parser_strict_and_conservative():
    # JSON response sample (modeled on biliup-rs output structure; pending live verification)
    assert (
        parse_biliup_platform_id('{"code": 0, "data": {"bvid": "BV1xx411c7mD", "aid": 999}}')
        == "BV1xx411c7mD"
    )
    assert (
        parse_biliup_platform_id('INFO uploaded {"code":0,"bvid":"BV1AB1234567"}') == "BV1AB1234567"
    )
    assert parse_biliup_platform_id('bvid: "BV1Q54y1m799"') == "BV1Q54y1m799"
    assert parse_biliup_platform_id("result aid=12345678") == "av12345678"

    # Non-zero code rejected even if bvid present
    assert parse_biliup_platform_id('{"code": -400, "data": {"bvid": "BV1xx411c7mD"}}') is None
    # Generic success message or bare string inside video title must NOT guess an ID
    assert parse_biliup_platform_id("Upload finished successfully") is None
    assert parse_biliup_platform_id("Title: Review of BV1xx411c7mD camera") is None


def test_uploader_precondition_uncertain_crash_recovery_and_cleanup(tmp_path):
    cookies = tmp_path / "cookies.json"
    cookies.write_text('{"cookie": "ok"}', encoding="utf-8")

    def prepare_media(vid):
        base = tmp_path / "FitnessCh" / vid
        base.parent.mkdir(parents=True, exist_ok=True)
        mp4 = tmp_path / "FitnessCh" / f"{vid}.mp4"
        png = tmp_path / "FitnessCh" / f"{vid}.png"
        mp4.write_bytes(b"video-bytes")
        png.write_bytes(b"png-bytes")
        return str(base), mp4, png

    p_ok, mp4_ok, png_ok = prepare_media("u_ok")
    p_fail, mp4_fail, png_fail = prepare_media("u_fail")
    p_unconf, mp4_unconf, png_unconf = prepare_media("u_unconf")
    p_crash, mp4_crash, png_crash = prepare_media("u_crash")
    p_dbfail, mp4_dbfail, png_dbfail = prepare_media("u_dbfail")
    p_missing = str(tmp_path / "FitnessCh" / "u_missing")

    rows = {
        "u_ok": {
            "id": "u_ok",
            "title_bili": "T1",
            "description_bili": "D1",
            "local_path": p_ok,
            "status": "downloaded",
        },
        "u_fail": {
            "id": "u_fail",
            "title_bili": "T2",
            "description_bili": "D2",
            "local_path": p_fail,
            "status": "downloaded",
        },
        "u_unconf": {
            "id": "u_unconf",
            "title_bili": "T3",
            "description_bili": "D3",
            "local_path": p_unconf,
            "status": "downloaded",
        },
        "u_crash": {
            "id": "u_crash",
            "title_bili": "T4",
            "description_bili": "D4",
            "local_path": p_crash,
            "status": "uploading",
        },
        "u_dbfail": {
            "id": "u_dbfail",
            "title_bili": "T5",
            "description_bili": "D5",
            "local_path": p_dbfail,
            "status": "downloaded",
        },
        "u_missing": {
            "id": "u_missing",
            "title_bili": "T6",
            "description_bili": "D6",
            "local_path": p_missing,
            "status": "downloaded",
        },
        "u_done": {
            "id": "u_done",
            "title_bili": "T7",
            "description_bili": "D7",
            "local_path": p_ok,
            "status": "uploaded",
            "platform_video_id": "BV1111111111",
        },
    }
    db = FakeDbOperator(rows)
    cmd_calls = []

    def make_uploader(runner, custom_db=None):
        return VideoUploader(
            consume_queue="video_to_upload",
            dead_queue="dead_upload_queue",
            retry_field="upload_retries",
            manual_review_queue="manual_review_upload_queue",
            db_operator=custom_db or db,
            command_runner=runner,
            base_dir=str(tmp_path),
            cookies_path=str(cookies),
            throttle_seconds=0,
        )

    # 1. Precondition failure (missing files) -> dead_upload_queue, NEVER upload_uncertain, no command call
    up_missing = make_uploader(lambda cmd, timeout=None: cmd_calls.append(cmd))
    a_missing = up_missing.process_raw_message(json.dumps({"id": "u_missing", "upload_retries": 0}))
    assert a_missing.outcome == TaskOutcome.NON_RETRYABLE_FAILURE
    assert a_missing.publish_queue == "dead_upload_queue"
    assert db.rows["u_missing"]["status"] == VideoStatus.DOWNLOADED.value
    assert cmd_calls == []

    # 2. Confirmed upload success -> persists platform_video_id, then deletes local files
    up_ok = make_uploader(
        lambda cmd, timeout=None: CommandResult(
            command=cmd,
            returncode=0,
            stdout='{"code": 0, "data": {"bvid": "BV1xx411c7mD"}}',
        )
    )
    a_ok = up_ok.process_raw_message(json.dumps({"id": "u_ok", "upload_retries": 0}))
    assert a_ok.outcome == TaskOutcome.SUCCESS
    assert db.rows["u_ok"]["status"] == VideoStatus.UPLOADED.value
    assert db.rows["u_ok"]["platform_video_id"] == "BV1xx411c7mD"
    assert not mp4_ok.exists()
    assert not png_ok.exists()

    # 3. Execution timeout/error -> upload_uncertain, preserves files, manual_review_upload_queue
    up_fail = make_uploader(
        lambda cmd, timeout=None: CommandResult(
            command=cmd,
            returncode=None,
            stderr="network reset",
            timed_out=True,
            exception="timed out",
        )
    )
    a_fail = up_fail.process_raw_message(json.dumps({"id": "u_fail", "upload_retries": 0}))
    assert a_fail.outcome == TaskOutcome.UNCERTAIN_FAILURE
    assert a_fail.publish_queue == "manual_review_upload_queue"
    assert db.rows["u_fail"]["status"] == VideoStatus.UPLOAD_UNCERTAIN.value
    assert mp4_fail.exists() and png_fail.exists()

    # 4. Exit 0 without confirmable platform ID -> conservative upload_uncertain, preserves files
    up_unconf = make_uploader(
        lambda cmd, timeout=None: CommandResult(command=cmd, returncode=0, stdout="done without id")
    )
    a_unconf = up_unconf.process_raw_message(json.dumps({"id": "u_unconf", "upload_retries": 0}))
    assert a_unconf.outcome == TaskOutcome.UNCERTAIN_FAILURE
    assert a_unconf.publish_queue == "manual_review_upload_queue"
    assert db.rows["u_unconf"]["status"] == VideoStatus.UPLOAD_UNCERTAIN.value
    assert mp4_unconf.exists() and png_unconf.exists()

    # 5. Crash recovery when status is already 'uploading' -> does NOT invoke biliup, moves to upload_uncertain
    crash_calls = []
    up_crash = make_uploader(lambda cmd, timeout=None: crash_calls.append(cmd))
    a_crash = up_crash.process_raw_message(json.dumps({"id": "u_crash", "upload_retries": 0}))
    assert a_crash.outcome == TaskOutcome.UNCERTAIN_FAILURE
    assert a_crash.publish_queue == "manual_review_upload_queue"
    assert db.rows["u_crash"]["status"] == VideoStatus.UPLOAD_UNCERTAIN.value
    assert crash_calls == []
    assert mp4_crash.exists() and png_crash.exists()

    # 6. DB commit failure after confirmed biliup -> preserves files & reports platform_video_id to manual review
    db_fail = FakeDbOperator(rows, fail_on={"mark_upload_succeeded"})
    up_dbfail = make_uploader(
        lambda cmd, timeout=None: CommandResult(
            command=cmd, returncode=0, stdout='{"code": 0, "data": {"bvid": "BV1999999999"}}'
        ),
        custom_db=db_fail,
    )
    a_dbfail = up_dbfail.process_raw_message(json.dumps({"id": "u_dbfail", "upload_retries": 0}))
    assert a_dbfail.outcome == TaskOutcome.UNCERTAIN_FAILURE
    assert a_dbfail.publish_queue == "manual_review_upload_queue"
    assert a_dbfail.publish_message["last_error"]["platform_video_id"] == "BV1999999999"
    assert mp4_dbfail.exists() and png_dbfail.exists()

    # 7. Already uploaded -> idempotent skip
    skip_calls = []
    up_done = make_uploader(lambda cmd, timeout=None: skip_calls.append(cmd))
    a_done = up_done.process_raw_message(json.dumps({"id": "u_done", "upload_retries": 0}))
    assert a_done.outcome == TaskOutcome.SKIPPED_IDEMPOTENT
    assert skip_calls == []


def test_redis_rate_limiter_shared_across_workers_and_unavailable_fail_closed(tmp_path):
    # Key never contains raw secrets and rejects empty parts
    key = build_rate_limit_key("openai", "gpt-3.5-turbo", "team-alpha")
    assert key == "rate_limit:openai:gpt-3.5-turbo:team-alpha"
    with pytest.raises(ValidationError):
        build_rate_limit_key("openai", "gpt-3.5-turbo", "   ")

    # Shared FakeRedisBackend across 2 concurrent VideoTranslator workers
    backend = FakeRedisBackend()
    sleep_events = []

    def advance_sleep(sec):
        sleep_events.append(sec)
        backend.advance_ms(sec * 1000.0)

    def make_limiter():
        return RedisRateLimiter(
            redis_client=backend,
            service="openai",
            model="gpt-3.5-turbo",
            account_alias="shared-acct",
            max_requests=2,
            window_seconds=1.0,
            max_wait_seconds=10.0,
            sleep_fn=advance_sleep,
            clock_fn=lambda: backend.now_ms / 1000.0,
        )

    rows = {
        f"rv_{i}": {
            "id": f"rv_{i}",
            "url": f"https://youtu.be/rv_{i}",
            "title": f"Title {i}",
            "description": f"Desc {i}",
            "channel": "Ch",
            "status": VideoStatus.FETCHED.value,
        }
        for i in range(4)
    }
    db = FakeDbOperator(rows)
    llm1 = FakeLLMClient([json.dumps({"title": "译1", "description": "描1"})] * 2)
    llm2 = FakeLLMClient([json.dumps({"title": "译2", "description": "描2"})] * 2)

    w1 = VideoTranslator(
        "video_to_translate",
        "dead_translate_queue",
        "translate_retries",
        "video_to_download",
        retry_queue="video_to_translate.retry",
        db_operator=db,
        llm_client=llm1,
        rate_limiter=make_limiter(),
        base_dir=str(tmp_path),
        throttle_seconds=0,
    )
    w2 = VideoTranslator(
        "video_to_translate",
        "dead_translate_queue",
        "translate_retries",
        "video_to_download",
        retry_queue="video_to_translate.retry",
        db_operator=db,
        llm_client=llm2,
        rate_limiter=make_limiter(),
        base_dir=str(tmp_path),
        throttle_seconds=0,
    )

    with ThreadPoolExecutor(max_workers=2) as pool:
        futs = [
            pool.submit(w1.process_raw_message, json.dumps({"id": "rv_0", "translate_retries": 0})),
            pool.submit(w2.process_raw_message, json.dumps({"id": "rv_1", "translate_retries": 0})),
            pool.submit(w1.process_raw_message, json.dumps({"id": "rv_2", "translate_retries": 0})),
            pool.submit(w2.process_raw_message, json.dumps({"id": "rv_3", "translate_retries": 0})),
        ]
        actions = [f.result(timeout=5) for f in futs]

    assert all(a.outcome == TaskOutcome.SUCCESS for a in actions)
    assert all(a.publish_message["translate_retries"] == 0 for a in actions)
    assert len(sleep_events) >= 2  # shared bucket throttled requests 3 & 4 without failing them

    # Redis unavailable -> fail-closed: pauses, does NOT call LLM, requeues without incrementing retries
    down_backend = FakeRedisBackend(fail_error=ConnectionError("redis down"))
    pause_calls = []
    down_llm = FakeLLMClient(["must not call"])
    down_limiter = RedisRateLimiter(
        redis_client=down_backend,
        service="openai",
        model="gpt-3.5-turbo",
        account_alias="shared-acct",
        unavailable_pause_seconds=2.5,
        sleep_fn=pause_calls.append,
    )
    down_worker = VideoTranslator(
        "video_to_translate",
        "dead_translate_queue",
        "translate_retries",
        "video_to_download",
        retry_queue="video_to_translate.retry",
        db_operator=db,
        llm_client=down_llm,
        rate_limiter=down_limiter,
        base_dir=str(tmp_path),
        throttle_seconds=0,
    )
    down_action = down_worker.process_raw_message(
        json.dumps({"id": "rv_0", "translate_retries": 0})
    )
    assert down_action.ack is False
    assert down_action.requeue is True
    assert down_action.publish_queue is None
    assert pause_calls == [2.5]
    assert down_llm.calls == []


def test_system_invoker_and_downloader_structured_outcomes(monkeypatch, tmp_path):
    # SystemInvoker structured results
    monkeypatch.setattr(
        "adapter.system_invoker.subprocess.run",
        lambda *a, **kw: subprocess.CompletedProcess(
            args=a[0], returncode=0, stdout="ok", stderr=""
        ),
    )
    ok_res = SystemInvoker.run_command(["echo", "ok"])
    assert ok_res.ok is True
    assert ok_res.stdout == "ok"

    def raise_timeout(*a, **kw):
        raise subprocess.TimeoutExpired(cmd=a[0], timeout=1, output=b"part", stderr=b"late")

    monkeypatch.setattr("adapter.system_invoker.subprocess.run", raise_timeout)
    to_res = SystemInvoker.run_command(["sleep", "5"], timeout=1)
    assert to_res.ok is False
    assert to_res.timed_out is True
    assert to_res.stdout == "part"
    assert to_res.stderr == "late"

    # Downloader path validation + retryable command failure + success
    safe_local = str((tmp_path / "Ch" / "d_ok").resolve())
    rows = {
        "d_ok": {
            "id": "d_ok",
            "local_path": safe_local,
            "channel_id": "@ch",
            "status": "translated",
        },
        "d_escape": {
            "id": "d_escape",
            "local_path": "/etc/passwd",
            "channel_id": "@ch",
            "status": "translated",
        },
    }
    db = FakeDbOperator(rows)

    dl_fail = VideoDownloader(
        "video_to_download",
        "dead_download_queue",
        "download_retries",
        "video_to_upload",
        retry_queue="video_to_download.retry",
        db_operator=db,
        command_runner=lambda cmd, timeout=None: CommandResult(
            command=cmd, returncode=1, stderr="429 too many requests"
        ),
        base_dir=str(tmp_path),
    )
    a_dl_fail = dl_fail.process_raw_message(json.dumps({"id": "d_ok", "download_retries": 0}))
    assert a_dl_fail.outcome == TaskOutcome.RETRYABLE_FAILURE
    assert a_dl_fail.publish_queue == "video_to_download.retry"
    assert db.rows["d_ok"]["status"] == VideoStatus.TRANSLATED.value

    a_dl_escape = dl_fail.process_raw_message(json.dumps({"id": "d_escape", "download_retries": 0}))
    assert a_dl_escape.outcome == TaskOutcome.NON_RETRYABLE_FAILURE
    assert a_dl_escape.publish_queue == "dead_download_queue"

    dl_ok = VideoDownloader(
        "video_to_download",
        "dead_download_queue",
        "download_retries",
        "video_to_upload",
        retry_queue="video_to_download.retry",
        db_operator=db,
        command_runner=lambda cmd, timeout=None: CommandResult(
            command=cmd, returncode=0, stdout="downloaded"
        ),
        base_dir=str(tmp_path),
    )
    a_dl_ok = dl_ok.process_raw_message(json.dumps({"id": "d_ok", "download_retries": 0}))
    assert a_dl_ok.outcome == TaskOutcome.SUCCESS
    assert a_dl_ok.publish_queue == "video_to_upload"
    assert db.rows["d_ok"]["status"] == VideoStatus.DOWNLOADED.value
