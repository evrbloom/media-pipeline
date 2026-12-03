"""Only synthetic SDK, DB, broker and CLI substitutes; no live SDK or network."""

import json
import logging
import os
from pathlib import Path
from types import SimpleNamespace

import pytest

from adapter import model_gateway
from adapter.system_invoker import CommandResult
from modules.pipeline_types import MessagePublishError, RateLimiterUnavailableError, TaskOutcome
from policies.example import ExampleMediaPolicy
from translator import VideoTranslator
from uploader import VideoUploader
from utils.config import ModelConfig
from utils.logger import StageEventLogger

from test_batch1_reliability import FakeChannel, FakeConnection
from test_batch2_ai_upload_redis import FakeDbOperator, FakeLLMClient

VALID_RESPONSE = json.dumps({"title": "示例标题", "description": "示例简介"})
PRIVATE_MARKER = "SYNTHETIC_PRIVATE_MODEL_DETAIL"


class FakeAPIConnectionError(Exception):
    pass


class FakeAPITimeoutError(FakeAPIConnectionError):
    pass


class FakeAPIStatusError(Exception):
    def __init__(self, status_code):
        super().__init__(PRIVATE_MARKER)
        self.status_code = status_code
        self.body = {"error": PRIVATE_MARKER}
        self.request = SimpleNamespace(
            headers={"Authorization": PRIVATE_MARKER}, content=PRIVATE_MARKER
        )


class SDKHarness:
    """Matches reviewed v1.59.6 constructor keywords and exception hierarchy."""

    APIConnectionError = FakeAPIConnectionError
    APITimeoutError = FakeAPITimeoutError
    APIStatusError = FakeAPIStatusError

    def __init__(self, responses):
        self.client = FakeLLMClient(responses)
        self.constructed = []
        self.closed = []

    def OpenAI(self, *, api_key, timeout, max_retries):
        self.constructed.append(
            {"api_key": api_key, "timeout": timeout, "max_retries": max_retries}
        )
        return SimpleNamespace(chat=self.client.chat, close=lambda: self.closed.append(True))


def translator_worker(tmp_path, monkeypatch, responses, **kwargs):
    sdk = SDKHarness(responses)
    monkeypatch.setattr(model_gateway, "sdk", sdk)
    monkeypatch.setenv("OPENAI_API_KEY", "synthetic-test-key")
    rows = {
        video_id: {
            "id": video_id,
            "title": "SYNTHETIC_REQUEST_BODY",
            "description": "Source description",
            "channel": "Example",
            "status": "fetched",
            "url": "https://example.invalid/video",
        }
        for video_id in ["example_001", "example_002"]
    }
    db = FakeDbOperator(rows)
    worker = VideoTranslator(
        "video_to_translate",
        "dead_translate_queue",
        "translate_retries",
        "video_to_download",
        retry_queue="video_to_translate.retry",
        db_operator=db,
        base_dir=str(tmp_path),
        throttle_seconds=0,
        event_logger=StageEventLogger(str(tmp_path / "events.jsonl")),
        **kwargs,
    )
    return worker, db, sdk


def upload_worker(tmp_path, options, *, updates=None, cookies_value=None):
    base = tmp_path / "example_001"
    base.with_suffix(".mp4").write_bytes(b"synthetic-video")
    base.with_suffix(".png").write_bytes(b"synthetic-cover")
    credentials = tmp_path / "synthetic_auth.json"
    credentials.write_text("{}")
    row = {
        "id": "example_001",
        "status": "downloaded",
        "title_bili": "Example",
        "description_bili": "Example description",
        "local_path": str(base),
        **(updates or {}),
    }
    db = FakeDbOperator({"example_001": row})
    calls = []

    class Policy(ExampleMediaPolicy):
        def upload_options(self):
            return options

    def cli(command, timeout):
        calls.append(command)
        return CommandResult(command, 0, stdout='{"code":0,"data":{"bvid":"BV1xx411c7mD"}}')

    worker = VideoUploader(
        "u",
        "dead_u",
        "upload_retries",
        db_operator=db,
        command_runner=cli,
        policy=Policy(),
        base_dir=str(tmp_path),
        cookies_path=cookies_value if cookies_value is not None else str(credentials),
        throttle_seconds=0,
        event_logger=StageEventLogger(str(tmp_path / "events.jsonl")),
    )
    return worker, db, calls, base


@pytest.mark.parametrize(
    "options", [None, "--tag example", [None], [123], ["--tag", "bad\x00arg"], {"--tag": "example"}]
)
def test_invalid_upload_options_never_claim_or_invoke_cli(tmp_path, options):
    worker, db, calls, base = upload_worker(tmp_path, options)
    try:
        action = worker.process_raw_message('{"id":"example_001"}')
        assert action.outcome == TaskOutcome.NON_RETRYABLE_FAILURE
        assert action.error_type == "PreconditionError" and action.publish_queue == "dead_u"
        assert not any(c[0] == "try_claim_upload_intent" for c in db.calls)
        assert db.rows["example_001"]["status"] == "downloaded" and calls == []
        assert base.with_suffix(".mp4").exists() and base.with_suffix(".png").exists()
    finally:
        worker._executor.shutdown(wait=True)


@pytest.mark.parametrize(
    "updates,cookies_value",
    [
        ({"title_bili": "bad\x00title"}, None),
        ({"description_bili": "bad\x00description"}, None),
        ({}, "bad\x00credential-path"),
        ({}, 123),
    ],
)
def test_complete_upload_argv_is_validated_before_cas(tmp_path, updates, cookies_value):
    worker, db, calls, base = upload_worker(
        tmp_path, [], updates=updates, cookies_value=cookies_value
    )
    try:
        action = worker.process_raw_message('{"id":"example_001"}')
        assert action.outcome == TaskOutcome.NON_RETRYABLE_FAILURE
        assert not any(c[0] == "try_claim_upload_intent" for c in db.calls)
        assert db.rows["example_001"]["status"] == "downloaded" and calls == []
        assert base.with_suffix(".mp4").exists() and base.with_suffix(".png").exists()
    finally:
        worker._executor.shutdown(wait=True)


@pytest.mark.parametrize("options", [[], ["--tag", "example"], ("--tag", "example")])
def test_valid_upload_options_keep_confirmed_upload_behavior(tmp_path, options):
    worker, db, calls, base = upload_worker(tmp_path, options)
    try:
        assert worker.process_raw_message('{"id":"example_001"}').outcome == TaskOutcome.SUCCESS
        assert len(calls) == 1 and all(
            isinstance(arg, str) and "\x00" not in arg for arg in calls[0]
        )
        assert sum(c[0] == "try_claim_upload_intent" for c in db.calls) == 1
        assert db.rows["example_001"]["status"] == "uploaded"
        assert not base.with_suffix(".mp4").exists() and not base.with_suffix(".png").exists()
    finally:
        worker._executor.shutdown(wait=True)


@pytest.mark.parametrize("state", ["uploaded", "uploading", "upload_uncertain"])
def test_upload_losing_cas_never_calls_cli_or_removes_files(tmp_path, monkeypatch, state):
    worker, db, calls, base = upload_worker(tmp_path, [])

    def lost_claim(video_id):
        db.rows[video_id]["status"] = state
        return False, state

    monkeypatch.setattr(db, "try_claim_upload_intent", lost_claim)
    action = worker.process_raw_message('{"id":"example_001"}')
    expected = (
        TaskOutcome.SKIPPED_IDEMPOTENT if state == "uploaded" else TaskOutcome.UNCERTAIN_FAILURE
    )
    assert action.outcome == expected
    assert action.publish_queue == (None if state == "uploaded" else "manual_review_upload_queue")
    assert db.rows["example_001"]["status"] == (
        "uploaded" if state == "uploaded" else "upload_uncertain"
    )
    assert not calls and base.with_suffix(".mp4").is_file() and base.with_suffix(".png").is_file()


def test_cleanup_failure_after_confirmed_upload_is_reported_without_reupload(tmp_path, monkeypatch):
    worker, db, calls, base = upload_worker(tmp_path, [])
    video_file = base.with_suffix(".mp4")
    cover_file = base.with_suffix(".png")
    remove = os.remove
    cleanup_attempts = []

    def fail_video_cleanup(path, *args, **kwargs):
        path = Path(path)
        if path in {video_file, cover_file}:
            assert db.rows["example_001"]["status"] == "uploaded"
            assert db.rows["example_001"]["platform_video_id"] == "BV1xx411c7mD"
            cleanup_attempts.append(path)
            if path == video_file:
                raise PermissionError("synthetic deletion failure")
        return remove(path, *args, **kwargs)

    monkeypatch.setattr(os, "remove", fail_video_cleanup)
    message = '{"id":"example_001"}'
    action = worker.process_raw_message(message)
    assert action.outcome == TaskOutcome.SUCCESS
    assert action.ack and action.publish_queue is None
    events = [json.loads(line) for line in (tmp_path / "events.jsonl").read_text().splitlines()]
    assert events[-1]["cleanup_failed_artifacts"] == ["video"]
    assert cleanup_attempts == [video_file, cover_file] and len(calls) == 1
    assert video_file.is_file() and not cover_file.exists()
    assert worker.process_raw_message(message).outcome == TaskOutcome.SKIPPED_IDEMPOTENT
    assert len(calls) == 1


@pytest.mark.parametrize("configured,expected", [("60", 60.0), ("12.5", 12.5)])
def test_default_sdk_constructor_and_request_receive_budget(
    tmp_path, monkeypatch, configured, expected
):
    monkeypatch.setattr(ModelConfig, "REQUEST_TIMEOUT_SECONDS", configured)
    worker, db, sdk = translator_worker(tmp_path, monkeypatch, [VALID_RESPONSE])
    try:
        assert worker.process_raw_message('{"id":"example_001"}').outcome == TaskOutcome.SUCCESS
        assert sdk.constructed == [
            {"api_key": "synthetic-test-key", "timeout": expected, "max_retries": 0}
        ]
        assert len(sdk.client.calls) == 1 and sdk.client.calls[0]["timeout"] == expected
        assert len(sdk.closed) == 1 and db.rows["example_001"]["status"] == "translated"
    finally:
        worker._executor.shutdown(wait=True)


@pytest.mark.parametrize("timeout", ["0", "-1", "nan", "inf", "-inf", "invalid", "", True, None])
def test_invalid_timeout_configuration_is_retained_without_model_call(
    tmp_path, monkeypatch, timeout
):
    monkeypatch.setattr(ModelConfig, "REQUEST_TIMEOUT_SECONDS", timeout)
    worker, db, sdk = translator_worker(tmp_path, monkeypatch, [VALID_RESPONSE])
    try:
        action = worker.process_raw_message('{"id":"example_001"}')
        assert action.error_type == "ModelConfigurationError"
        assert action.outcome == TaskOutcome.NON_RETRYABLE_FAILURE
        assert action.publish_queue == "dead_translate_queue"
        assert sdk.constructed == [] and sdk.client.calls == []
        assert db.rows["example_001"]["status"] == "fetched"
    finally:
        worker._executor.shutdown(wait=True)


@pytest.mark.parametrize("missing", ["key", "blank_key", "sdk", "model"])
def test_missing_configuration_goes_to_dead_queue_without_request(tmp_path, monkeypatch, missing):
    worker, db, sdk = translator_worker(
        tmp_path, monkeypatch, [VALID_RESPONSE], model="" if missing == "model" else "example-model"
    )
    if missing == "key":
        monkeypatch.delenv("OPENAI_API_KEY")
    elif missing == "blank_key":
        monkeypatch.setenv("OPENAI_API_KEY", " ")
    elif missing == "sdk":
        monkeypatch.setattr(model_gateway, "sdk", None)
    try:
        action = worker.process_raw_message('{"id":"example_001"}')
        assert action.error_type == "ModelConfigurationError"
        assert (
            action.outcome == TaskOutcome.NON_RETRYABLE_FAILURE
            and action.publish_queue == "dead_translate_queue"
        )
        assert sdk.constructed == [] and sdk.client.calls == []
        assert db.rows["example_001"]["status"] == "fetched"
    finally:
        worker._executor.shutdown(wait=True)


@pytest.mark.parametrize(
    "status", [400, 401, 403, 404, 405, 413, 415, 422, 408, 409, 429, 500, 503]
)
def test_http_error_classification_and_safe_summary(tmp_path, monkeypatch, capfd, status):
    worker, db, sdk = translator_worker(tmp_path, monkeypatch, [FakeAPIStatusError(status)])
    try:
        action = worker.process_raw_message('{"id":"example_001","title":"SYNTHETIC_REQUEST_BODY"}')
        transient = status in (408, 409, 429, 500, 503)
        assert action.outcome == (
            TaskOutcome.RETRYABLE_FAILURE if transient else TaskOutcome.NON_RETRYABLE_FAILURE
        )
        assert action.publish_queue == (
            "video_to_translate.retry" if transient else "dead_translate_queue"
        )
        assert len(sdk.client.calls) == 1 and db.rows["example_001"]["status"] == "fetched"
        worker.channel = FakeChannel()
        worker.connection = FakeConnection(worker.channel)
        worker.finalize_delivery(42, action)
        assert worker.channel.acked == [42]
        logs = (tmp_path / "events.jsonl").read_text() + capfd.readouterr().err
        assert PRIVATE_MARKER not in logs and "SYNTHETIC_REQUEST_BODY" not in logs
        assert PRIVATE_MARKER not in json.dumps(action.publish_message)
    finally:
        worker._executor.shutdown(wait=True)


@pytest.mark.parametrize(
    "failure",
    [
        '{"title":123,"description":"SYNTHETIC_PRIVATE_MODEL_DETAIL"}',
        FakeAPITimeoutError(PRIVATE_MARKER),
        FakeAPIConnectionError(PRIVATE_MARKER),
        FakeAPIStatusError(503),
        FakeAPIStatusError(429),
        RuntimeError(PRIVATE_MARKER),
    ],
)
def test_retryable_failures_make_exactly_three_model_calls(tmp_path, monkeypatch, failure):
    worker, db, sdk = translator_worker(tmp_path, monkeypatch, [failure])
    try:
        message = {"id": "example_001", "translate_retries": 0}
        for attempt in range(1, 4):
            action = worker.process_raw_message(json.dumps(message))
            assert action.publish_queue == (
                "video_to_translate.retry" if attempt < 3 else "dead_translate_queue"
            )
            assert action.publish_message["translate_retries"] == attempt
            assert len(sdk.client.calls) == attempt
            assert PRIVATE_MARKER not in json.dumps(action.publish_message)
            message = action.publish_message
        worker.process_raw_message(json.dumps(message))
        assert len(sdk.client.calls) == len(sdk.constructed) == len(sdk.closed) == 3
        assert all(c["max_retries"] == 0 and c["timeout"] == 60.0 for c in sdk.constructed)
        assert db.rows["example_001"]["status"] == "fetched"
    finally:
        worker._executor.shutdown(wait=True)


def test_fatal_error_publish_failure_keeps_original_and_worker_continues(tmp_path, monkeypatch):
    worker, db, sdk = translator_worker(
        tmp_path, monkeypatch, [FakeAPIStatusError(401), VALID_RESPONSE]
    )
    try:
        action = worker.process_raw_message('{"id":"example_001"}')
        channel = FakeChannel(publish_error=MessagePublishError(PRIVATE_MARKER))
        worker.connection = FakeConnection(channel)
        worker.channel = channel
        worker.finalize_delivery(1, action)
        assert channel.acked == [] and channel.nacked == [(1, True)]
        channel.publish_error = None
        worker.finalize_delivery(2, action)
        assert (
            channel.acked == [2] and channel.published[-1]["routing_key"] == "dead_translate_queue"
        )
        healthy = worker.process_raw_message('{"id":"example_002"}')
        worker.finalize_delivery(3, healthy)
        assert healthy.outcome == TaskOutcome.SUCCESS and channel.acked == [2, 3]
        assert len(sdk.client.calls) == 2
        assert (
            db.rows["example_001"]["status"] == "fetched"
            and db.rows["example_002"]["status"] == "translated"
        )
    finally:
        worker._executor.shutdown(wait=True)


def test_redis_pause_precedes_default_model_construction(tmp_path, monkeypatch):
    def unavailable(**kwargs):
        raise RateLimiterUnavailableError("Synthetic limiter unavailable")

    worker, db, sdk = translator_worker(
        tmp_path,
        monkeypatch,
        [VALID_RESPONSE],
        rate_limiter=SimpleNamespace(acquire_or_wait=unavailable),
    )
    try:
        message = {"id": "example_001", "translate_retries": 1}
        action = worker.process_raw_message(json.dumps(message))
        assert action.ack is False and action.requeue is True and action.publish_queue is None
        assert message["translate_retries"] == 1 and action.attempt == 2
        assert sdk.constructed == [] and sdk.client.calls == []
    finally:
        worker._executor.shutdown(wait=True)


def test_injected_sdk_client_receives_with_options_budget(tmp_path, monkeypatch):
    client = FakeLLMClient([VALID_RESPONSE])
    options = []
    client.with_options = lambda **kwargs: options.append(kwargs) or client
    worker, db, sdk = translator_worker(
        tmp_path, monkeypatch, [VALID_RESPONSE], llm_client=client, request_timeout_seconds=7.5
    )
    try:
        assert worker.process_raw_message('{"id":"example_001"}').outcome == TaskOutcome.SUCCESS
        assert options == [{"timeout": 7.5, "max_retries": 0}]
        assert len(client.calls) == 1 and client.calls[0]["timeout"] == 7.5
        assert sdk.constructed == []
    finally:
        worker._executor.shutdown(wait=True)


def test_sdk_diagnostics_and_constructor_error_details_are_not_logged(
    tmp_path, monkeypatch, caplog
):
    worker, db, sdk = translator_worker(tmp_path, monkeypatch, [FakeAPIStatusError(401)])
    create = sdk.client.chat.completions.create

    def noisy_sdk(**kwargs):
        logging.getLogger("openai._base_client").warning(PRIVATE_MARKER)
        return create(**kwargs)

    sdk.client.chat.completions.create = noisy_sdk
    try:
        with caplog.at_level(logging.DEBUG, logger="openai._base_client"):
            action = worker.process_raw_message('{"id":"example_001"}')
        assert action.outcome == TaskOutcome.NON_RETRYABLE_FAILURE
        assert PRIVATE_MARKER not in caplog.text

        def broken_factory(**kwargs):
            raise ValueError(PRIVATE_MARKER)

        monkeypatch.setattr(sdk, "OpenAI", broken_factory)
        action = worker.process_raw_message('{"id":"example_002"}')
        assert action.error_type == "ModelConfigurationError"
        assert PRIVATE_MARKER not in json.dumps(action.publish_message)
        assert PRIVATE_MARKER not in (tmp_path / "events.jsonl").read_text()
        assert len(sdk.client.calls) == 1
    finally:
        worker._executor.shutdown(wait=True)
