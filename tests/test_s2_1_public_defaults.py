"""S2-1 behavior checks using synthetic inputs and explicit external substitutes."""

import json
from pathlib import Path
import re
import subprocess
import sys
from types import SimpleNamespace

import pytest

import infofetcher
from adapter.db_operator import DbOperator
from adapter.mq_manager import MqManager
from downloader import VideoDownloader
from modules.infos import ChannelInfo
from modules.pipeline_types import PreconditionError, TaskOutcome, ValidationError
from policies.contracts import PublicationMetadata
from policies.example import ExampleMediaPolicy
from translator import VideoTranslator
from uploader import VideoUploader
from utils.config import BaseConfig
from utils.validators import build_safe_media_path, validate_translation_output
from utils.video_id import MAX_VIDEO_ID_LENGTH, validate_video_id

from test_batch1_reliability import DummyConsumer, FakeChannel, FakeConnection
from test_batch2_ai_upload_redis import FakeDbOperator

REPO_ROOT = Path(__file__).resolve().parent.parent


def isolated_env(tmp_path, **extra):
    """Do not inherit credentials, Python plugins, user config or log paths."""
    return {
        "PATH": "/usr/bin:/bin:/usr/sbin:/sbin",
        "PYTHONDONTWRITEBYTECODE": "1",
        "PYTEST_DISABLE_PLUGIN_AUTOLOAD": "1",
        "MEDIA_BASE_DIR": str(tmp_path / "runtime"),
        "PIPELINE_EVENTS_LOG": str(tmp_path / "runtime" / "events.jsonl"),
        "TMPDIR": str(tmp_path),
        "TZ": "Asia/Shanghai",
        **extra,
    }


@pytest.mark.parametrize("raw_id", ["A" * 20, "  Abc_123-safe  "])
def test_id_normalized_consistently_at_all_boundaries(raw_id, monkeypatch, tmp_path):
    expected = raw_id.strip()
    assert validate_video_id(raw_id) == expected
    assert Path(build_safe_media_path(str(tmp_path), "ExampleChannel", raw_id)).name == expected
    fetcher = infofetcher.VideoInfoFetcher(ChannelInfo("@synthetic", "ExampleChannel"))
    assert fetcher.parse_video_details({"id": raw_id})["id"] == expected

    inserted = []
    cursor = SimpleNamespace(
        rowcount=1, execute=lambda sql, data: inserted.append(data["id"]), close=lambda: None
    )
    conn = SimpleNamespace(commit=lambda: None, rollback=lambda: None, close=lambda: None)
    monkeypatch.setattr(DbOperator, "conn_db", staticmethod(lambda: (cursor, conn)))
    assert DbOperator.insert_video_info({"id": raw_id}) is True
    assert inserted == [expected]

    consumer = DummyConsumer()
    try:
        result = consumer.process_raw_message(json.dumps({"id": raw_id}))
        assert result.outcome == TaskOutcome.SUCCESS
        assert consumer.do_work_calls[0][0] == expected
    finally:
        consumer._executor.shutdown(wait=True)


@pytest.mark.parametrize(
    "bad_id", ["A" * 21, "", "  ", None, "../escape", "a/b", "bad id", True, 123]
)
def test_invalid_ids_rejected_before_storage_mq_or_business_dependencies(
    bad_id, monkeypatch, tmp_path
):
    calls = []

    def forbidden(*args, **kwargs):
        calls.append("external dependency")
        raise AssertionError("Invalid IDs must not reach external dependencies")

    monkeypatch.setattr(DbOperator, "conn_db", staticmethod(forbidden))
    monkeypatch.setattr(MqManager, "connect_rabbitmq", staticmethod(forbidden))
    with pytest.raises(ValidationError):
        validate_video_id(bad_id)
    with pytest.raises(ValidationError):
        build_safe_media_path(str(tmp_path), "ExampleChannel", bad_id)
    with pytest.raises(ValidationError):
        DbOperator.insert_video_info({"id": bad_id})
    fetcher = infofetcher.VideoInfoFetcher(ChannelInfo("@synthetic", "ExampleChannel"))
    with pytest.raises(ValidationError):
        fetcher.parse_video_details({"id": bad_id})
    # Validate the entire batch before writing even its first, valid record.
    with pytest.raises(ValidationError):
        fetcher.save_video_info_lst_to_db([{"id": "valid_001"}, {"id": bad_id}])
    with pytest.raises(ValidationError):
        fetcher.push_to_rabbitmq([{"id": "valid_001"}, {"id": bad_id}])

    db = SimpleNamespace(query_video_info_by_id=forbidden)
    llm = SimpleNamespace(chat=SimpleNamespace(completions=SimpleNamespace(create=forbidden)))
    workers = [
        VideoTranslator("t", "dead_t", "translate_retries", "d", db_operator=db, llm_client=llm),
        VideoDownloader(
            "d", "dead_d", "download_retries", "u", db_operator=db, command_runner=forbidden
        ),
        VideoUploader("u", "dead_u", "upload_retries", db_operator=db, command_runner=forbidden),
    ]
    for worker in workers:
        try:
            action = worker.process_raw_message(json.dumps({"id": bad_id}))
            assert action.outcome == TaskOutcome.NON_RETRYABLE_FAILURE
            assert action.publish_queue == worker.dead_queue
            assert action.error_type == "MalformedMessageError"
        finally:
            worker._executor.shutdown(wait=True)
    assert calls == []


def test_synthetic_fixture_ids_fit_existing_schema():
    sql = (REPO_ROOT / "etc/create_table.sql").read_text()
    schema_length = int(re.search(r"\bid\s+VARCHAR\((\d+)\)", sql, re.IGNORECASE).group(1))
    assert schema_length == MAX_VIDEO_ID_LENGTH == 20
    rows = json.loads((REPO_ROOT / "fixtures/sample_videos.json").read_text())
    assert len({row["id"] for row in rows}) == len(rows)
    for row in rows:
        assert validate_video_id(row["id"]) == row["id"]
        assert len(row["id"]) <= schema_length
        assert row["url"].endswith(row["id"])


def test_infofetcher_requires_input_before_constructing_worker(monkeypatch, capsys):
    def forbidden(*args, **kwargs):
        pytest.fail("No worker, DB, MQ or CLI is permitted without explicit channel arguments")

    monkeypatch.setattr(infofetcher, "VideoInfoFetcher", forbidden)
    for args in [
        [],
        ["--channel-id", "@synthetic"],
        ["--channel-id", " ", "--channel-name", "Example"],
    ]:
        with pytest.raises(SystemExit) as exc:
            infofetcher.main(args)
        assert exc.value.code == 2
        assert "usage:" in capsys.readouterr().err


def test_direct_and_shell_entrypoints_without_input_exit_safely(tmp_path):
    direct = subprocess.run(
        [sys.executable, "-B", str(REPO_ROOT / "src/infofetcher.py")],
        env=isolated_env(tmp_path),
        capture_output=True,
        text=True,
        timeout=15,
    )
    assert direct.returncode == 2
    assert "--channel-id" in direct.stderr and "usage:" in direct.stderr
    shell = subprocess.run(
        ["/bin/bash", str(REPO_ROOT / "entrypoint.sh")],
        env=isolated_env(tmp_path, PROCESS_TYPE="infofetcher"),
        capture_output=True,
        text=True,
        timeout=15,
    )
    assert shell.returncode == 2
    assert "Usage:" in shell.stderr and "CHANNEL_ID" in shell.stderr


@pytest.mark.parametrize("invalid_source_id", [None, "X" * 21, "../escape"])
def test_ingestion_rejects_invalid_source_batch_before_video_writes(
    invalid_source_id, monkeypatch, tmp_path
):
    video_writes, mq_calls = [], []
    monkeypatch.setattr(BaseConfig, "LOCAL_BASE_DIR", str(tmp_path))
    monkeypatch.setattr(DbOperator, "insert_channel_info", staticmethod(lambda info: None))
    monkeypatch.setattr(DbOperator, "insert_video_info", staticmethod(video_writes.append))
    monkeypatch.setattr(
        MqManager, "connect_rabbitmq", staticmethod(lambda: mq_calls.append("connect"))
    )
    payloads = [{"_type": "url", "id": "valid_first"}, {"_type": "url", "id": invalid_source_id}]
    monkeypatch.setattr(
        infofetcher.SystemInvoker,
        "system_invoke_result",
        staticmethod(
            lambda cmd: subprocess.CompletedProcess(
                cmd, 0, stdout="\n".join(map(json.dumps, payloads))
            )
        ),
    )
    fetcher = infofetcher.VideoInfoFetcher(ChannelInfo("@synthetic", "ExampleChannel"))
    fetcher.run()
    assert isinstance(fetcher.last_error, ValidationError)
    assert video_writes == [] and mq_calls == []


def test_explicit_synthetic_channel_runs_real_ingestion_control_flow_with_fakes(
    monkeypatch, tmp_path
):
    events, videos = [], []
    channel = FakeChannel()
    conn = FakeConnection(channel)
    monkeypatch.setattr(BaseConfig, "LOCAL_BASE_DIR", str(tmp_path))
    monkeypatch.setattr(
        DbOperator,
        "insert_channel_info",
        staticmethod(lambda info: events.append(("channel", info.channel_id))),
    )
    monkeypatch.setattr(DbOperator, "insert_video_info", staticmethod(videos.append))
    monkeypatch.setattr(MqManager, "connect_rabbitmq", staticmethod(lambda: conn))

    def fake_collect(command):
        events.append(("cli-substitute", command[-1]))
        return subprocess.CompletedProcess(
            command,
            0,
            stdout=json.dumps(
                {
                    "_type": "url",
                    "id": "  synthetic_001  ",
                    "title": "Example title",
                    "description": "Example description",
                }
            ),
        )

    monkeypatch.setattr(
        infofetcher.SystemInvoker, "system_invoke_result", staticmethod(fake_collect)
    )
    assert infofetcher.main(["--channel-id", "@synthetic", "--channel-name", "ExampleChannel"]) == 0
    assert events[0] == ("channel", "@synthetic")
    assert events[1][0] == "cli-substitute" and events[1][1].endswith("/@synthetic/videos")
    assert len(videos) == 1 and videos[0]["id"] == "synthetic_001"
    assert videos[0]["channel"] == "ExampleChannel"
    assert channel.confirmed is True and conn.closed is True
    assert len(channel.published) == 1
    message = channel.published[0]["body"]
    assert message["id"] == "synthetic_001"
    assert (
        message["translate_retries"]
        == message["download_retries"]
        == message["upload_retries"]
        == 0
    )


def test_policy_cannot_bypass_generic_output_or_path_acceptance(tmp_path):
    calls = []

    class BadPolicy(ExampleMediaPolicy):
        def publication_metadata(self, **kwargs):
            calls.append("policy")
            return PublicationMetadata(title=42, description="example")

    kwargs = dict(
        base_dir=str(tmp_path),
        channel="Example",
        video_id="safe_001",
        original_title="Example",
        original_description="Source",
        url="",
        policy=BadPolicy(),
    )
    for raw in [
        '{"title": 1, "description": "text"}',
        '{"title": "", "description": "text"}',
        '{"title": "text", "description": ""}',
    ]:
        with pytest.raises(ValidationError):
            validate_translation_output(raw, **kwargs)
    with pytest.raises(ValidationError):
        validate_translation_output(
            '{"title":"译文","description":"描述"}', **dict(kwargs, channel="../escape")
        )
    assert calls == []
    with pytest.raises(ValidationError, match="publication title"):
        validate_translation_output('{"title":"译文","description":"描述"}', **kwargs)
    assert calls == ["policy"]


def test_upload_policy_preparation_failure_does_not_claim_side_effect(tmp_path):
    media_path = tmp_path / "example_001"
    media_path.with_suffix(".mp4").write_bytes(b"synthetic-video")
    media_path.with_suffix(".png").write_bytes(b"synthetic-cover")
    credentials = tmp_path / "synthetic_auth.json"
    credentials.write_text("{}")
    db = FakeDbOperator(
        {
            "example_001": {
                "id": "example_001",
                "status": "downloaded",
                "title_bili": "Example",
                "description_bili": "Example description",
                "local_path": str(media_path),
            }
        }
    )

    class FailingPolicy(ExampleMediaPolicy):
        def upload_options(self):
            raise PreconditionError("Synthetic content-policy configuration error")

    worker = VideoUploader(
        "u",
        "dead_u",
        "upload_retries",
        db_operator=db,
        command_runner=lambda *a, **kw: pytest.fail("CLI must not run"),
        policy=FailingPolicy(),
        base_dir=str(tmp_path),
        cookies_path=str(credentials),
    )
    try:
        action = worker.process_raw_message(json.dumps({"id": "example_001"}))
        assert action.outcome == TaskOutcome.NON_RETRYABLE_FAILURE
        assert db.rows["example_001"]["status"] == "downloaded"
        assert media_path.with_suffix(".mp4").exists()
        assert media_path.with_suffix(".png").exists()
    finally:
        worker._executor.shutdown(wait=True)


def test_default_policy_and_full_demo_run_when_private_access_is_denied(tmp_path):
    child_code = r"""
import os, runpy, sys
from pathlib import Path
root, work = map(Path, sys.argv[1:])
def guard(event, args):
    if event in ("socket.connect", "socket.getaddrinfo", "subprocess.Popen"):
        raise AssertionError("Offline demonstration attempted an external operation")
    if event == "open" and isinstance(args[0], (str, bytes, os.PathLike)):
        if ".private" in Path(os.fsdecode(args[0])).parts:
            raise AssertionError("Private files are unavailable in this test")
    if event == "import" and any(part in ("private", "_private", ".private") for part in args[0].split(".")):
        raise AssertionError("Private modules are unavailable in this test")
sys.addaudithook(guard)
sys.path.insert(0, str(root / "src"))
from policies.example import DEFAULT_POLICY
messages = DEFAULT_POLICY.translation_messages({"title":"Example", "description":"Source"})
assert len(messages) == 2 and messages[1]["content"].startswith("{")
assert DEFAULT_POLICY.upload_options() == ["--tag", "media-pipeline-demo"]
from utils.validators import validate_translation_output
result = validate_translation_output('{"title":"示例","description":"简介"}', base_dir=str(work), channel="Example", video_id="example_001", original_title="Source", original_description="Description", url="https://example.invalid/source")
assert result.title_bili == "Example: 示例"
assert "https://example.invalid/source" in result.description_bili
sys.argv = [str(root / "scripts/demo_offline_pipeline.py"), "--work-dir", str(work)]
try:
    runpy.run_path(sys.argv[0], run_name="__main__")
except SystemExit as exc:
    assert exc.code == 0
print("PRIVATE_UNAVAILABLE_DEMO_PASS")
"""
    proc = subprocess.run(
        [sys.executable, "-B", "-c", child_code, str(REPO_ROOT), str(tmp_path / "demo")],
        env=isolated_env(tmp_path),
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert proc.returncode == 0, proc.stdout + proc.stderr
    assert "PRIVATE_UNAVAILABLE_DEMO_PASS" in proc.stdout
    assert "[PASS] All 7 offline demonstration assertions succeeded." in proc.stdout
