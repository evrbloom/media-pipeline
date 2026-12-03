import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys

from adapter.system_invoker import CommandResult
from modules.pipeline_types import TaskOutcome
from translator import VideoTranslator
from uploader import VideoUploader
from utils.logger import StageEventLogger

REPO_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO_ROOT / "scripts"))
import trace_video  # noqa: E402
from test_batch2_ai_upload_redis import FakeDbOperator, FakeLLMClient  # noqa: E402


def test_stage_event_logger_and_trace_cli(tmp_path, capsys):
    log_path = tmp_path / "logs" / "pipeline_events.jsonl"
    event_logger = StageEventLogger(log_file=str(log_path))

    rows = {
        "tr_ok": {
            "id": "tr_ok",
            "url": "https://youtu.be/tr_ok",
            "title": "Test Video",
            "description": "Test Desc",
            "channel": "DemoCh",
            "status": "fetched",
        },
        "tr_up": {
            "id": "tr_up",
            "title_bili": "[DemoCh]标题",
            "description_bili": "描述",
            "local_path": str((tmp_path / "DemoCh" / "tr_up").resolve()),
            "status": "downloaded",
        },
    }
    media_dir = tmp_path / "DemoCh"
    media_dir.mkdir(parents=True, exist_ok=True)
    (media_dir / "tr_up.mp4").write_bytes(b"mp4")
    (media_dir / "tr_up.png").write_bytes(b"png")
    cookies = tmp_path / "cookies.json"
    cookies.write_text("{}", encoding="utf-8")

    db = FakeDbOperator(rows)
    translator = VideoTranslator(
        "video_to_translate",
        "dead_translate_queue",
        "translate_retries",
        "video_to_download",
        retry_queue="video_to_translate.retry",
        db_operator=db,
        llm_client=FakeLLMClient([json.dumps({"title": "中文标题", "description": "中文描述"})]),
        base_dir=str(tmp_path),
        throttle_seconds=0,
        event_logger=event_logger,
    )
    a1 = translator.process_raw_message(json.dumps({"id": "tr_ok", "translate_retries": 0}))
    assert a1.outcome == TaskOutcome.SUCCESS

    uploader = VideoUploader(
        "video_to_upload",
        "dead_upload_queue",
        "upload_retries",
        manual_review_queue="manual_review_upload_queue",
        db_operator=db,
        command_runner=lambda cmd, timeout=None: CommandResult(
            command=cmd, returncode=0, stdout='{"code": 0, "data": {"bvid": "BV1trace0001"}}'
        ),
        base_dir=str(tmp_path),
        cookies_path=str(cookies),
        throttle_seconds=0,
        event_logger=event_logger,
    )
    a2 = uploader.process_raw_message(json.dumps({"id": "tr_up", "upload_retries": 0}))
    assert a2.outcome == TaskOutcome.SUCCESS

    # Append one malformed line to verify tracer tolerates bad JSONL lines
    with open(log_path, "a", encoding="utf-8") as fh:
        fh.write("{corrupted-json-line\n")

    events, skipped = trace_video.load_events(str(log_path))
    assert skipped == 1
    assert len(events) == 2
    assert events[0]["video_id"] == "tr_ok"
    assert events[0]["stage"] == "VideoTranslator"
    assert events[0]["duration_ms"] is not None
    assert events[1]["video_id"] == "tr_up"
    assert events[1]["platform_video_id"] == "BV1trace0001"

    assert trace_video.main(["--log", str(log_path), "--video-id", "tr_up"]) == 0
    out_single = capsys.readouterr().out
    assert "BV1trace0001" in out_single
    assert "skipped 1 malformed" in out_single

    assert trace_video.main(["--log", str(log_path), "--json"]) == 0
    out_json = json.loads(capsys.readouterr().out)
    assert out_json["skipped_lines"] == 1
    assert len(out_json["events"]) == 2


def test_offline_demo_script_runs_and_passes(tmp_path):
    proc = subprocess.run(
        [
            sys.executable,
            str(REPO_ROOT / "scripts" / "demo_offline_pipeline.py"),
            "--work-dir",
            str(tmp_path),
        ],
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        check=False,
    )
    assert proc.returncode == 0, f"stderr={proc.stderr}\nstdout={proc.stdout}"
    assert "[OFFLINE DEMO - IN-MEMORY FAKES FOR DB/MQ/REDIS/LLM/CLI]" in proc.stdout
    assert "[PASS] All 7 offline demonstration assertions succeeded." in proc.stdout
    assert "demo_ok_001" in proc.stdout
    assert "demo_up_unknown_005" in proc.stdout
    assert (tmp_path / "logs" / "pipeline_events.jsonl").exists()


def test_offline_demo_rejects_nonempty_work_dir_without_changing_contents(tmp_path):
    media_dir = tmp_path / "DemoFitness"
    media_dir.mkdir()
    originals = {
        tmp_path / "biliup_cookies.json": b'{"synthetic": "preserve"}',
        media_dir / "demo_ok_001.mp4": b"existing synthetic video",
        media_dir / "demo_ok_001.png": b"existing synthetic cover",
    }
    for path, data in originals.items():
        path.write_bytes(data)
    hashes = {path: hashlib.sha256(data).hexdigest() for path, data in originals.items()}
    members = set(tmp_path.rglob("*"))

    proc = subprocess.run(
        [
            sys.executable,
            "-B",
            str(REPO_ROOT / "scripts" / "demo_offline_pipeline.py"),
            "--work-dir",
            str(tmp_path),
        ],
        env={**os.environ, "MEDIA_BASE_DIR": str(tmp_path)},
        capture_output=True,
        text=True,
        check=False,
    )

    assert set(tmp_path.rglob("*")) == members
    assert {path: hashlib.sha256(path.read_bytes()).hexdigest() for path in originals} == hashes
    assert proc.returncode == 2
    assert "--work-dir" in proc.stderr and "new or empty directory" in proc.stderr


def test_delivery_artifacts_and_configs_present():
    fixtures = json.loads(
        (REPO_ROOT / "fixtures" / "sample_videos.json").read_text(encoding="utf-8")
    )
    assert len(fixtures) >= 6
    assert {item["id"] for item in fixtures} >= {
        "demo_ok_001",
        "demo_llm_bad_002",
        "demo_dl_retry_003",
        "demo_db_fail_004",
        "demo_up_unknown_005",
        "demo_up_crash_006",
    }

    create_sql = (REPO_ROOT / "etc" / "create_table.sql").read_text(encoding="utf-8")
    assert "DROP TABLE" not in create_sql.upper()
    assert "platform_video_id" in create_sql
    assert "last_error" in create_sql

    migration_sql = (REPO_ROOT / "etc" / "migrations" / "001_add_pipeline_tracking.sql").read_text(
        encoding="utf-8"
    )
    assert "ADD COLUMN IF NOT EXISTS platform_video_id" in migration_sql

    reqs = (REPO_ROOT / "requirements.txt").read_text(encoding="utf-8")
    assert "redis==" in reqs
    assert "yt-dlp==" in reqs

    compose = (REPO_ROOT / "docker-compose.yml").read_text(encoding="utf-8")
    assert "postgres:15-alpine" in compose
    assert "rabbitmq:3.13-management-alpine" in compose
    assert "redis:7.2-alpine" in compose
    assert "prometheus" not in compose.lower()
    assert "grafana" not in compose.lower()
