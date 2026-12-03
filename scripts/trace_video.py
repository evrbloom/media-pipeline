#!/usr/bin/env python3
"""
Trace media-pipeline structured stage events (JSONL) by video_id.
"""

import argparse
from collections import defaultdict
import json
import os
import sys
from typing import Any, Dict, List, Optional, Tuple


def default_log_path() -> str:
    env_log = os.getenv("PIPELINE_EVENTS_LOG")
    if env_log:
        return env_log
    base_dir = os.getenv("MEDIA_BASE_DIR", "/app/data")
    return os.path.join(base_dir, "logs", "pipeline_events.jsonl")


def load_events(log_path: str) -> Tuple[List[Dict[str, Any]], int]:
    events: List[Dict[str, Any]] = []
    skipped_lines = 0
    with open(log_path, "r", encoding="utf-8") as fh:
        for line in fh:
            text = line.strip()
            if not text:
                continue
            try:
                parsed = json.loads(text)
                if isinstance(parsed, dict):
                    events.append(parsed)
                else:
                    skipped_lines += 1
            except json.JSONDecodeError:
                skipped_lines += 1
    return events, skipped_lines


def format_video_timeline(video_id: str, events: List[Dict[str, Any]]) -> str:
    matched = [ev for ev in events if ev.get("video_id") == video_id]
    if not matched:
        return f"No events found for video_id={video_id}"

    lines = [
        f"=== Trace for video_id={video_id} ({len(matched)} events) ===",
        f"{'TIMESTAMP':32} | {'STAGE':18} | {'EVENT':26} | {'OUTCOME':23} | {'ATT':3} | {'MS':8} | {'NEXT_QUEUE':26} | ERROR",
        "-" * 165,
    ]
    for ev in matched:
        ts = str(ev.get("timestamp") or "")[:32]
        stage = str(ev.get("stage") or "")[:18]
        event = str(ev.get("event") or "")[:26]
        outcome = str(ev.get("outcome") or "")[:23]
        attempt = "-" if ev.get("attempt") is None else str(ev.get("attempt"))
        dur = "-" if ev.get("duration_ms") is None else f"{ev.get('duration_ms')}"
        next_q = str(ev.get("next_queue") or "-")[:26]
        err = ""
        if ev.get("error_type") or ev.get("error_message"):
            err = f"{ev.get('error_type') or ''}: {ev.get('error_message') or ''}"
        elif ev.get("platform_video_id"):
            err = f"platform_video_id={ev.get('platform_video_id')}"
        lines.append(
            f"{ts:32} | {stage:18} | {event:26} | {outcome:23} | {attempt:>3} | {dur:>8} | {next_q:26} | {err}"
        )
    return "\n".join(lines)


def format_summary_table(events: List[Dict[str, Any]]) -> str:
    grouped: Dict[str, List[Dict[str, Any]]] = defaultdict(list)
    for ev in events:
        vid = ev.get("video_id") or "<malformed>"
        grouped[str(vid)].append(ev)

    if not grouped:
        return "No events recorded."

    lines = [
        f"{'VIDEO_ID':22} | {'EVENTS':6} | {'STAGES':36} | {'LAST_OUTCOME':23} | {'LAST_QUEUE / DETAIL'}",
        "-" * 130,
    ]
    for vid, items in grouped.items():
        stages = []
        for item in items:
            st = str(item.get("stage") or "")
            if st and st not in stages:
                stages.append(st)
        last = items[-1]
        last_outcome = str(last.get("outcome") or "")
        detail = str(last.get("next_queue") or "-")
        if last.get("platform_video_id"):
            detail += f" (platform_id={last.get('platform_video_id')})"
        elif last.get("error_type"):
            detail += f" ({last.get('error_type')})"
        lines.append(
            f"{vid:22} | {len(items):>6} | {','.join(stages)[:36]:36} | {last_outcome:23} | {detail}"
        )
    return "\n".join(lines)


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="Trace media-pipeline events by video_id.")
    parser.add_argument("--log", default=default_log_path(), help="Path to pipeline_events.jsonl")
    parser.add_argument("--video-id", default=None, help="Specific video_id to inspect")
    parser.add_argument("--json", action="store_true", help="Output JSON instead of text tables")
    args = parser.parse_args(argv)

    if not os.path.exists(args.log):
        print(f"Event log not found: {args.log}", file=sys.stderr)
        return 1

    events, skipped = load_events(args.log)
    if args.video_id:
        filtered = [ev for ev in events if ev.get("video_id") == args.video_id]
        if args.json:
            print(
                json.dumps(
                    {"video_id": args.video_id, "skipped_lines": skipped, "events": filtered},
                    ensure_ascii=False,
                    indent=2,
                )
            )
        else:
            print(format_video_timeline(args.video_id, events))
            if skipped:
                print(f"\n(Note: skipped {skipped} malformed log line(s))")
    else:
        if args.json:
            print(
                json.dumps(
                    {"skipped_lines": skipped, "events": events}, ensure_ascii=False, indent=2
                )
            )
        else:
            print(format_summary_table(events))
            if skipped:
                print(f"\n(Note: skipped {skipped} malformed log line(s))")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
