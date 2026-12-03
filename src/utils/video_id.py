"""Video identifiers shared by ingestion, messaging, storage and media paths."""

import re
from typing import Any

from modules.pipeline_types import ValidationError

MAX_VIDEO_ID_LENGTH = 20  # video_info.id VARCHAR(20); no schema expansion for demos.
_VIDEO_ID_RE = re.compile(rf"[A-Za-z0-9_-]{{1,{MAX_VIDEO_ID_LENGTH}}}")


def validate_video_id(value: Any) -> str:
    if not isinstance(value, str):
        raise ValidationError("video_id must be a string")
    cleaned = value.strip()
    if not _VIDEO_ID_RE.fullmatch(cleaned):
        raise ValidationError("video_id must contain 1-20 ASCII letters, digits, '_' or '-'")
    return cleaned
