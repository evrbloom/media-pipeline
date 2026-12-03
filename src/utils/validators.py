from dataclasses import dataclass
import json
from pathlib import Path
import re
from typing import Any, Optional

from modules.pipeline_types import PreconditionError, ValidationError
from policies.contracts import MediaPolicy, PublicationMetadata
from policies.example import DEFAULT_POLICY
from utils.video_id import validate_video_id

_BVID_RE = re.compile(r"^BV[0-9A-Za-z]{10}$")
_CODE_FENCE_RE = re.compile(r"^```(?:json)?\s*([\s\S]*?)\s*```$", re.IGNORECASE)
_BVID_KV_RE = re.compile(
    r"""(?:["']?bvid["']?\s*[:=]\s*["']?)(BV[0-9A-Za-z]{10})(?:["']|\b)""", re.IGNORECASE
)
_AID_KV_RE = re.compile(
    r"""(?:["']?aid["']?\s*[:=]\s*["']?)([1-9][0-9]{0,18})(?:["']|\b)""", re.IGNORECASE
)
_TITLE_CTRL_RE = re.compile(r"[\x00-\x1f\x7f]+")
_DESC_CTRL_RE = re.compile(r"[\x00-\x09\x0b-\x1f\x7f]+")
_UNSAFE_FILENAME_CHARS_RE = re.compile(r'[\\/:*?"<>|\']')


@dataclass(frozen=True)
class ValidatedTranslation:
    title_zh: str
    description_zh: str
    title_bili: str
    description_bili: str
    local_path: str


def sanitize_video_id(video_id: str) -> str:
    return validate_video_id(video_id)


def validate_command_arguments(value, *, label: str) -> list[str]:
    """Copy a concrete argv sequence without exposing rejected argument values."""
    if not isinstance(value, (list, tuple)):
        raise PreconditionError(f"{label} must be a list or tuple of strings")
    if any(not isinstance(arg, str) or "\x00" in arg for arg in value):
        raise PreconditionError(f"{label} must contain only strings without NUL characters")
    return list(value)


def sanitize_channel_segment(channel: str) -> str:
    if not isinstance(channel, str):
        raise ValidationError("channel must be a string")
    if "\x00" in channel or "/" in channel or "\\" in channel or ".." in channel:
        raise ValidationError(f"Unsafe path sequence in channel: {channel!r}")
    cleaned = _TITLE_CTRL_RE.sub(" ", channel)
    cleaned = _UNSAFE_FILENAME_CHARS_RE.sub("", cleaned)
    cleaned = re.sub(r"\s+", " ", cleaned).strip()[:64].strip()
    if not cleaned or cleaned in (".", ".."):
        raise ValidationError(f"Invalid empty channel segment from {channel!r}")
    return cleaned


def build_safe_media_path(base_dir: str, channel: str, video_id: str) -> str:
    if not isinstance(base_dir, str) or not base_dir.strip() or "\x00" in base_dir:
        raise ValidationError("base_dir must be a non-empty valid path")
    safe_channel = sanitize_channel_segment(channel)
    safe_video_id = sanitize_video_id(video_id)
    base_resolved = Path(base_dir).resolve()
    target_resolved = (base_resolved / safe_channel / safe_video_id).resolve()
    if not target_resolved.is_relative_to(base_resolved) or target_resolved == base_resolved:
        raise ValidationError(f"Resolved media path escapes base_dir: {target_resolved}")
    return str(target_resolved)


def validate_media_path_within_base(local_path: str, base_dir: str) -> Path:
    if not isinstance(local_path, str) or not local_path.strip() or "\x00" in local_path:
        raise ValidationError("local_path must be a non-empty string without NUL bytes")
    if not isinstance(base_dir, str) or not base_dir.strip() or "\x00" in base_dir:
        raise ValidationError("base_dir must be a non-empty string without NUL bytes")
    base_resolved = Path(base_dir).resolve()
    candidate = Path(local_path)
    target_resolved = (
        candidate.resolve() if candidate.is_absolute() else (base_resolved / candidate).resolve()
    )
    if not target_resolved.is_relative_to(base_resolved) or target_resolved == base_resolved:
        raise ValidationError(f"Media path '{local_path}' escapes base directory '{base_resolved}'")
    return target_resolved


def strip_markdown_json_fence(raw_text: str) -> str:
    stripped = raw_text.strip()
    match = _CODE_FENCE_RE.fullmatch(stripped)
    if match:
        return match.group(1).strip()
    return stripped


def validate_translation_output(
    raw_text: Any,
    *,
    base_dir: str,
    channel: str,
    video_id: str,
    original_title: str,
    original_description: Optional[str],
    url: str,
    policy: MediaPolicy | None = None,
) -> ValidatedTranslation:
    if not isinstance(raw_text, str) or not raw_text.strip():
        raise ValidationError("LLM output must be a non-empty string")

    cleaned_payload = strip_markdown_json_fence(raw_text)
    try:
        parsed = json.loads(cleaned_payload)
    except Exception as exc:
        raise ValidationError(f"LLM output is not valid JSON: {exc}") from exc

    if not isinstance(parsed, dict):
        raise ValidationError(f"LLM output JSON must be an object, got {type(parsed).__name__}")

    if "title" not in parsed or "description" not in parsed:
        raise ValidationError("LLM output JSON missing required 'title' or 'description' key")

    raw_title = parsed["title"]
    raw_description = parsed["description"]
    if not isinstance(raw_title, str):
        raise ValidationError(f"LLM output 'title' must be string, got {type(raw_title).__name__}")
    if not isinstance(raw_description, str):
        raise ValidationError(
            f"LLM output 'description' must be string, got {type(raw_description).__name__}"
        )

    title_zh = re.sub(r"\s+", " ", _TITLE_CTRL_RE.sub(" ", raw_title)).strip()
    if not title_zh:
        raise ValidationError("LLM output 'title' cannot be empty")

    description_zh = _DESC_CTRL_RE.sub("", raw_description).strip()
    if (
        isinstance(original_description, str)
        and original_description.strip()
        and not description_zh
    ):
        raise ValidationError(
            "LLM output 'description' cannot be empty when source description is non-empty"
        )

    local_path = build_safe_media_path(base_dir, channel, video_id)
    content_policy = policy if policy is not None else DEFAULT_POLICY
    metadata = content_policy.publication_metadata(
        title_zh=title_zh,
        description_zh=description_zh,
        channel=channel,
        original_title=original_title,
        original_description=original_description or "",
        url=url or "",
    )
    if not isinstance(metadata, PublicationMetadata):
        raise ValidationError("Policy must return PublicationMetadata")
    if not isinstance(metadata.title, str) or not metadata.title.strip():
        raise ValidationError("Policy publication title must be a non-empty string")
    if not isinstance(metadata.description, str) or not metadata.description.strip():
        raise ValidationError("Policy publication description must be a non-empty string")
    title_bili = re.sub(r"\s+", " ", _TITLE_CTRL_RE.sub(" ", metadata.title)).strip()[:80]
    if not title_bili:
        raise ValidationError("Policy publication title cannot be empty after cleaning")
    description_bili = _DESC_CTRL_RE.sub("", metadata.description).strip()
    if not description_bili:
        raise ValidationError("Policy publication description cannot be empty after cleaning")

    return ValidatedTranslation(
        title_zh=title_zh,
        description_zh=description_zh,
        title_bili=title_bili,
        description_bili=description_bili,
        local_path=local_path,
    )


def _extract_id_from_json_object(obj: Any) -> Optional[str]:
    """Return '__REJECTED__' on nonzero API code, platform ID string on match, or None."""
    if not isinstance(obj, dict):
        return None
    if "code" in obj and obj["code"] not in (0, "0", None):
        return "__REJECTED__"

    candidates = [obj]
    data_nested = obj.get("data")
    if isinstance(data_nested, dict):
        candidates.append(data_nested)

    for candidate in candidates:
        bvid = candidate.get("bvid")
        if isinstance(bvid, str) and _BVID_RE.fullmatch(bvid.strip()):
            return bvid.strip()
        aid = candidate.get("aid")
        if isinstance(aid, int) and not isinstance(aid, bool) and aid > 0:
            return f"av{aid}"
        if isinstance(aid, str) and aid.strip().isdigit() and int(aid.strip()) > 0:
            return f"av{int(aid.strip())}"
    return None


def parse_biliup_platform_id(stdout: str, stderr: str = "") -> Optional[str]:
    """
    严格解析 biliup-rs 输出中的平台视频 ID（bvid / aid）。
    注：基于 biliup-rs 公开返回结构构建样例，待真实环境实机样本核验；
    无法明确确认或包含非零业务 code 时返回 None，由调用方触发保守人工核查。
    """
    combined = "\n".join(part for part in (stdout, stderr) if part).strip()
    if not combined:
        return None

    # 1. 尝试整体 JSON 或逐行 JSON 对象解析
    json_candidates = [combined] + [line.strip() for line in combined.splitlines() if "{" in line]
    for candidate in json_candidates:
        try:
            obj = json.loads(candidate)
        except Exception:
            start = candidate.find("{")
            end = candidate.rfind("}")
            if start == -1 or end <= start:
                continue
            try:
                obj = json.loads(candidate[start : end + 1])
            except Exception:
                continue
        extracted = _extract_id_from_json_object(obj)
        if extracted == "__REJECTED__":
            return None
        if extracted is not None:
            return extracted

    # 2. 仅匹配显式带键名的 bvid/aid 输出，避免误匹配标题中的随机字符串
    for line in combined.splitlines():
        bvid_match = _BVID_KV_RE.search(line)
        if bvid_match:
            return bvid_match.group(1)
        aid_match = _AID_KV_RE.search(line)
        if aid_match:
            return f"av{int(aid_match.group(1))}"

    return None
