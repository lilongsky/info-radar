"""Length-preserving outbound LLM PII and secret redaction (preserves Unicode spans)."""

from __future__ import annotations

import re
from collections.abc import Mapping
from typing import Any

_SKIP_KEYS = frozenset({
    "segment_id",
    "obs_id",
    "tid",
    "from_tid",
    "into_tid",
    "card_id",
    "sid",
    "span",
    "cache_key",
    "digest",
    "model",
    "prompt_ver",
    "glossary_ver",
    "a",
    "intent_i",
    "uid",
    "artifact_uid",
    "quarantine_key",
    "spend_id",
})

_PHONE_RE = re.compile(r"(?<!\d)(?:\+?86[ -]?)?1[3-9]\d(?:[ -]?\d){8}(?!\d)")
_QQ_RE = re.compile(
    r"(?i)(?P<prefix>(?:(?<![a-z0-9_])qq|扣扣|企鹅|群号?|加群|联系(?:群|方式)?)[\s:：#\-]{0,6})(?P<num>[1-9]\d{5,11})(?!\d)"
)
_EMAIL_RE = re.compile(r"(?<![\w.+-])[\w.+-]+@[\w.-]+\.[A-Za-z]{2,}")
_SECRET_RE = re.compile(r"(?:sk-[A-Za-z0-9_-]{8,}|Bearer\s+\S+|gho_[A-Za-z0-9_]{8,})")


def _pad_tag(tag: str, target_len: int) -> str:
    if target_len <= 0:
        return ""
    if target_len < len(tag):
        return "*" * target_len
    return tag + ("*" * (target_len - len(tag)))


def redact_text_pii(text: str) -> str:
    """Mask PII/secrets while keeping exact Unicode character length so span offsets never shift."""
    if not text:
        return text
    out = _SECRET_RE.sub(lambda m: _pad_tag("[REDACTED]", len(m.group(0))), text)
    out = _EMAIL_RE.sub(lambda m: _pad_tag("[邮箱]", len(m.group(0))), out)
    out = _QQ_RE.sub(lambda m: m.group("prefix") + _pad_tag("[QQ号]", len(m.group("num"))), out)
    out = _PHONE_RE.sub(lambda m: _pad_tag("[手机号]", len(m.group(0))), out)
    return out


def redact_payload_pii(value: Any, *, _key: str = "") -> Any:
    """Recursively redact outbound JSON payload strings while preserving ID/structural keys."""
    if _key in _SKIP_KEYS:
        return value
    if isinstance(value, str):
        return redact_text_pii(value)
    if isinstance(value, Mapping):
        return {k: redact_payload_pii(v, _key=str(k)) for k, v in value.items()}
    if isinstance(value, list):
        return [redact_payload_pii(item) for item in value]
    if isinstance(value, tuple):
        return [redact_payload_pii(item) for item in value]
    return value
