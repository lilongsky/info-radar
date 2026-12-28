"""Deterministic artifact segmentation and honest blind-read cache keys."""

from __future__ import annotations

import hashlib
import json

from inforadar.contracts.artifact import ArtifactBody, ArtifactEnvelope, Segment, StorageTier
from inforadar.contracts.observation import SpeakerRole

_DEFAULT_MAX_SEGMENT_CHARS = 800
_VALID_SPEAKER_ROLES = {role.value for role in SpeakerRole}


def compute_segment_digest(text: str, speaker_roles: tuple[str, ...]) -> str:
    """Compute a deterministic SHA-256 digest over segment text and speaker roles."""
    payload = json.dumps(
        {"text": text, "speaker_roles": list(speaker_roles)},
        ensure_ascii=False,
        separators=(",", ":"),
    )
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def compute_read_cache_key(
    segment_digest: str,
    reader_model: str,
    prompt_ver: str,
    glossary_ver: str,
) -> str:
    """Compute an honest cache key capturing every blind-read dependency.

    Never includes user preferences, intent IDs, or watch parameters.
    """
    payload = json.dumps(
        [segment_digest, reader_model, prompt_ver, glossary_ver],
        ensure_ascii=False,
        separators=(",", ":"),
    )
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def needs_blind_read(has_any_observation: bool, force_reread: bool = False) -> bool:
    """Return True only if no Observation exists yet (or explicit manual reread)."""
    return (not has_any_observation) or force_reread


def _default_body_role(artifact: ArtifactEnvelope, body: ArtifactBody) -> str:
    if body.channel_kind == "group" or any(
        tag in artifact.source.lower() for tag in ("qq", "wechat", "tg", "telegram")
    ):
        return SpeakerRole.GROUP_MEMBER.value
    if body.channel_kind == "official":
        return SpeakerRole.OFFICIAL.value
    return SpeakerRole.AUTHOR.value


def _normalize_role(role: str) -> str:
    return role if role in _VALID_SPEAKER_ROLES else SpeakerRole.HOT_COMMENT.value


def _split_chunks_with_offsets(
    text: str,
    base_offset: int,
    max_chars: int,
) -> list[tuple[int, int, str]]:
    """Split text into slices <= max_chars while preserving exact codepoint offsets."""
    if not text:
        return []
    if len(text) <= max_chars:
        return [(base_offset, base_offset + len(text), text)]

    chunks: list[tuple[int, int, str]] = []
    pos = 0
    n = len(text)
    while pos < n:
        end = min(pos + max_chars, n)
        if end < n:
            split_at = -1
            for sep in ("\n", "。", "！", "？", ". "):
                idx = text.rfind(sep, pos, end)
                if idx > pos:
                    split_at = max(split_at, idx + len(sep))
            if split_at > pos:
                end = split_at
        piece = text[pos:end]
        if piece:
            chunks.append((base_offset + pos, base_offset + end, piece))
        pos = end
    return chunks


def _collect_sections(artifact: ArtifactEnvelope, body: ArtifactBody) -> list[tuple[str, str]]:
    """Collect ordered (speaker_role, text) sections from an ArtifactBody."""
    sections: list[tuple[str, str]] = []
    main_role = _default_body_role(artifact, body)

    main_parts = [part for part in (body.title, body.text, body.quote_text) if part]
    if main_parts:
        sections.append((main_role, "\n".join(main_parts)))

    subs = [sub for sub in body.subtitles if sub]
    if subs:
        sections.append((SpeakerRole.SUBTITLE_QUOTE.value, "\n".join(subs)))

    grouped_comments: list[str] = []
    current_role: str | None = None
    for comment in body.hot_comments:
        if not comment.text:
            continue
        role = _normalize_role(comment.speaker_role)
        prefix = f"{comment.author}: " if comment.author else ""
        line = f"{prefix}{comment.text}"
        if current_role is not None and role != current_role:
            sections.append((current_role, "\n".join(grouped_comments)))
            grouped_comments = []
        current_role = role
        grouped_comments.append(line)
    if current_role is not None and grouped_comments:
        sections.append((current_role, "\n".join(grouped_comments)))

    if body.danmaku:
        danmaku_text = "\n".join(line for line in body.danmaku if line)
        if danmaku_text:
            sections.append((SpeakerRole.DANMAKU.value, danmaku_text))

    ocr_parts = [t for t in body.ocr_texts if t]
    for media in body.media:
        if media.ocr_text:
            ocr_parts.append(media.ocr_text)
    if ocr_parts:
        sections.append((main_role, "\n".join(ocr_parts)))

    return sections


def build_canonical_artifact_text(artifact: ArtifactEnvelope) -> str:
    """Build the deterministic canonical text whose codepoint offsets match Segments."""
    if artifact.storage != StorageTier.HOT or artifact.body is None:
        return ""
    sections = _collect_sections(artifact, artifact.body)
    return "\n".join(text for _, text in sections)


def segment_artifact(
    artifact: ArtifactEnvelope,
    max_segment_chars: int = _DEFAULT_MAX_SEGMENT_CHARS,
) -> tuple[Segment, ...]:
    """Deterministically slice an ArtifactEnvelope into Segments with exact Unicode offsets.

    Covers main body, group bursts, subtitles, hot comments, danmaku, and OCR text.
    """
    if artifact.storage != StorageTier.HOT or artifact.body is None:
        return ()
    if max_segment_chars <= 0:
        raise ValueError("max_segment_chars must be > 0")

    sections = _collect_sections(artifact, artifact.body)
    if not sections:
        return ()

    segments: list[Segment] = []
    cursor = 0
    for idx, (role, sec_text) in enumerate(sections):
        if idx > 0:
            cursor += 1  # matches '\n' separator in build_canonical_artifact_text
        for span_start, span_end, chunk_text in _split_chunks_with_offsets(
            sec_text,
            cursor,
            max_segment_chars,
        ):
            roles = (role,)
            digest = compute_segment_digest(chunk_text, roles)
            seg_id = hashlib.sha256(
                f"{artifact.uid}:{span_start}:{span_end}:{digest}".encode("utf-8")
            ).hexdigest()[:24]
            segments.append(
                Segment(
                    segment_id=f"seg-{seg_id}",
                    artifact_a=artifact.a,
                    artifact_uid=artifact.uid,
                    source=artifact.source,
                    channel=artifact.channel,
                    scope=artifact.scope,
                    posted_ms=artifact.posted_ms,
                    text=chunk_text,
                    speaker_roles=roles,
                    span_start=span_start,
                    span_end=span_end,
                    digest=digest,
                )
            )
        cursor += len(sec_text)

    return tuple(segments)
