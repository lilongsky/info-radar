"""Unit tests for tokenizer and deterministic artifact segmentation / cache keys."""

from __future__ import annotations

from inforadar.contracts.artifact import (
    ArtifactBody,
    ArtifactEnvelope,
    ArtifactScope,
    CommentItem,
    MediaAttachment,
    StorageTier,
)
from inforadar.domain.admission import (
    build_canonical_artifact_text,
    compute_read_cache_key,
    needs_blind_read,
    segment_artifact,
)
from inforadar.domain.tokenizer import tokenize_for_fts, tokenize_query, tokenize_text


def test_tokenizer_cjk_bigrams_and_subwords() -> None:
    assert tokenize_text("M4Pro") == ("m4pro", "m4", "pro")
    assert tokenize_text("降价额度") == ("降价", "价额", "额度")
    assert tokenize_for_fts("M4Pro 降价额度") == "m4pro m4 pro 降价 价额 额度"
    assert tokenize_query("M4Pro 降价额度") == tokenize_for_fts("M4Pro 降价额度")


def test_tokenizer_preserves_short_and_multiplier_tokens() -> None:
    assert "m4" in tokenize_text("M4 丐版")
    assert "o3" in tokenize_text("o3 推理价格")
    assert "69x" in tokenize_text("69x 加速")
    assert "351万x" in tokenize_text("号称 351万x 吞吐")


def test_segment_artifact_preserves_exact_unicode_spans_and_roles() -> None:
    body = ArtifactBody(
        title="M4Pro 实测",
        text="主贴正文测试😀数据",
        subtitles=("字幕引用：69x 解码",),
        hot_comments=(
            CommentItem(
                comment_id="c1",
                author="路人甲",
                speaker_role="hot_comment",
                text="热评实测满载 74°C",
            ),
        ),
        danmaku=("弹幕：真香", "弹幕：降价"),
        media=(MediaAttachment(sha256="abc123", ocr_text="图内 OCR 文本"),),
    )
    env = ArtifactEnvelope(
        a=10,
        uid="uid-10",
        source="bilibili",
        channel="tech",
        native_id="bv1",
        rev=1,
        posted_ms=1000,
        received_ms=2000,
        known_ms=3000,
        scope=ArtifactScope.PUBLIC,
        storage=StorageTier.HOT,
        body=body,
    )
    canonical = build_canonical_artifact_text(env)
    segments = segment_artifact(env)
    assert len(segments) == 5
    for seg in segments:
        assert canonical[seg.span_start : seg.span_end] == seg.text
    assert segments[0].speaker_roles == ("author",)
    assert segments[1].speaker_roles == ("subtitle_quote",)
    assert segments[2].speaker_roles == ("hot_comment",)
    assert segments[3].speaker_roles == ("danmaku",)


def test_segment_artifact_group_burst_splitting_and_cold_stub() -> None:
    long_burst = ("群聊一线反馈：第1轮测试正常。\n" * 60).strip()
    env = ArtifactEnvelope(
        a=11,
        uid="uid-11",
        source="qq_group",
        channel="g1",
        native_id="msg-1",
        rev=1,
        posted_ms=1000,
        received_ms=2000,
        known_ms=3000,
        scope=ArtifactScope.PRIVATE,
        storage=StorageTier.HOT,
        body=ArtifactBody(text=long_burst, channel_kind="group"),
    )
    canonical = build_canonical_artifact_text(env)
    segs = segment_artifact(env, max_segment_chars=120)
    assert len(segs) > 1
    assert all(len(s.text) <= 120 for s in segs)
    assert all(s.speaker_roles == ("group_member",) for s in segs)
    for seg in segs:
        assert canonical[seg.span_start : seg.span_end] == seg.text

    stub = ArtifactEnvelope(
        a=12,
        uid="uid-12",
        source="qq_group",
        channel="g1",
        native_id="msg-2",
        rev=1,
        received_ms=2000,
        known_ms=3000,
        scope=ArtifactScope.PRIVATE,
        storage=StorageTier.STUB,
    )
    assert segment_artifact(stub) == ()


def test_honest_read_cache_key_changes_with_every_dependency() -> None:
    k1 = compute_read_cache_key("dig1", "model-a", "p1", "g1")
    k2 = compute_read_cache_key("dig1", "model-a", "p1", "g1")
    assert k1 == k2
    assert k1 != compute_read_cache_key("dig2", "model-a", "p1", "g1")
    assert k1 != compute_read_cache_key("dig1", "model-b", "p1", "g1")
    assert k1 != compute_read_cache_key("dig1", "model-a", "p2", "g1")
    assert k1 != compute_read_cache_key("dig1", "model-a", "p1", "g2")
    assert needs_blind_read(has_any_observation=True) is False
    assert needs_blind_read(has_any_observation=False) is True
