"""Deterministic CJK bigram and alphanumeric subword tokenizer."""

from __future__ import annotations

import re

# CJK Unified Ideographs + Extension A
_CJK_RE = re.compile(r"[\u3400-\u4dbf\u4e00-\u9fff]+")
# Number + CJK multiplier + optional ASCII unit (e.g. 351万x, 100万, 2.5亿)
_NUM_CJK_UNIT_RE = re.compile(r"\d+(?:\.\d+)?[万亿千百][a-zA-Z]*")
# Contiguous alphanumeric runs or special numeric+CJK unit runs
_TOKEN_SPAN_RE = re.compile(
    r"\d+(?:\.\d+)?[万亿千百][a-zA-Z]*|[a-zA-Z0-9]+|[\u3400-\u4dbf\u4e00-\u9fff]+"
)
_CAMEL_BOUNDARY_RE = re.compile(r"(?<=[a-z0-9])(?=[A-Z])|(?<=[A-Z])(?=[A-Z][a-z])")
_ALPHA_DIGIT_RE = re.compile(r"[a-zA-Z]+|\d+")


def _emit_cjk_bigrams(run: str) -> list[str]:
    if len(run) == 1:
        return [run]
    return [run[i : i + 2] for i in range(len(run) - 1)]


def _emit_alnum_subwords(token: str) -> list[str]:
    lower_whole = token.lower()
    out = [lower_whole]

    # Split CamelCase / digit->Upper boundaries first: M4Pro -> ["M4", "Pro"]
    camel_parts = _CAMEL_BOUNDARY_RE.split(token)
    if len(camel_parts) > 1:
        for part in camel_parts:
            low = part.lower()
            if low and low not in out:
                out.append(low)
            _append_alpha_digit_parts(part, out)
    else:
        _append_alpha_digit_parts(token, out)
    return out


def _append_alpha_digit_parts(part: str, out: list[str]) -> None:
    pieces = _ALPHA_DIGIT_RE.findall(part)
    if len(pieces) <= 1:
        return
    # Avoid breaking short model tokens like "M4" or "o3" into single-char noise,
    # while still splitting e.g. "RTX4090" -> "rtx", "4090" or "m4pro" -> "m4", "pro".
    for idx, piece in enumerate(pieces):
        low = piece.lower()
        if len(low) >= 2 and low not in out:
            out.append(low)
        # Preserve leading short model code like "m4" in lowercase "m4pro"
        if (
            idx == 0
            and len(pieces) >= 2
            and pieces[0].isalpha()
            and len(pieces[0]) == 1
            and pieces[1].isdigit()
            and len(pieces[1]) == 1
        ):
            combined = f"{pieces[0].lower()}{pieces[1]}"
            if combined not in out:
                out.append(combined)


def _emit_num_cjk_unit(token: str) -> list[str]:
    lower_whole = token.lower()
    out = [lower_whole]
    num_match = re.match(r"\d+(?:\.\d+)?", token)
    if num_match:
        num = num_match.group(0)
        if num not in out:
            out.append(num)
    cjk_match = _CJK_RE.search(token)
    if cjk_match:
        cjk = cjk_match.group(0)
        for sub in _emit_cjk_bigrams(cjk):
            if sub not in out:
                out.append(sub)
    return out


def tokenize_text(text: str) -> tuple[str, ...]:
    """Deterministically tokenize text into CJK bigrams and alphanumeric subwords.

    Used identically for both FTS5 indexing and querying:
    - ``M4Pro`` -> ``('m4pro', 'm4', 'pro')``
    - ``降价额度`` -> ``('降价', '价额', '额度')``
    - Preserves short model/metric tokens like ``M4``, ``o3``, ``69x``, ``351万x``.
    """
    if not text:
        return ()
    tokens: list[str] = []
    seen: set[str] = set()

    def _add(tok: str) -> None:
        if tok and tok not in seen:
            seen.add(tok)
            tokens.append(tok)

    for match in _TOKEN_SPAN_RE.finditer(text):
        span = match.group(0)
        if _NUM_CJK_UNIT_RE.fullmatch(span):
            for tok in _emit_num_cjk_unit(span):
                _add(tok)
        elif _CJK_RE.fullmatch(span):
            for tok in _emit_cjk_bigrams(span):
                _add(tok)
        else:
            for tok in _emit_alnum_subwords(span):
                _add(tok)
    return tuple(tokens)


def tokenize_for_fts(text: str) -> str:
    """Return space-delimited deterministic tokens for FTS5 indexing."""
    return " ".join(tokenize_text(text))


def tokenize_query(query: str) -> str:
    """Tokenize a search query identically to index tokens for FTS5 lookup."""
    return tokenize_for_fts(query)
