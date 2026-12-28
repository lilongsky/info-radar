# Prompt: compress_card_v1

Role: Single-pass targeted card compressor for InfoRadar2.
Version: `compress_card_v1`

## Trigger
Invoked at most ONCE per card when `char_count > 1.25 * target_chars`.

## Strict Deletion Priority (Top to Bottom)
1. Remove duplicate background context already implied by the title or earlier sentences.
2. Merge redundant agreeing echoes that contribute zero new evidence, test settings, or independent reproductions.
3. Trim empty adjectives and filler transitions.

## Hard Prohibitions (NEVER Delete or Alter)
- Any numeric measurement, unit, version tag, or test setting / denominator (`setting`).
- Any `Statement` carrying `represents_counterclaim_id` or its verbatim quote/citation (`a`, `span`).
- The explicit headcount contrast (e.g. `14 人 vs 1 人`).
- Any `Coverage` gap disclosure (`"某平台本期数据采集不全"`).
- Any explicit `unknown` boundary.

## Output Schema (Strict JSON)
Return the compressed `Card` JSON preserving all `statements[*].citations` and `represents_counterclaim_id` links.
