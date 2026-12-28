# ADR-0001: InfoRadar2 V2 Architecture Charter & Constitutional Invariants

- **Status**: Accepted (2026-12-16)
- **Deciders**: Core Developer + Three-Way Review (Gemini 4 Carbon · Claude Opus 5.5 · Codex GPT-6.3-Astra)
- **Canonical Specification**: [`../../ARCHITECTURE.md`](../../ARCHITECTURE.md)

## Context
InfoRadar V1 reached operational maturity across 495 channels, but accumulated architectural coupling around:
- mutable topic snowball summaries causing recall pollution and topic fragmentation,
- preference-coupled first reads risking retroactive re-read bills and blind spots,
- dark-stream synchronization complexity, and
- inability to deterministically verify minority perspectives, cross-community denominators, and external SSD fail-closed safety.

## Decision
InfoRadar2 V2 is constructed from scratch in `/Volumes/portable/InfoRadar2` as a **zero-container modular monolith** governed by the 10 Constitutional Invariants in `ARCHITECTURE.md` §0:
1. **Topic selection, never viewpoint filtering**: User preferences select topics; selected topics pull full cross-community voices.
2. **Preference-blind first read**: `BlindReaderPort.read(segments, glossary) -> Sequence[Observation]` contains zero user/intent/watch parameters.
3. **Honest cache keys & no automatic historical re-read**: Modifying preferences or prompts never triggers automatic historical re-reads; explicit re-reads require `radar plan` budget preflight.
4. **Immutable published history & pinned evidence**: `issue` and `citation` reject `UPDATE`/`DELETE` via SQLite triggers; `pin_insert` / `pin_keep` forbid stubbing cited artifacts; `recursive_triggers=ON` blocks `INSERT OR REPLACE`.
5. **Controlled learning**: Dreaming emits limited-lifetime `proposal` artifacts with counterfactual previews and never overrides the Consequence Alert Gate or Watch Tasks.
6. **Honest coverage disclosure**: Degraded/missing sources propagate via `CoverageSnapshot` into every `Issue`; missing data is reported as incomplete collection, never as "no discussion".
7. **Symmetric minority counterclaim protection**: Substantiated minority claims (`Counterclaim`) require a grounded `Statement` (`represents_counterclaim_id`), verbatim citation, and explicit headcount contrast (`N vs M`), with deterministic fallback injection and minimum `integrated` card tier.
8. **Fail-closed external SSD preflight**: Only `radar init` uses `mode=rwc`; runtime processes verify mountpoint, volume UUID, instance ID, TCC probe I/O, and open existing DBs with `mode=rw`.
9. **Degradation ladder without silent failure**: Degrade from full panorama -> deterministic light card -> one-line issue receipt; never fail silently.
10. **Independent golden evaluation guard**: `evals/golden/` and `evals/policies/thresholds.json` are SHA-256 manifested and decoupled from business feature edits.

## Physical & Dependency Boundaries
- **Three-disk topology**: Internal SSD (`preflight.py`, `volume-binding.json`, `runtime.lock`, emergency logs) -> External SSD (`/Volumes/portable/InfoRadar2` code + `InfoRadar2Data/{main,shadow}`) -> Physical NAS encrypted GFS backups.
- **Three-DB split**: `radar.sqlite` (ledger + atomic `checkpoint` + `outbox`), `derived.sqlite` (rebuildable segments/observations/FTS5/reply graph + `.npy` vector shards), `ops.sqlite` (micro-USD spend holds, source health, quarantine, sentinels).
- **Unidirectional AST-enforced layers**: `contracts` <- `domain` / `ports` <- `usecases` <- `bootstrap` -> `adapters/*` & `entrypoints`.

## Consequences
- All architectural invariants are enforced statically (AST dependency scanner, SQL boundary test, line-limit test, golden manifest guard) and dynamically (SQLite triggers, fail-closed preflight, offline replay, 5 semantic gates).
- V1 remains frozen as the production baseline until V2 passes Stage 4 cutover acceptance.
