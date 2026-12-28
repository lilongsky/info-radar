# InfoRadar2 V2 — AI Agent Working Charter

Authoritative architecture reference: [`ARCHITECTURE.md`](./ARCHITECTURE.md) and [`docs/decisions/ADR-0001-architecture-charter.md`](./docs/decisions/ADR-0001-architecture-charter.md).

## Hard Boundaries (Never Violate)
1. **Do NOT touch V1 production**: Never modify `~/info-radar/` or `~/Library/LaunchAgents/com.inforadar.*`. V1 bridge access must be strictly `mode=ro` + `PRAGMA query_only=ON`.
2. **Never commit secrets or private data**: No `.env`, API keys, `.sqlite` databases, `InfoRadar2Data/`, or real private chat transcripts in Git.
3. **Unidirectional dependency graph** (`ARCHITECTURE.md` §2.3):
   - `contracts` -> stdlib, `pydantic` only
   - `domain` -> `contracts` + pure stdlib only (zero SQL, zero network, zero disk I/O, zero wall-clock)
   - `ports` -> `contracts` + stdlib only
   - `usecases` -> `contracts`, `domain`, `ports`
   - `adapters/*` -> `contracts`, `ports` (zero cross-adapter imports, zero `domain` imports)
   - `entrypoints` -> `contracts`, `usecases`
   - `bootstrap` -> wires everything; nothing may import `bootstrap`
4. **SQL boundary**: `sqlite3` and SQL strings are allowed ONLY inside `src/inforadar/adapters/sqlite/` (plus strictly read-only `SELECT` in `src/inforadar/adapters/v1_bridge/`). `OR REPLACE` / `INSERT OR REPLACE` is banned everywhere.
5. **Blind-read signature**: `BlindReaderPort.read(segments, glossary)` and all implementations must NEVER accept user preference, intent, watch, or interest parameters.
6. **File size limit**: Keep source files <= 350 lines (500-line CI hard fail in `src/`, `web/`, `ops/`, `evals/scorers/`, `evals/hindsight/`).
7. **Golden guard**: Never modify `evals/golden/` or `evals/policies/thresholds.json` alongside business code changes without separate review and updated `evals/golden/manifest.sha256`.

## Required Verification Commands
```bash
uv run pytest tests/architecture
uv run pytest tests/contracts tests/unit
uv run pytest tests/replay tests/chaos tests/evals
uv run python -m evals.scorers.runner
```
