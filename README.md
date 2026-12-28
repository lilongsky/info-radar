# InfoRadar2 (V2)

> Note: This `v2` branch is the default production architecture of InfoRadar. The legacy V1 codebase is preserved untouched on the [`v1`](https://github.com/lilongsky/info-radar/tree/v1) branch.

InfoRadar2 is a local-first, privacy-hardened personal intelligence radar built as a strictly layered Python modular monolith with a zero-build Apple HIG web UI and integrated **Ask Radar** (retrieval-augmented Q&A with span-level citations).

## Highlights

- **Blind-Read Extraction & Privacy Isolation**: `BlindReaderPort.read(segments, glossary)` accepts zero user-preference or watch parameters. Local/private artifacts (`scope=local`) never reach outbound LLM calls, semantic cloud indexes, or public digests.
- **Ask Radar (问雷达)**: Hybrid retrieval combining FTS5 (`OR`-tokenized with CJK Ext-A support), graph/issue card expansion, and optional local Ollama `bge-m3` float16 vector shards. Answers include clickable `[a:id@start:end]` and `[issue:id/card]` citations and disclose coverage gaps.
- **Dynamic Reasoning Effort**: Fetches available reasoning levels live from the configured OpenAI-compatible gateway (`/v1/models`, e.g., Magpie), routing fast blind-read batches to `none` while escalating complex discussions, Pass-2 topic merges, and multi-source Ask Radar synthesis automatically—with transparent level selection in the Web UI.
- **Low-Memory & Dual-Disk Design**: Streaming `readinto()` float16 vector scanning (no `mmap` SIGBUS on external USB-C drives), SQLite WAL with `mmap_size=0` on `/Volumes/`, bounded page caches, atomic single-allocation daily compaction, copy-truncate log rotation, and Mac mini shared GPU lock (`/tmp/macmini_heavy_gpu.lock`) with automatic `bge-m3` unloading.
- **Fail-Closed Operations**: Strict `mode=ro` + `PRAGMA query_only=ON` V1 bridge, `diskutil` VolumeUUID + `.instance_id` preflight gate, independent `runtime.lock` / `server.lock`, atomic budget ledger reservations, online backups, and automated restore drills.
- **Zero-Build Apple HIG Web UI**: Pure ES modules with adaptive Light/Dark mode, vibrancy surfaces, segmented controls, keyboard focus rings, `prefers-reduced-motion` support, and zero `innerHTML` sinks or external CDNs.

## Architecture

Enforced automatically by `tests/architecture`:

- `contracts` -> stdlib + `pydantic` only
- `domain` -> `contracts` + pure stdlib only (no SQL, network, disk I/O, or wall-clock)
- `ports` -> `contracts` + stdlib only
- `usecases` -> `contracts`, `domain`, `ports`
- `adapters/*` -> `contracts`, `ports` (no cross-adapter imports, no `domain` imports; `sqlite3`/SQL restricted to `adapters/sqlite/` and read-only `SELECT` in `adapters/v1_bridge/`)
- `entrypoints` -> `contracts`, `usecases`
- `bootstrap` -> wires everything

See [`ARCHITECTURE.md`](./ARCHITECTURE.md) and [`docs/CUTOVER_RUNBOOK.md`](./docs/CUTOVER_RUNBOOK.md) for details.

## Quick Start

```bash
uv sync --frozen
cp .env.example "$HOME/Library/Application Support/InfoRadar2/env.local"
chmod 600 "$HOME/Library/Application Support/InfoRadar2/env.local"

# Initialize local SQLite databases (internal NVMe recommended on macOS launchd)
uv run radar init --env main --data-root "$HOME/Library/Application Support/InfoRadar2/data/main"

# Verify environment and optionally install com.inforadar2.* launchd agents
python3 ops/setup_production.py --verify
# python3 ops/setup_production.py --install-launchd

# Run the Web UI and Ask Radar API locally
uv run radar serve --env main --host 127.0.0.1 --port 18421
```

## Verification

```bash
uv run pytest tests/architecture
uv run pytest tests/contracts tests/unit
uv run pytest tests/replay tests/chaos tests/evals
uv run python -m evals.scorers.runner
node --check web/pages/app.js web/api/client.js web/features/*.js web/ui/components.js
plutil -lint ops/launchd/com.inforadar2.*.plist
```

## License

[MIT](./LICENSE)
