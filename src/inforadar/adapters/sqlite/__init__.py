"""SQLite connection factory, migrations, stores, and explicit owner erase."""

from inforadar.adapters.sqlite.connection import open_sqlite, transaction, wal_truncate_checkpoint
from inforadar.adapters.sqlite.derived_store import SqliteDerivedStore
from inforadar.adapters.sqlite.erase import (
    EraseBlockedError,
    EraseConfirmationError,
    EraseResult,
    erase_artifact,
    expected_confirmation_token,
)
from inforadar.adapters.sqlite.migrations import (
    apply_migrations,
    apply_ops_migrations,
    default_migrations_dir,
    init_databases,
    rebuild_derived_database,
)
from inforadar.adapters.sqlite.ops_store import SqliteOpsStore
from inforadar.adapters.sqlite.radar_store import SqliteRadarStore
from inforadar.adapters.sqlite.source_config_store import SqliteSourceConfigStore

__all__ = [
    "EraseBlockedError",
    "EraseConfirmationError",
    "EraseResult",
    "SqliteDerivedStore",
    "SqliteOpsStore",
    "SqliteRadarStore",
    "SqliteSourceConfigStore",
    "apply_migrations",
    "apply_ops_migrations",
    "default_migrations_dir",
    "erase_artifact",
    "expected_confirmation_token",
    "init_databases",
    "open_sqlite",
    "rebuild_derived_database",
    "transaction",
    "wal_truncate_checkpoint",
]
