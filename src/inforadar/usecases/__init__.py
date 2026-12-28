"""InfoRadar2 application usecases (depending ONLY on contracts, domain, and ports)."""

from inforadar.usecases.ask import AskAnswer, AskHit, ask_radar
from inforadar.usecases.compose import TopicBundle, compose_issues_for_modes, sweep_topic_full_voices
from inforadar.usecases.discover import DiscoverReport, compute_term_df_ratios, discover_topics
from inforadar.usecases.ingest import IngestReport, ingest_artifacts_direct, ingest_from_source
from inforadar.usecases.maintain import (
    MaintenanceReport,
    archive_cold_artifacts,
    audit_health_and_sentinel,
    gc_unreferenced_media,
    rebuild_derived_from_ledger,
    summarize_coverage_snapshot,
)
from inforadar.usecases.match import (
    MatchReport,
    append_intent_and_backfill_watch,
    match_observations,
    parse_watch_spec,
)
from inforadar.usecases.plan import BudgetExceededError, estimate_plan, require_plan_within_budget
from inforadar.usecases.publish import (
    DispatchResult,
    build_one_line_receipt_issue,
    collect_issue_citations,
    dispatch_outbox,
    publish_issue_atomic,
)

__all__ = [
    "AskAnswer",
    "AskHit",
    "BudgetExceededError",
    "DiscoverReport",
    "DispatchResult",
    "IngestReport",
    "MaintenanceReport",
    "MatchReport",
    "TopicBundle",
    "append_intent_and_backfill_watch",
    "archive_cold_artifacts",
    "ask_radar",
    "audit_health_and_sentinel",
    "build_one_line_receipt_issue",
    "collect_issue_citations",
    "compose_issues_for_modes",
    "compute_term_df_ratios",
    "discover_topics",
    "dispatch_outbox",
    "estimate_plan",
    "gc_unreferenced_media",
    "ingest_artifacts_direct",
    "ingest_from_source",
    "match_observations",
    "parse_watch_spec",
    "publish_issue_atomic",
    "rebuild_derived_from_ledger",
    "require_plan_within_budget",
    "summarize_coverage_snapshot",
    "sweep_topic_full_voices",
]
