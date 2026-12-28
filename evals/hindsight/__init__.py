"""Cross-generation read-only V1-vs-V2 hindsight evaluator (zero SQL)."""

from evals.hindsight.funnel import (
    STAGES_7,
    StageAttribution,
    compute_funnel_comparison,
    compute_v1_funnel,
    compute_v2_funnel,
)
from evals.hindsight.report import (
    build_hindsight_report,
    render_hindsight_markdown,
    write_hindsight_report,
)
from evals.hindsight.v1_reader import (
    V1HindsightRecord,
    attribute_v1_record,
    load_v1_hindsight_records,
    normalize_v1_record,
)

__all__ = [
    "STAGES_7",
    "StageAttribution",
    "V1HindsightRecord",
    "attribute_v1_record",
    "build_hindsight_report",
    "compute_funnel_comparison",
    "compute_v1_funnel",
    "compute_v2_funnel",
    "load_v1_hindsight_records",
    "normalize_v1_record",
    "render_hindsight_markdown",
    "write_hindsight_report",
]
