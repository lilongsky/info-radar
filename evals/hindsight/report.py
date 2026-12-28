"""Structured JSON and Markdown reporting for cross-generation hindsight evaluation."""

from __future__ import annotations

import json
from collections.abc import Mapping
from pathlib import Path

from evals.hindsight.funnel import (
    STAGES_7,
    FunnelSummary,
    compute_funnel_comparison,
)
from evals.hindsight.v1_reader import load_v1_hindsight_records
from inforadar.ports.source import V1InspectionPort
from inforadar.ports.store import DerivedStorePort, RadarStorePort

STAGE_NOTES: dict[str, str] = {
    "raw_present": "已入库原始条目数（V1 raw_items vs V2 artifact）",
    "segmented": "进入有效文本切片阶段（V1 非空正文/OCR vs V2 Segment）",
    "observed": "完成首读或审查抽提（V1 reviewed/event vs V2 BlindRead Observation）",
    "topic_assigned": "成功归入话题（V1 events vs V2 Topic 成员）",
    "selected": "入选当期候选池（V1 active event vs V2 选题入选）",
    "synthesized": "完成卡片合成（V1 report_events vs V2 Card）",
    "published": "正式成刊可溯源引用（V1 reports vs V2 Issue + Citation）",
}


def _summary_to_dict(summary: FunnelSummary) -> dict[str, object]:
    return {
        "total_items": summary.total_items,
        "stage_counts": dict(summary.stage_counts),
        "drop_counts": dict(summary.drop_counts),
        "by_source": {k: dict(v) for k, v in summary.by_source.items()},
    }


def build_hindsight_report(
    v1_port: V1InspectionPort,
    radar_store: RadarStorePort,
    derived_store: DerivedStorePort,
    since_ms: int = 0,
    limit: int = 1000,
    now_ms: int = 0,
) -> dict[str, object]:
    """Run read-only V1-vs-V2 7-stage funnel evaluation and return structured JSON report."""
    v1_records = load_v1_hindsight_records(v1_port, since_ms=since_ms, limit=limit)
    comp = compute_funnel_comparison(
        v1_records=v1_records,
        radar_store=radar_store,
        derived_store=derived_store,
        since_ms=since_ms,
        limit=limit,
    )
    v1_funnel: FunnelSummary = comp["v1_funnel"]  # type: ignore[assignment]
    v2_funnel: FunnelSummary = comp["v2_funnel"]  # type: ignore[assignment]
    traceback: list[dict[str, object]] = comp["hot_topics_traceback"]  # type: ignore[assignment]

    stages = [
        {
            "stage": stage,
            "v1_count": v1_funnel.stage_counts.get(stage, 0),
            "v2_count": v2_funnel.stage_counts.get(stage, 0),
            "v1_dropped_before": v1_funnel.drop_counts.get(stage, 0),
            "v2_dropped_before": v2_funnel.drop_counts.get(stage, 0),
            "note": STAGE_NOTES.get(stage, ""),
        }
        for stage in STAGES_7
    ]

    v1_pub = v1_funnel.stage_counts.get("published", 0)
    v2_pub = v2_funnel.stage_counts.get("published", 0)
    summary_text = (
        f"只读跨代回溯完成：V1 样本 {v1_funnel.total_items} 条 -> 成刊 {v1_pub} 条；"
        f"V2 样本 {v2_funnel.total_items} 条 -> 成刊 {v2_pub} 条（T+3d/7d 热题回溯 {len(traceback)} 项，严禁回写线上阈值）。"
    )

    return {
        "schema_version": "1.0",
        "read_only": True,
        "generated_ms": now_ms,
        "since_ms": since_ms,
        "summary": summary_text,
        "stages": stages,
        "v1_funnel": _summary_to_dict(v1_funnel),
        "v2_funnel": _summary_to_dict(v2_funnel),
        "hot_topics_traceback": traceback,
    }


def render_hindsight_markdown(report: Mapping[str, object]) -> str:
    """Render a structured hindsight report dictionary into human-readable Markdown."""
    lines = [
        "# V1 vs V2 跨代事后回溯漏斗报告（7-Stage Hindsight Report）",
        "",
        f"> {report.get('summary', '')}",
        "",
        "## 1. 七阶段漏斗对照",
        "",
        "| 阶段 | V1 留存 | V1 本阶流失 | V2 留存 | V2 本阶流失 | 说明 |",
        "|---|---:|---:|---:|---:|---|",
    ]
    stages = report.get("stages", [])
    if isinstance(stages, list):
        for row in stages:
            if isinstance(row, Mapping):
                lines.append(
                    f"| `{row.get('stage')}` | {row.get('v1_count', 0)} | "
                    f"{row.get('v1_dropped_before', 0)} | {row.get('v2_count', 0)} | "
                    f"{row.get('v2_dropped_before', 0)} | {row.get('note', '')} |"
                )

    lines.extend([
        "",
        "## 2. T+3d/7d 热题倒查 T+0d 漏报追溯",
        "",
        "| 话题 | V1 总条目 | V1 T+0d 采到 | V1 T+0d 出刊 | V1 T+0d 漏报 | V2 T+0d 观测 | V2 已成刊 |",
        "|---|---:|---:|---:|---:|---:|:---:|",
    ])
    traceback = report.get("hot_topics_traceback", [])
    if isinstance(traceback, list) and traceback:
        for item in traceback:
            if isinstance(item, Mapping):
                lines.append(
                    f"| {item.get('topic', '')} | {item.get('v1_total_items', 0)} | "
                    f"{item.get('v1_t0_items', 0)} | {item.get('v1_t0_published', 0)} | "
                    f"{item.get('v1_t0_missed', 0)} | {item.get('v2_t0_observed', 0)} | "
                    f"{'✅' if item.get('v2_published') else '—'} |"
                )
    else:
        lines.append("| （暂无跨日热点样本） | 0 | 0 | 0 | 0 | 0 | — |")

    lines.append("")
    return "\n".join(lines)


def write_hindsight_report(report: Mapping[str, object], output_path: str | Path) -> tuple[Path, Path]:
    """Write both JSON report and sibling Markdown report to disk."""
    json_path = Path(output_path)
    json_path.parent.mkdir(parents=True, exist_ok=True)
    json_path.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")

    md_path = json_path.with_suffix(".md")
    md_path.write_text(render_hindsight_markdown(report), encoding="utf-8")
    return json_path, md_path
