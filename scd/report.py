from __future__ import annotations

import json
from typing import List

from .model import DiffBatchResult, DiffItem, DiffResult, summarize_diff


def render_json(result: DiffResult) -> str:
    return json.dumps(result.to_dict(), indent=2, sort_keys=True) + "\n"


def render_json_batch(result: DiffBatchResult) -> str:
    return json.dumps(result.to_dict(), indent=2, sort_keys=True) + "\n"


def render_markdown(result: DiffResult) -> str:
    summary = summarize_diff(result)
    lines: List[str] = []
    lines.append("# Semantic Capture Diff Report")
    lines.append("")
    lines.append(f"- From: `{result.from_capture.capture_id}`")
    lines.append(f"- To: `{result.to_capture.capture_id}`")
    if result.to_capture.foundation or result.from_capture.foundation:
        lines.append(f"- Foundation: {result.from_capture.foundation or result.to_capture.foundation}")
    lines.append(f"- Clusters checked: {', '.join(summary['clusters_checked'])}")
    lines.append(f"- Critical regressions: {summary['critical']}")
    lines.append(f"- Warnings: {summary['warning']}")
    lines.append(f"- Recovered items: {summary['recovered']}")
    lines.append(f"- Unchanged pre-existing issues: {summary['unchanged_pre_existing_issues']}")
    lines.append("")
    lines.append("## Severity Summary")
    lines.append("")
    lines.append(f"- Critical: {summary['critical']}")
    lines.append(f"- Warning: {summary['warning']}")
    lines.append(f"- Info: {summary['info']}")
    lines.append("")
    lines.append("## Resource Family Summary")
    lines.append("")
    if summary["families"]:
        for family, counts in sorted(summary["families"].items()):
            lines.append(
                f"- {family}: changes={counts['checked_changes']}, "
                f"health_regressions={counts['health_regressions']}, "
                f"config_changes={counts['config_changes']}, recovered={counts['recovered']}"
            )
    else:
        lines.append("- No meaningful changes detected.")
    lines.append("")
    lines.append("## Details")
    lines.append("")
    if not result.items:
        lines.append("No visible semantic changes.")
    for item in result.items:
        append_item(lines, item)
    if result.appendix:
        lines.append("")
        lines.append("## Appendix: Pre-existing Issues Unchanged")
        lines.append("")
        for item in result.appendix:
            append_item(lines, item)
    if result.ignored_noise:
        lines.append("")
        lines.append("## Suppressed Noise Summary")
        lines.append("")
        for family, count in sorted(result.ignored_noise.items()):
            lines.append(f"- {family}: {count} supporting or ignored objects not shown as primary changes")
    return "\n".join(lines) + "\n"


def render_markdown_batch(batch: DiffBatchResult) -> str:
    lines: List[str] = []
    lines.append("# Semantic Capture Diff Batch Report")
    lines.append("")
    lines.append(f"- Foundation: {batch.foundation}")
    lines.append(f"- Provider: {batch.provider}")
    if batch.domain:
        lines.append(f"- Domain: {batch.domain}")
    if batch.from_capture_batch_id is not None:
        lines.append(f"- From batch: `{batch.from_capture_batch_id}`")
    if batch.to_capture_batch_id is not None:
        lines.append(f"- To batch: `{batch.to_capture_batch_id}`")
    lines.append(f"- From label: `{batch.from_label}`")
    lines.append(f"- To label: `{batch.to_label}`")
    lines.append(f"- Selection source: `{batch.selection_source}`")
    lines.append(f"- Selection reason: `{batch.selection_reason}`")
    lines.append(f"- Matched clusters: {len(batch.matched)}")
    lines.append(f"- Unmatched from-captures: {len(batch.unmatched_from)}")
    lines.append(f"- Unmatched to-captures: {len(batch.unmatched_to)}")
    lines.append("")
    if batch.unmatched_from or batch.unmatched_to:
        lines.append("## Unmatched Captures")
        lines.append("")
        for meta in batch.unmatched_from:
            lines.append(f"- Missing `{batch.to_label}` for cluster `{meta.cluster}` from capture `{meta.capture_id}`")
        for meta in batch.unmatched_to:
            lines.append(f"- Missing `{batch.from_label}` for cluster `{meta.cluster}` from capture `{meta.capture_id}`")
        lines.append("")
    if not batch.matched:
        lines.append("No matched capture pairs found.")
        return "\n".join(lines) + "\n"
    for result in batch.matched:
        lines.append(f"## Cluster `{result.to_capture.cluster}`")
        lines.append("")
        cluster_report = render_markdown(result).strip().splitlines()
        for line in cluster_report[1:]:
            lines.append(line)
        lines.append("")
    return "\n".join(lines) + "\n"


def append_item(lines: List[str], item: DiffItem) -> None:
    lines.append(f"### {item.ref.display()}")
    lines.append("")
    lines.append(f"- Severity: `{item.severity.value}`")
    lines.append(f"- Change: `{item.change_type}`")
    lines.append(f"- Health transition: `{item.health_transition.value}`")
    lines.append(f"- Summary: {item.summary}")
    if item.health_before or item.health_after:
        before = item.health_before.status.value if item.health_before else "missing"
        after = item.health_after.status.value if item.health_after else "missing"
        reason = item.health_after.reason if item.health_after else ""
        lines.append(f"- Health: `{before}` -> `{after}` {reason}".rstrip())
    if item.config_changes:
        lines.append("- Config changes:")
        for change in item.config_changes:
            lines.append(f"  - `{change.field}`: `{change.before}` -> `{change.after}`")
    if item.supporting_evidence:
        lines.append("- Supporting evidence:")
        inline_limit = 10
        visible = item.supporting_evidence[:inline_limit]
        for evidence in visible:
            lines.append(f"  - {evidence}")
        if len(item.supporting_evidence) > inline_limit:
            lines.append(f"  - ... and {len(item.supporting_evidence) - inline_limit} more supporting changes")
    lines.append("")
