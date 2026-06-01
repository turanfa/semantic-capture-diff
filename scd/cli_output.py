from __future__ import annotations

import json
from pathlib import Path

from .capture import BatchCaptureResult
from .cli_runtime import format_operator_timestamp
from .model import CaptureMeta, DiffBatchResult, DiffItem, NormalizedObject, Severity, summarize_diff
from .report import render_markdown_batch


def print_cleanup_summary(selection, *, delete_artifacts: bool, dry_run: bool) -> None:
    mode = "DRY-RUN" if dry_run else "APPLY"
    print(f"mode={mode}")
    print(f"captures_selected={selection.capture_count}")
    print(f"diffs_selected={selection.diff_count}")
    print(f"artifact_dirs_selected={len(selection.artifact_dirs)}")
    print(f"pinned_skipped={selection.pinned_skipped}")
    print(f"estimated_capture_rows={selection.capture_count}")
    print(f"estimated_capture_object_rows={selection.capture_object_rows}")
    print(f"estimated_diff_rows={selection.diff_count}")
    print(f"estimated_diff_detail_rows={selection.diff_detail_rows}")
    print(f"estimated_diff_item_rows={selection.diff_item_rows}")
    print(f"estimated_health_transition_rows={selection.health_transition_rows}")
    print(f"estimated_diff_batch_rows={selection.diff_batch_rows}")
    print(f"estimated_diff_batch_member_rows={selection.diff_batch_member_rows}")
    print(f"estimated_diff_batch_unmatched_rows={selection.diff_batch_unmatched_rows}")
    print(f"estimated_capture_batch_rows={selection.capture_batch_rows}")
    print(f"estimated_capture_batch_member_rows={selection.capture_batch_member_rows}")
    for capture_id in selection.capture_ids:
        print(f"capture={capture_id}")
    if delete_artifacts:
        for artifact_dir in selection.artifact_dirs:
            print(f"artifact={artifact_dir}")


def print_login_result(result) -> None:
    print(f"foundation={result.foundation}")
    print(f"supervisor={result.supervisor_address}")
    if result.dry_run:
        print("dry_run=true")
    if result.cleanup_plan.contexts or result.cleanup_plan.clusters or result.cleanup_plan.users:
        print(
            f"cleanup contexts={len(result.cleanup_plan.contexts)} "
            f"clusters={len(result.cleanup_plan.clusters)} "
            f"users={len(result.cleanup_plan.users)}"
        )
        for context in result.cleanup_plan.contexts:
            print(f"cleanup_context={context}")
        for cluster in result.cleanup_plan.clusters:
            print(f"cleanup_cluster={cluster}")
        for user in result.cleanup_plan.users:
            print(f"cleanup_user={user}")
    if result.dry_run:
        print("supervisor_login=SKIPPED")
    else:
        print(f"supervisor_login={'OK' if result.supervisor_ok else 'FAILED'}")
    if result.supervisor_error:
        print(f"supervisor_error={result.supervisor_error}")
    if result.dry_run:
        print(f"planned_namespace_contexts={len(result.intended_namespace_contexts)}")
        if not result.intended_namespace_contexts:
            print(
                f"warning=no workload-ns targets resolved for foundation={result.foundation}"
            )
    for item in result.cluster_results:
        status = "ok" if item.ok else "failed"
        print(
            f"{status} cluster={item.cluster} namespace_context={item.namespace_context} "
            f"login={'OK' if item.login_ok else 'FAILED'} "
            f"workload_context={item.workload_context_status} "
            f"workload_ns_context={item.workload_ns_context_status}"
        )
        if item.login_error:
            print(f"  login_error={item.login_error}")
        if item.workload_context_error:
            print(f"  workload_context_error={item.workload_context_error}")
        if item.workload_ns_context_error:
            print(f"  workload_ns_context_error={item.workload_ns_context_error}")
    print(f"succeeded={len(result.workload_ok)}")
    print(f"failed={len(result.workload_failed)}")


def print_backfill_result(result, *, db_path: Path) -> None:
    print(f"db={db_path}")
    print(f"scanned={result.scanned}")
    print(f"imported={result.imported}")
    print(f"failed={len(result.failed)}")
    for item in result.failed:
        print(f"failed_capture={item}")


def auto_diff_meta_dict(
    status: str,
    previous_batch_id: int | None,
    diff_batch_id: int | None,
    reason: str,
    summary: dict[str, int] | None,
) -> dict[str, str | int | None]:
    meta: dict[str, str | int | None] = {
        "auto_diff_status": status,
        "previous_comparable_batch_id": previous_batch_id,
        "auto_diff_batch_id": diff_batch_id,
        "auto_diff_reason": reason,
    }
    if summary is not None:
        meta["summary"] = summary
    return meta


def print_auto_diff_meta(meta: dict[str, str | int | None]) -> None:
    previous = meta["previous_comparable_batch_id"]
    diff_batch_id = meta["auto_diff_batch_id"]
    print(f"auto_diff_status={meta['auto_diff_status']}")
    print(f"previous_comparable_batch_id={previous if previous is not None else '<none>'}")
    print(f"auto_diff_batch_id={diff_batch_id if diff_batch_id is not None else '<none>'}")
    print(f"auto_diff_reason={meta['auto_diff_reason']}")
    summary = meta.get("summary")
    if isinstance(summary, dict):
        print(
            "auto_diff_summary "
            f"critical={summary['critical']} warning={summary['warning']} info={summary['info']} "
            f"recovered={summary['recovered']} newly_regressed={summary['newly_regressed']}"
        )


def summarize_batch_counts(batch: DiffBatchResult) -> dict[str, int]:
    totals = {
        "critical": 0,
        "warning": 0,
        "info": 0,
        "recovered": 0,
        "newly_regressed": 0,
        "unchanged_pre_existing_issues": 0,
    }
    for result in batch.matched:
        summary = summarize_diff(result)
        for key in totals:
            totals[key] += int(summary.get(key, 0))
    return totals


def print_snapshot_summary(
    result: BatchCaptureResult,
    *,
    provider: str,
    domain: str,
    created_at: str,
    auto_diff_meta: dict[str, str | int | None] | None,
) -> None:
    status = "ok" if not result.failed else ("partial" if result.succeeded else "failed")
    print(f"snapshot_id={result.capture_batch_id}")
    print(f"capture_batch_id={result.capture_batch_id}")
    print(f"foundation={result.foundation}")
    print(f"provider={provider}")
    print(f"domain={domain}")
    print(f"created_at={format_operator_timestamp(created_at)}")
    print(f"status={status}")
    print(f"capture_count={len(result.succeeded)}")
    print(f"failed_count={len(result.failed)}")
    print(f"message={result.label or ''}")
    if auto_diff_meta:
        print_auto_diff_meta(auto_diff_meta)


def format_compare_summary(batch: DiffBatchResult, batch_diff_id: int | None) -> str:
    summary = summarize_batch_counts(batch)
    lines = [
        f"diff_id={batch_diff_id if batch_diff_id is not None else '<not-persisted>'}",
        f"from_snapshot_id={batch.from_capture_batch_id}",
        f"to_snapshot_id={batch.to_capture_batch_id}",
        f"matched_clusters={len(batch.matched)}",
        f"unmatched_from={len(batch.unmatched_from)}",
        f"unmatched_to={len(batch.unmatched_to)}",
        (
            f"critical={summary['critical']} warning={summary['warning']} info={summary['info']} "
            f"recovered={summary['recovered']} newly_regressed={summary['newly_regressed']}"
        ),
    ]
    top_items = top_visible_items_from_batch(batch, limit=10)
    if top_items:
        lines.append("top_changes:")
        for item in top_items:
            lines.append(
                f"  - [{item.severity.value.upper()}] {item.ref.display()}: {operator_summary_text(item.summary)}"
            )
    return "\n".join(lines) + "\n"


def compare_follow_up_hints(batch: DiffBatchResult, batch_diff_id: int | None) -> str:
    lines: list[str] = []
    if batch_diff_id is None:
        lines.append("diff_id=<not-persisted>")
        lines.append("note=rerun without --no-persist if you want to save and show later")
    else:
        lines.append(f"show_again=scd diff-show {batch_diff_id}")
        lines.append(f"full_report=scd diff-show {batch_diff_id} --format markdown")
        lines.append(f"list_diffs=scd diffs --foundation {batch.foundation} --domain {batch.domain or ''}".rstrip())
    return "\n".join(lines) + "\n"


def operator_summary_text(summary: str) -> str:
    return (
        summary.replace(" health regressed", " became unhealthy")
        .replace(" supporting health regressed", " supporting dependency became unhealthy")
        .replace(" backend availability regressed", " had no ready backends after maintenance")
    )


def top_visible_items_from_batch(batch: DiffBatchResult, *, limit: int) -> list[DiffItem]:
    items: list[DiffItem] = []
    for result in batch.matched:
        for item in result.items:
            if item.suppressed:
                continue
            if item.severity in {Severity.CRITICAL, Severity.WARNING}:
                items.append(item)
    severity_rank = {Severity.CRITICAL: 0, Severity.WARNING: 1, Severity.INFO: 2}
    items.sort(key=lambda item: (severity_rank[item.severity], item.ref.cluster, item.ref.namespace or "", item.ref.kind, item.ref.name))
    return items[:limit]


def render_persisted_diff_batch(payload: dict[str, object], *, output_format: str) -> str:
    batch = payload["batch"]
    clusters = payload["clusters"]
    items = payload["items"]
    unmatched = payload["unmatched"]
    if output_format == "json":
        return json.dumps(payload, indent=2, sort_keys=True) + "\n"
    if output_format == "markdown":
        lines = [
            "# Persisted Semantic Diff Batch",
            "",
            f"- Diff batch: `{batch['batch_diff_id']}`",
            f"- Created at: {format_operator_timestamp(str(batch['created_at']))}",
            f"- Foundation: {batch['foundation']}",
            f"- Provider: {batch['provider']}",
            f"- Domain: {batch.get('domain') or ''}",
            f"- From label: `{batch['from_label']}`",
            f"- To label: `{batch['to_label']}`",
            f"- Matched clusters: {batch['matched_count']}",
            f"- Critical: {batch['critical_total']}",
            f"- Warning: {batch['warning_total']}",
            f"- Info: {batch['info_total']}",
            f"- Recovered: {batch['recovered_total']}",
            "",
            "## Cluster Summary",
            "",
        ]
        for row in clusters:
            lines.append(
                f"- {row['cluster']}: critical={row['critical']} warning={row['warning']} "
                f"info={row['info']} recovered={row['recovered']} newly_regressed={row['newly_regressed']}"
            )
        if unmatched:
            lines.extend(["", "## Unmatched", ""])
            for row in unmatched:
                lines.append(f"- {row['side']} {row['cluster']}: {row['reason']}")
        return "\n".join(lines) + "\n"
    lines = [
        f"diff_id={batch['batch_diff_id']}",
        f"created_at={format_operator_timestamp(str(batch['created_at']))}",
        f"foundation={batch['foundation']}",
        f"provider={batch['provider']}",
        f"domain={batch.get('domain') or ''}",
        f"from_snapshot_id={batch.get('from_capture_batch_id')}",
        f"to_snapshot_id={batch.get('to_capture_batch_id')}",
        f"matched_clusters={batch['matched_count']}",
        f"unmatched_from={batch['unmatched_from_count']}",
        f"unmatched_to={batch['unmatched_to_count']}",
        (
            f"critical={batch['critical_total']} warning={batch['warning_total']} info={batch['info_total']} "
            f"recovered={batch['recovered_total']} newly_regressed={batch['newly_regressed_total']}"
        ),
    ]
    top_items = [
        row for row in items
        if int(row.get("suppressed", 0)) == 0 and row.get("severity") in {"critical", "warning"}
    ][:10]
    if top_items:
        lines.append("top_changes:")
        for row in top_items:
            namespace = f"{row['namespace']}/" if row.get("namespace") else ""
            lines.append(
                f"  - [{str(row['severity']).upper()}] {row['cluster']}:{namespace}{row['kind']}/{row['name']}: "
                f"{operator_summary_text(str(row['summary']))}"
            )
    return "\n".join(lines) + "\n"


def summarize_capture_objects(objects: list[NormalizedObject]) -> dict[str, object]:
    health_counts = {"healthy": 0, "unhealthy": 0, "unknown": 0}
    family_counts: dict[str, int] = {}
    for obj in objects:
        health_counts[obj.health.status.value] = health_counts.get(obj.health.status.value, 0) + 1
        family_counts[obj.family] = family_counts.get(obj.family, 0) + 1
    top_families = sorted(family_counts.items(), key=lambda item: (-item[1], item[0]))
    return {
        "object_count": len(objects),
        "health_counts": health_counts,
        "family_counts": dict(top_families),
    }


def render_capture_show(
    meta: CaptureMeta,
    objects: list[NormalizedObject],
    *,
    capture_batch_id: int | None,
    output_format: str,
) -> str:
    summary = summarize_capture_objects(objects)
    warnings_count = len(meta.warnings)
    skipped_count = len(meta.skipped_optional_resources)
    health_counts = summary["health_counts"]
    family_counts = summary["family_counts"]
    if output_format == "json":
        payload = {
            "capture": meta.to_dict(),
            "capture_batch_id": capture_batch_id,
            "summary": summary,
            "objects": [obj.to_dict() for obj in objects],
        }
        return json.dumps(payload, indent=2, sort_keys=True) + "\n"
    if output_format == "markdown":
        lines = [
            "# Capture Summary",
            "",
            f"- Capture ID: `{meta.capture_id}`",
            f"- Snapshot ID: `{capture_batch_id}`" if capture_batch_id is not None else "- Snapshot ID: `<none>`",
            f"- Foundation: {meta.foundation or ''}",
            f"- Domain: {meta.domain or ''}",
            f"- Provider: {meta.provider}",
            f"- Cluster: {meta.cluster}",
            f"- Timestamp: {format_operator_timestamp(meta.timestamp)}",
            f"- Label: `{meta.label or ''}`",
            f"- Run type: `{meta.run_type}`",
            f"- Retention: `{meta.retention_class}`",
            f"- Warnings: {warnings_count}",
            f"- Skipped optional resources: {skipped_count}",
            f"- Normalized objects: {summary['object_count']}",
            "",
            "## Health Summary",
            "",
            f"- Healthy: {health_counts['healthy']}",
            f"- Unhealthy: {health_counts['unhealthy']}",
            f"- Unknown: {health_counts['unknown']}",
        ]
        if family_counts:
            lines.extend(["", "## Object Families", ""])
            for family, count in family_counts.items():
                lines.append(f"- {family}: {count}")
        return "\n".join(lines) + "\n"
    family_summary = ",".join(f"{family}:{count}" for family, count in family_counts.items())
    lines = [
        f"capture_id={meta.capture_id}",
        f"capture_batch_id={capture_batch_id if capture_batch_id is not None else '<none>'}",
        f"foundation={meta.foundation or ''}",
        f"domain={meta.domain or ''}",
        f"provider={meta.provider}",
        f"cluster={meta.cluster}",
        f"timestamp={format_operator_timestamp(meta.timestamp)}",
        f"label={meta.label or ''}",
        f"run_type={meta.run_type}",
        f"retention_class={meta.retention_class}",
        f"warnings_count={warnings_count}",
        f"skipped_optional_resources_count={skipped_count}",
        f"normalized_object_count={summary['object_count']}",
        (
            f"health_summary healthy={health_counts['healthy']} "
            f"unhealthy={health_counts['unhealthy']} unknown={health_counts['unknown']}"
        ),
    ]
    if family_summary:
        lines.append(f"family_summary={family_summary}")
    return "\n".join(lines) + "\n"
