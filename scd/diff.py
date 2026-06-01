from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass, field
from typing import Dict, Iterable, List

from .lifecycle import local_now, parse_timestamp

from pathlib import Path

from .capture import list_captures, load_capture
from .model import (
    CaptureBatchMeta,
    CaptureMeta,
    DiffBatchResult,
    DiffItem,
    DiffResult,
    Health,
    HealthStatus,
    HealthTransition,
    NormalizedObject,
    ObjectRef,
    ReportingRole,
    Severity,
    transition,
)
from .persistence import capture_batch_capture_metas, get_capture_batch, latest_capture_batch_for_label, latest_captures_by_cluster
from .registry import default_plugins


@dataclass
class SupportingImpact:
    evidence: List[str] = field(default_factory=list)
    newly_regressed: bool = False
    recovered: bool = False
    unchanged_unhealthy: bool = False
    failed_jobs: int = 0


def diff_captures(
    from_meta: CaptureMeta,
    from_objects: Iterable[NormalizedObject],
    to_meta: CaptureMeta,
    to_objects: Iterable[NormalizedObject],
) -> DiffResult:
    before = {obj.key(): obj for obj in from_objects}
    after = {obj.key(): obj for obj in to_objects}
    plugins = {p.name: p for p in default_plugins(to_meta.provider)}
    impacts = build_supporting_impacts(before, after)
    items: List[DiffItem] = []
    appendix: List[DiffItem] = []
    ignored_noise = defaultdict(int)

    for key in sorted(set(before) | set(after)):
        old = before.get(key)
        new = after.get(key)
        obj = new or old
        assert obj is not None

        if obj.role == ReportingRole.IGNORED_BY_DEFAULT:
            ignored_noise[obj.family] += 1
            continue
        if obj.role == ReportingRole.SUPPORTING:
            ignored_noise[obj.family] += 1
            continue

        plugin = plugins.get(obj.plugin)
        if not plugin:
            continue
        item = plugin.compare(old, new)
        impact = impacts.get(key)

        if item is None and impact and (impact.newly_regressed or impact.recovered):
            item = build_supporting_only_item(old, new, impact)
        if item is None:
            continue

        if impact:
            item.supporting_evidence.extend(impact.evidence)
        if item.health_transition == HealthTransition.UNCHANGED_UNHEALTHY:
            item.severity = Severity.INFO
            item.suppressed = True
            appendix.append(item)
        else:
            items.append(item)

    result = DiffResult(
        from_capture=from_meta,
        to_capture=to_meta,
        items=items,
        appendix=appendix,
        ignored_noise=dict(ignored_noise),
    )
    summarize_expected_upgrade_noise(result=result, before=before, after=after)
    return result


def diff_all_captures(
    *,
    out_dir,
    foundation: str,
    provider: str,
    from_label: str,
    to_label: str,
    db_path: Path | None = None,
    capture_load_strategy: str = "db-first",
) -> DiffBatchResult:
    if db_path and db_path.exists():
        from_batch = latest_capture_batch_for_label(
            db_path=db_path,
            foundation=foundation,
            provider=provider,
            label=from_label,
        )
        to_batch = latest_capture_batch_for_label(
            db_path=db_path,
            foundation=foundation,
            provider=provider,
            label=to_label,
        )
        if from_batch and to_batch:
            result = diff_capture_batches(
                out_dir=out_dir,
                from_batch_id=from_batch.capture_batch_id,
                to_batch_id=to_batch.capture_batch_id,
                db_path=db_path,
                capture_load_strategy=capture_load_strategy,
            )
            result.selection_source = "db"
            result.selection_reason = "db:latest_batches_by_label"
            return result

    selection_source = "artifacts"
    selection_reason = "artifacts:db_missing"
    from_index: Dict[str, CaptureMeta]
    to_index: Dict[str, CaptureMeta]
    if db_path and db_path.exists():
        from_metas = latest_captures_by_cluster(
            db_path=db_path,
            foundation=foundation,
            provider=provider,
            label=from_label,
        )
        to_metas = latest_captures_by_cluster(
            db_path=db_path,
            foundation=foundation,
            provider=provider,
            label=to_label,
        )
        if from_metas and to_metas:
            from_index = {meta.cluster: meta for meta in from_metas}
            to_index = {meta.cluster: meta for meta in to_metas}
            selection_source = "db"
            selection_reason = "db"
        else:
            captures = [
                meta
                for meta in list_captures(out_dir)
                if meta.foundation == foundation and meta.provider == provider and meta.label in {from_label, to_label}
            ]
            from_index = latest_capture_by_cluster(captures, from_label)
            to_index = latest_capture_by_cluster(captures, to_label)
            selection_reason = "artifacts:no_matching_db_captures"
    else:
        captures = [
            meta
            for meta in list_captures(out_dir)
            if meta.foundation == foundation and meta.provider == provider and meta.label in {from_label, to_label}
        ]
        from_index = latest_capture_by_cluster(captures, from_label)
        to_index = latest_capture_by_cluster(captures, to_label)
    matched_clusters = sorted(set(from_index) & set(to_index))
    matched_results: List[DiffResult] = []
    for cluster in matched_clusters:
        load_db_path = db_path if selection_source == "db" else None
        from_meta, from_objects = load_capture(
            out_dir,
            from_index[cluster].capture_id,
            db_path=load_db_path,
            strategy=capture_load_strategy if selection_source == "db" else "artifact-only",
        )
        to_meta, to_objects = load_capture(
            out_dir,
            to_index[cluster].capture_id,
            db_path=load_db_path,
            strategy=capture_load_strategy if selection_source == "db" else "artifact-only",
        )
        matched_results.append(diff_captures(from_meta, from_objects, to_meta, to_objects))
    unmatched_from = [from_index[cluster] for cluster in sorted(set(from_index) - set(to_index))]
    unmatched_to = [to_index[cluster] for cluster in sorted(set(to_index) - set(from_index))]
    return DiffBatchResult(
        foundation=foundation,
        provider=provider,
        domain=matched_results[0].to_capture.domain if matched_results else None,
        from_capture_batch_id=None,
        to_capture_batch_id=None,
        from_batch_created_at=None,
        to_batch_created_at=None,
        selection_source=selection_source,
        selection_reason=selection_reason,
        from_label=from_label,
        to_label=to_label,
        matched=matched_results,
        unmatched_from=unmatched_from,
        unmatched_to=unmatched_to,
    )


def diff_capture_batches(
    *,
    out_dir,
    from_batch_id: int,
    to_batch_id: int,
    db_path: Path,
    capture_load_strategy: str = "db-first",
) -> DiffBatchResult:
    from_batch = get_capture_batch(db_path, from_batch_id)
    to_batch = get_capture_batch(db_path, to_batch_id)

    from_index = {meta.cluster: meta for meta in capture_batch_capture_metas(db_path=db_path, capture_batch_id=from_batch_id)}
    to_index = {meta.cluster: meta for meta in capture_batch_capture_metas(db_path=db_path, capture_batch_id=to_batch_id)}

    matched_clusters = sorted(set(from_index) & set(to_index))
    matched_results: List[DiffResult] = []
    for cluster in matched_clusters:
        from_meta, from_objects = load_capture(
            out_dir,
            from_index[cluster].capture_id,
            db_path=db_path,
            strategy=capture_load_strategy,
        )
        to_meta, to_objects = load_capture(
            out_dir,
            to_index[cluster].capture_id,
            db_path=db_path,
            strategy=capture_load_strategy,
        )
        matched_results.append(diff_captures(from_meta, from_objects, to_meta, to_objects))

    unmatched_from = [from_index[cluster] for cluster in sorted(set(from_index) - set(to_index))]
    unmatched_to = [to_index[cluster] for cluster in sorted(set(to_index) - set(from_index))]
    return DiffBatchResult(
        foundation=to_batch.foundation,
        provider=to_batch.provider,
        domain=to_batch.domain or from_batch.domain,
        from_capture_batch_id=from_batch.capture_batch_id,
        to_capture_batch_id=to_batch.capture_batch_id,
        from_batch_created_at=from_batch.created_at,
        to_batch_created_at=to_batch.created_at,
        selection_source="db",
        selection_reason="db:batch_ids",
        from_label=from_batch.label or "<no-label>",
        to_label=to_batch.label or "<no-label>",
        matched=matched_results,
        unmatched_from=unmatched_from,
        unmatched_to=unmatched_to,
    )


def summarize_expected_upgrade_noise(
    *,
    result: DiffResult,
    before: Dict[str, NormalizedObject],
    after: Dict[str, NormalizedObject],
) -> None:
    if result.to_capture.provider != "kubernetes-workload":
        return

    removed_nodes = [
        item for item in result.items
        if item.family == "nodes"
        and item.change_type == "removed"
        and (item.health_before and item.health_before.status == HealthStatus.HEALTHY)
    ]
    created_nodes = [
        item for item in result.items
        if item.family == "nodes"
        and item.change_type == "created"
        and (item.health_after and item.health_after.status == HealthStatus.HEALTHY)
    ]
    if not removed_nodes or not created_nodes:
        return

    for item in removed_nodes + created_nodes:
        if item in result.items:
            result.items.remove(item)
            result.ignored_noise["nodes"] = result.ignored_noise.get("nodes", 0) + 1

    new_node_names = [item.ref.name for item in created_nodes]
    evidence = (
        [f"removed node {item.ref.name}" for item in removed_nodes[:5]]
        + [f"created node {name}" for name in new_node_names[:5]]
    )
    if len(removed_nodes) + len(created_nodes) > len(evidence):
        evidence.append(f"... and {len(removed_nodes) + len(created_nodes) - len(evidence)} more node changes")

    result.items.insert(
        0,
        DiffItem(
            ref=ObjectRef(
                provider=result.to_capture.provider,
                cluster=result.to_capture.cluster,
                namespace=None,
                kind="Cluster",
                name=result.to_capture.cluster,
            ),
            family="nodes",
            role="primary",
            change_type="rollout_churn",
            severity=Severity.INFO,
            health_transition=HealthTransition.UNKNOWN,
            summary=(
                f"Node replacement detected: {len(removed_nodes)} old Nodes removed, "
                f"{len(created_nodes)} new Nodes created, all new Nodes KubeletReady"
            ),
            supporting_evidence=evidence,
        ),
    )


def build_supporting_impacts(
    before: Dict[str, NormalizedObject],
    after: Dict[str, NormalizedObject],
) -> Dict[str, SupportingImpact]:
    impacts: Dict[str, SupportingImpact] = defaultdict(SupportingImpact)
    for key in sorted(set(before) | set(after)):
        old = before.get(key)
        new = after.get(key)
        obj = new or old
        assert obj is not None
        if obj.role != ReportingRole.SUPPORTING:
            continue

        root_key = obj.root_key()
        impact = impacts[root_key]
        if old and new:
            health_transition = transition(effective_health(old), effective_health(new))
            if health_transition == HealthTransition.NEWLY_REGRESSED:
                impact.newly_regressed = True
                if obj.family == "jobs":
                    impact.failed_jobs += 1
                    impact.evidence.append(f"Job/{obj.ref.name} failed")
                else:
                    impact.evidence.append(
                        f"{obj.ref.kind}/{obj.ref.name} became unhealthy: {effective_health(new).reason or effective_health(new).status.value}"
                    )
            elif health_transition == HealthTransition.RECOVERED:
                impact.recovered = True
                impact.evidence.append(f"{obj.ref.kind}/{obj.ref.name} recovered")
            elif health_transition == HealthTransition.UNCHANGED_UNHEALTHY:
                impact.unchanged_unhealthy = True
            elif old.config != new.config and obj.family == "endpoints":
                before_count = old.config.get("ready_endpoint_count")
                after_count = new.config.get("ready_endpoint_count")
                if before_count != after_count:
                    impact.evidence.append(
                        f"{obj.ref.kind}/{obj.ref.name} ready endpoints changed {before_count} -> {after_count}"
                    )
                    if before_count and not after_count:
                        impact.newly_regressed = True
        elif new:
            if effective_health(new).status == HealthStatus.UNHEALTHY:
                impact.newly_regressed = True
                if new.family == "jobs":
                    impact.failed_jobs += 1
                    impact.evidence.append(f"Job/{new.ref.name} failed")
                else:
                    impact.evidence.append(
                        f"{new.ref.kind}/{new.ref.name} appeared unhealthy: {effective_health(new).reason}"
                    )
        elif old:
            impact.evidence.append(f"{old.ref.kind}/{old.ref.name} disappeared")
    return impacts


def build_supporting_only_item(
    before: NormalizedObject | None,
    after: NormalizedObject | None,
    impact: SupportingImpact,
) -> DiffItem:
    obj = after or before
    assert obj is not None
    health_before = before.health if before else None
    health_after = after.health if after else None
    transition_state = HealthTransition.UNKNOWN
    severity = Severity.WARNING
    summary = f"{obj.ref.display()} supporting evidence changed"
    if impact.newly_regressed:
        transition_state = HealthTransition.NEWLY_REGRESSED
        severity = Severity.WARNING
        if obj.family == "cronjobs" and impact.failed_jobs:
            summary = f"{obj.ref.display()} degraded: {impact.failed_jobs} new failed jobs detected"
        elif obj.family == "services":
            summary = f"{obj.ref.display()} had no ready backends after maintenance"
        else:
            summary = f"{obj.ref.display()} supporting dependency became unhealthy"
    elif impact.recovered:
        transition_state = HealthTransition.RECOVERED
        severity = Severity.INFO
        summary = f"{obj.ref.display()} supporting health recovered"
    return DiffItem(
        ref=obj.ref,
        family=obj.family,
        change_type="supporting_health_changed",
        severity=severity,
        health_transition=transition_state,
        summary=summary,
        health_before=health_before,
        health_after=health_after,
    )


def effective_health(obj: NormalizedObject) -> Health:
    if obj.family == "pods" and obj.config.get("phase") == "Succeeded":
        return Health(HealthStatus.HEALTHY, obj.health.reason, obj.health.evidence)
    return obj.health


def latest_capture_by_cluster(captures: List[CaptureMeta], label: str) -> Dict[str, CaptureMeta]:
    now = local_now()
    candidates = [meta for meta in captures if meta.label == label]
    filtered = [meta for meta in candidates if not meta.expires_at or parse_timestamp(meta.expires_at) > now]
    if not filtered:
        filtered = candidates
    latest: Dict[str, CaptureMeta] = {}
    for meta in filtered:
        current = latest.get(meta.cluster)
        if current is None or parse_timestamp(meta.timestamp) > parse_timestamp(current.timestamp):
            latest[meta.cluster] = meta
    return latest
