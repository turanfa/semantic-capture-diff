from __future__ import annotations

from typing import Any, Dict, Optional

from ...model import DiffItem, FieldChange, Health, HealthStatus, HealthTransition, NormalizedObject, ReportingRole, Severity
from ...plugin import ResourcePlugin, ResourceQuery
from .common import base_object, condition_reason, condition_status, parse_cpu, parse_memory_bytes, ready_health


class NodePlugin(ResourcePlugin):
    name = "kubernetes.nodes"
    family = "nodes"
    role = ReportingRole.PRIMARY
    queries = [ResourceQuery("nodes", namespaced=False)]
    semantic_fields = ["ready", "roles", "labels", "kubelet_version"]

    def normalize(self, obj: Dict[str, Any], *, provider: str, cluster: str, owner_index: Dict[str, NormalizedObject]) -> Optional[NormalizedObject]:
        labels = obj.get("metadata", {}).get("labels", {})
        roles = sorted(k.replace("node-role.kubernetes.io/", "") for k in labels if k.startswith("node-role.kubernetes.io/"))
        ready = condition_status(obj, "Ready") == "True"
        config = {
            "ready": ready,
            "roles": roles,
            "labels": labels,
            "kubelet_version": obj.get("status", {}).get("nodeInfo", {}).get("kubeletVersion"),
            "capacity": obj.get("status", {}).get("capacity", {}),
            "allocatable": obj.get("status", {}).get("allocatable", {}),
        }
        return base_object(
            obj,
            provider=provider,
            cluster=cluster,
            plugin=self.name,
            family=self.family,
            role=self.role,
            config=config,
            health=ready_health(ready, condition_reason(obj, "Ready")),
            owner_index=owner_index,
        )

    def compare(
        self,
        before: Optional[NormalizedObject],
        after: Optional[NormalizedObject],
    ) -> Optional[DiffItem]:
        item = super().compare(before, after)
        if before is None or after is None:
            return item
        capacity_changes = significant_node_resource_changes(before, after)
        if item is None and not capacity_changes:
            return None
        if item is None:
            item = DiffItem(
                ref=after.ref,
                family=after.family,
                change_type="changed",
                severity=Severity.WARNING,
                health_transition=HealthTransition.UNCHANGED_HEALTHY,
                summary=f"{after.ref.display()} capacity changed significantly",
                health_before=before.health,
                health_after=after.health,
            )
        if capacity_changes:
            item.config_changes.extend(capacity_changes)
            if item.severity == Severity.INFO:
                item.severity = Severity.WARNING
        return item


class NamespacePlugin(ResourcePlugin):
    name = "kubernetes.namespaces"
    family = "namespaces"
    role = ReportingRole.PRIMARY
    queries = [ResourceQuery("namespaces", namespaced=False)]
    semantic_fields = ["phase", "labels"]

    def normalize(self, obj: Dict[str, Any], *, provider: str, cluster: str, owner_index: Dict[str, NormalizedObject]) -> Optional[NormalizedObject]:
        phase = obj.get("status", {}).get("phase")
        config = {"phase": phase, "labels": obj.get("metadata", {}).get("labels", {})}
        return base_object(
            obj,
            provider=provider,
            cluster=cluster,
            plugin=self.name,
            family=self.family,
            role=self.role,
            config=config,
            health=Health(HealthStatus.HEALTHY if phase == "Active" else HealthStatus.UNHEALTHY, phase or ""),
            owner_index=owner_index,
        )


class PodPlugin(ResourcePlugin):
    name = "kubernetes.pods"
    family = "pods"
    role = ReportingRole.SUPPORTING
    queries = [ResourceQuery("pods")]
    semantic_fields = ["phase", "ready", "restart_count", "waiting_reasons"]

    def normalize(self, obj: Dict[str, Any], *, provider: str, cluster: str, owner_index: Dict[str, NormalizedObject]) -> Optional[NormalizedObject]:
        status = obj.get("status", {})
        phase = status.get("phase")
        containers = status.get("containerStatuses", []) or []
        if phase == "Succeeded":
            ready = True
        else:
            ready = all(c.get("ready") for c in containers) if containers else False
        waiting = [
            c.get("state", {}).get("waiting", {}).get("reason")
            for c in containers
            if c.get("state", {}).get("waiting", {}).get("reason")
        ]
        restarts = sum(int(c.get("restartCount", 0)) for c in containers)
        unhealthy = phase not in ("Running", "Succeeded") or bool(waiting) or not ready
        config = {
            "phase": phase,
            "ready": ready,
            "restart_count": restarts,
            "waiting_reasons": sorted(set(waiting)),
            "node": spec_node(obj),
        }
        reason = ", ".join(sorted(set(waiting))) or phase or ""
        return base_object(
            obj,
            provider=provider,
            cluster=cluster,
            plugin=self.name,
            family=self.family,
            role=self.role,
            config=config,
            health=Health(HealthStatus.UNHEALTHY if unhealthy else HealthStatus.HEALTHY, reason),
            owner_index=owner_index,
        )


def spec_node(obj: Dict[str, Any]) -> Optional[str]:
    return obj.get("spec", {}).get("nodeName")


def significant_node_resource_changes(before: NormalizedObject, after: NormalizedObject) -> list[FieldChange]:
    changes: list[FieldChange] = []
    for field in ("capacity", "allocatable"):
        old_values = before.config.get(field, {})
        new_values = after.config.get(field, {})
        cpu_change = significant_cpu_change(old_values.get("cpu"), new_values.get("cpu"))
        if cpu_change:
            changes.append(FieldChange(field=f"{field}.cpu", before=old_values.get("cpu"), after=new_values.get("cpu")))
        mem_change = significant_memory_change(old_values.get("memory"), new_values.get("memory"))
        if mem_change:
            changes.append(FieldChange(field=f"{field}.memory", before=old_values.get("memory"), after=new_values.get("memory")))
    return changes


def significant_cpu_change(before: Any, after: Any) -> bool:
    old = parse_cpu(before)
    new = parse_cpu(after)
    if old is None or new is None or old == 0:
        return old != new
    return abs(new - old) / old > 0.05


def significant_memory_change(before: Any, after: Any) -> bool:
    old = parse_memory_bytes(before)
    new = parse_memory_bytes(after)
    if old is None or new is None or old == 0:
        return old != new
    diff = abs(new - old)
    return (diff / old > 0.05) or (diff > 10 * 1024**3)
