from __future__ import annotations

from typing import Any, Dict, Optional

from ...model import DiffItem, Health, HealthStatus, HealthTransition, NormalizedObject, ReportingRole, Severity
from ...plugin import ResourcePlugin, ResourceQuery
from .common import base_object, condition_reason, condition_status, images_from_template, ready_health

SYSTEM_UPGRADE_NAMESPACES = {
    "kube-system",
    "tkg-system",
    "vmware-system-tkg",
    "vmware-system-antrea",
    "vmware-system-auth",
    "secretgen-controller",
}


def is_system_upgrade_namespace(namespace: str | None) -> bool:
    return (namespace or "") in SYSTEM_UPGRADE_NAMESPACES


def extract_version_hint(images: list[str]) -> str:
    if not images:
        return ""
    image = images[0]
    if "@sha256:" in image:
        return image.split("@sha256:", 1)[1][:12]
    if ":" in image:
        return image.rsplit(":", 1)[1]
    return image


class WorkloadPlugin(ResourcePlugin):
    role = ReportingRole.PRIMARY
    semantic_fields = [
        "replicas.desired",
        "replicas.ready",
        "strategy",
        "selector",
        "images",
        "pod_template_labels",
        "service_account",
    ]

    def normalize(self, obj: Dict[str, Any], *, provider: str, cluster: str, owner_index: Dict[str, NormalizedObject]) -> Optional[NormalizedObject]:
        spec = obj.get("spec", {})
        status = obj.get("status", {})
        desired = spec.get("replicas", 1)
        ready = status.get("readyReplicas", 0)
        unavailable = status.get("unavailableReplicas", 0)
        progressing = condition_status(obj, "Progressing")
        available = condition_status(obj, "Available")
        healthy = ready >= desired and unavailable in (0, None)
        if obj.get("kind") == "DaemonSet":
            desired = status.get("desiredNumberScheduled", 0)
            ready = status.get("numberReady", 0)
            healthy = desired == ready and status.get("numberUnavailable", 0) == 0
        reason = condition_reason(obj, "Available") or condition_reason(obj, "Progressing")
        config = {
            "replicas": {"desired": desired, "ready": ready, "unavailable": unavailable},
            "strategy": spec.get("strategy") or spec.get("updateStrategy"),
            "selector": spec.get("selector"),
            "images": images_from_template(spec),
            "pod_template_labels": spec.get("template", {}).get("metadata", {}).get("labels", {}),
            "service_account": spec.get("template", {}).get("spec", {}).get("serviceAccountName"),
            "conditions": {"available": available, "progressing": progressing},
        }
        return base_object(
            obj,
            provider=provider,
            cluster=cluster,
            plugin=self.name,
            family=self.family,
            role=self.role,
            config=config,
            health=ready_health(healthy, reason),
            owner_index=owner_index,
        )

    def compare(
        self,
        before: Optional[NormalizedObject],
        after: Optional[NormalizedObject],
    ) -> Optional[DiffItem]:
        item = super().compare(before, after)
        if item is None or before is None or after is None:
            return item
        if (
            is_system_upgrade_namespace(after.ref.namespace)
            and item.health_transition == HealthTransition.UNCHANGED_HEALTHY
            and before.health.status == HealthStatus.HEALTHY
            and after.health.status == HealthStatus.HEALTHY
        ):
            changed_fields = {change.field for change in item.config_changes}
            allowed_fields = {
                "images",
                "replicas.ready",
                "service_account",
                "pod_template_labels",
            }
            if changed_fields and changed_fields.issubset(allowed_fields):
                before_images = before.config.get("images", [])
                after_images = after.config.get("images", [])
                if before_images != after_images:
                    item.severity = Severity.INFO
                    item.change_type = "system_component_upgrade"
                    item.summary = (
                        f"{after.ref.display()} system component upgrade: "
                        f"{extract_version_hint(before_images)} -> {extract_version_hint(after_images)}"
                    )
        return item


class DeploymentPlugin(WorkloadPlugin):
    name = "kubernetes.deployments"
    family = "deployments"
    queries = [ResourceQuery("deployments.apps")]


class StatefulSetPlugin(WorkloadPlugin):
    name = "kubernetes.statefulsets"
    family = "statefulsets"
    queries = [ResourceQuery("statefulsets.apps")]


class DaemonSetPlugin(WorkloadPlugin):
    name = "kubernetes.daemonsets"
    family = "daemonsets"
    queries = [ResourceQuery("daemonsets.apps")]


class JobPlugin(ResourcePlugin):
    name = "kubernetes.jobs"
    family = "jobs"
    role = ReportingRole.PRIMARY
    queries = [ResourceQuery("jobs.batch")]
    semantic_fields = ["parallelism", "completions", "backoff_limit", "succeeded", "failed"]

    def normalize(self, obj: Dict[str, Any], *, provider: str, cluster: str, owner_index: Dict[str, NormalizedObject]) -> Optional[NormalizedObject]:
        spec = obj.get("spec", {})
        status = obj.get("status", {})
        failed = status.get("failed", 0)
        desired = spec.get("completions", 1)
        succeeded = status.get("succeeded", 0)
        healthy = failed == 0 and succeeded >= desired
        config = {
            "parallelism": spec.get("parallelism"),
            "completions": desired,
            "backoff_limit": spec.get("backoffLimit"),
            "succeeded": succeeded,
            "failed": failed,
        }
        item = base_object(
            obj,
            provider=provider,
            cluster=cluster,
            plugin=self.name,
            family=self.family,
            role=self.role,
            config=config,
            health=ready_health(healthy, "job failed" if failed else ""),
            owner_index=owner_index,
        )
        if item.root_ref and item.root_ref.kind == "CronJob":
            item.role = ReportingRole.SUPPORTING
        return item


class CronJobPlugin(ResourcePlugin):
    name = "kubernetes.cronjobs"
    family = "cronjobs"
    role = ReportingRole.PRIMARY
    queries = [ResourceQuery("cronjobs.batch")]
    semantic_fields = ["schedule", "suspend", "concurrency_policy", "job_template"]

    def normalize(self, obj: Dict[str, Any], *, provider: str, cluster: str, owner_index: Dict[str, NormalizedObject]) -> Optional[NormalizedObject]:
        spec = obj.get("spec", {})
        config = {
            "schedule": spec.get("schedule"),
            "suspend": spec.get("suspend", False),
            "concurrency_policy": spec.get("concurrencyPolicy"),
            "job_template": {
                "images": images_from_template(spec.get("jobTemplate", {}).get("spec", {})),
                "parallelism": spec.get("jobTemplate", {}).get("spec", {}).get("parallelism"),
                "containers": spec.get("jobTemplate", {}).get("spec", {}).get("template", {}).get("spec", {}).get("containers", []),
                "init_containers": spec.get("jobTemplate", {}).get("spec", {}).get("template", {}).get("spec", {}).get("initContainers", []),
            },
        }
        return base_object(
            obj,
            provider=provider,
            cluster=cluster,
            plugin=self.name,
            family=self.family,
            role=self.role,
            config=config,
            health=Health(HealthStatus.HEALTHY),
            owner_index=owner_index,
        )

    def compare(
        self,
        before: Optional[NormalizedObject],
        after: Optional[NormalizedObject],
    ) -> Optional[DiffItem]:
        item = super().compare(before, after)
        if item and item.severity == Severity.WARNING and item.change_type == "changed":
            item.severity = Severity.WARNING
            item.summary = f"{item.ref.display()} spec changed"
        return item


class ReplicaSetPlugin(WorkloadPlugin):
    name = "kubernetes.replicasets"
    family = "replicasets"
    role = ReportingRole.SUPPORTING
    queries = [ResourceQuery("replicasets.apps")]
