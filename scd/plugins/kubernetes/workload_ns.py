from __future__ import annotations

from typing import Any, Dict, Optional

from ...model import (
    DiffItem,
    Health,
    HealthStatus,
    HealthTransition,
    NormalizedObject,
    ObjectRef,
    ReportingRole,
    Severity,
)
from ...plugin import ResourcePlugin, ResourceQuery
from .common import (
    base_object,
    condition_bool,
    condition_reason,
    normalized_conditions,
)


def _meta(obj: Dict[str, Any]) -> Dict[str, Any]:
    return obj.get("metadata", {})


def _spec(obj: Dict[str, Any]) -> Dict[str, Any]:
    return obj.get("spec", {})


def _status(obj: Dict[str, Any]) -> Dict[str, Any]:
    return obj.get("status", {})


def _int(value: Any) -> Optional[int]:
    if value is None or value == "":
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def _cluster_name(obj: Dict[str, Any]) -> Optional[str]:
    labels = _meta(obj).get("labels", {}) or {}
    return (
        labels.get("cluster.x-k8s.io/cluster-name")
        or _spec(obj).get("clusterName")
        or _status(obj).get("clusterName")
    )


def _cluster_root_ref(obj: Dict[str, Any], provider: str, cluster: str) -> Optional[ObjectRef]:
    cluster_name = _cluster_name(obj)
    if not cluster_name:
        return None
    return ObjectRef(
        provider=provider,
        cluster=cluster,
        namespace=_meta(obj).get("namespace"),
        kind="Cluster",
        name=cluster_name,
    )


def _attach_cluster_root(
    item: Optional[NormalizedObject],
    obj: Dict[str, Any],
    *,
    provider: str,
    cluster: str,
) -> Optional[NormalizedObject]:
    if item is None:
        return None
    root_ref = _cluster_root_ref(obj, provider, cluster)
    if root_ref:
        item.root_ref = root_ref
    return item


def _replica_group(data: Optional[Dict[str, Any]]) -> Dict[str, Optional[int]]:
    payload = data or {}
    desired = (
        _int(payload.get("desiredReplicas"))
        if "desiredReplicas" in payload
        else _int(payload.get("replicas"))
    )
    ready = _int(payload.get("readyReplicas"))
    available = _int(payload.get("availableReplicas"))
    updated = _int(payload.get("updatedReplicas"))
    return {
        "desired": desired,
        "ready": ready,
        "available": available,
        "updated": updated,
    }


def _first_false_reason(obj: Dict[str, Any], condition_types: list[str]) -> str:
    for condition_type in condition_types:
        if condition_bool(obj, condition_type) is False:
            return condition_reason(obj, condition_type) or f"{condition_type}=False"
    return ""


def _machine_like_health(obj: Dict[str, Any], *, ready_condition: str = "Ready") -> Health:
    phase = str(_status(obj).get("phase") or "")
    ready = condition_bool(obj, ready_condition)
    available = condition_bool(obj, "Available")
    bootstrap_ready = condition_bool(obj, "BootstrapReady")
    infra_ready = condition_bool(obj, "InfrastructureReady")

    if ready is False or available is False or bootstrap_ready is False or infra_ready is False:
        reason = (
            condition_reason(obj, ready_condition)
            or condition_reason(obj, "Available")
            or condition_reason(obj, "BootstrapReady")
            or condition_reason(obj, "InfrastructureReady")
            or phase
        )
        return Health(HealthStatus.UNHEALTHY, reason=reason)
    if phase.lower() == "failed":
        return Health(HealthStatus.UNHEALTHY, reason=phase)
    if ready is True or available is True:
        return Health(HealthStatus.HEALTHY)
    if phase.lower() in {"running", "provisioned"}:
        return Health(HealthStatus.HEALTHY)
    return Health(HealthStatus.UNKNOWN)


def _cluster_health(obj: Dict[str, Any]) -> Health:
    phase = str(_status(obj).get("phase") or "")
    available = condition_bool(obj, "Available")
    if available is True:
        return Health(HealthStatus.HEALTHY)
    if available is False:
        return Health(
            HealthStatus.UNHEALTHY,
            reason=condition_reason(obj, "Available") or "Available=False",
        )

    hard_false_conditions = [
        "InfrastructureReady",
        "ControlPlaneAvailable",
        "ControlPlaneMachinesReady",
        "WorkerMachinesReady",
    ]
    false_reason = _first_false_reason(obj, hard_false_conditions)
    if false_reason:
        return Health(HealthStatus.UNHEALTHY, reason=false_reason)

    composite_conditions = [
        condition_bool(obj, "InfrastructureReady"),
        condition_bool(obj, "ControlPlaneMachinesReady"),
        condition_bool(obj, "WorkerMachinesReady"),
    ]
    if all(value is True for value in composite_conditions):
        return Health(HealthStatus.HEALTHY)

    control_plane = _replica_group(_status(obj).get("controlPlane"))
    workers = _replica_group(_status(obj).get("workers"))
    cp_desired = control_plane["desired"]
    cp_ready = control_plane["ready"]
    worker_desired = workers["desired"]
    worker_ready = workers["ready"]

    if (
        phase == "Provisioned"
        and cp_desired is not None
        and worker_desired is not None
        and cp_ready == cp_desired
        and worker_ready == worker_desired
    ):
        return Health(HealthStatus.HEALTHY)

    if phase == "Failed":
        return Health(HealthStatus.UNHEALTHY, reason=phase)
    if phase == "Provisioned":
        return Health(HealthStatus.HEALTHY)
    if phase == "Provisioning":
        return Health(HealthStatus.UNKNOWN)
    return Health(HealthStatus.UNKNOWN)


def _cluster_version(obj: Dict[str, Any]) -> Optional[str]:
    spec = _spec(obj)
    topology = spec.get("topology", {}) or {}
    return topology.get("version") or spec.get("version")


def _cluster_class(obj: Dict[str, Any]) -> Optional[str]:
    spec = _spec(obj)
    topology = spec.get("topology", {}) or {}
    return topology.get("class") or spec.get("topology", {}).get("class") or spec.get("clusterClassName")


def _rollout_summary(prefix: str, desired: Optional[int], ready: Optional[int]) -> str:
    if desired is None or ready is None:
        return f"{prefix}: unknown"
    return f"{prefix}: {ready}/{desired} ready"


class WorkloadNSBasePlugin(ResourcePlugin):
    role = ReportingRole.PRIMARY


class VirtualMachinePlugin(WorkloadNSBasePlugin):
    name = "workload_ns.virtualmachines"
    family = "supervisor_vm"
    role = ReportingRole.SUPPORTING
    queries = [
        ResourceQuery(
            "virtualmachines.vmoperator.vmware.com",
            all_namespaces=False,
            optional=True,
        ),
        ResourceQuery("vm", all_namespaces=False, optional=True),
    ]
    semantic_fields = ["class_name", "image_name", "power_state"]

    def normalize(
        self,
        obj: Dict[str, Any],
        *,
        provider: str,
        cluster: str,
        owner_index: Dict[str, NormalizedObject],
    ) -> Optional[NormalizedObject]:
        spec = _spec(obj)
        status = _status(obj)
        power_state = status.get("powerState") or status.get("power_state")
        class_name = (
            spec.get("className")
            or spec.get("class")
            or status.get("className")
        )
        image_name = (
            spec.get("imageName")
            or spec.get("image")
            or status.get("imageName")
        )
        config = {
            "power_state": power_state,
            "class_name": class_name,
            "image_name": image_name,
            "zone": (_meta(obj).get("labels", {}) or {}).get("topology.kubernetes.io/zone"),
            "conditions_summary": normalized_conditions(obj),
            "phase": status.get("phase"),
        }
        health = _machine_like_health(obj)
        if str(power_state or "") not in {"", "PoweredOn"}:
            health = Health(HealthStatus.UNHEALTHY, reason=f"power_state={power_state}")
        item = base_object(
            obj,
            provider=provider,
            cluster=cluster,
            plugin=self.name,
            family=self.family,
            role=self.role,
            config=config,
            health=health,
            owner_index=owner_index,
            kind="VirtualMachine",
        )
        return _attach_cluster_root(item, obj, provider=provider, cluster=cluster)


class CAPIClusterPlugin(WorkloadNSBasePlugin):
    name = "workload_ns.capi_clusters"
    family = "capi_clusters"
    role = ReportingRole.PRIMARY
    queries = [ResourceQuery("clusters.cluster.x-k8s.io", all_namespaces=False, optional=True)]
    semantic_fields = ["cluster_class", "version", "topology_class"]

    def normalize(
        self,
        obj: Dict[str, Any],
        *,
        provider: str,
        cluster: str,
        owner_index: Dict[str, NormalizedObject],
    ) -> Optional[NormalizedObject]:
        status = _status(obj)
        control_plane = _replica_group(status.get("controlPlane"))
        workers = _replica_group(status.get("workers"))
        config = {
            "cluster_class": _cluster_class(obj),
            "topology_class": (_spec(obj).get("topology", {}) or {}).get("class"),
            "version": _cluster_version(obj),
            "phase": status.get("phase"),
            "conditions_summary": normalized_conditions(obj),
            "control_plane": control_plane,
            "workers": workers,
            "condition_states": {
                "available": condition_bool(obj, "Available"),
                "infrastructure_ready": condition_bool(obj, "InfrastructureReady"),
                "control_plane_available": condition_bool(obj, "ControlPlaneAvailable"),
                "control_plane_machines_ready": condition_bool(obj, "ControlPlaneMachinesReady"),
                "worker_machines_ready": condition_bool(obj, "WorkerMachinesReady"),
                "control_plane_machines_up_to_date": condition_bool(obj, "ControlPlaneMachinesUpToDate"),
                "worker_machines_up_to_date": condition_bool(obj, "WorkerMachinesUpToDate"),
                "topology_reconciled": condition_bool(obj, "TopologyReconciled"),
            },
        }
        item = base_object(
            obj,
            provider=provider,
            cluster=cluster,
            plugin=self.name,
            family=self.family,
            role=self.role,
            config=config,
            health=_cluster_health(obj),
            owner_index=owner_index,
            kind="Cluster",
        )
        item.root_ref = item.ref
        return item

    def compare(
        self,
        before: Optional[NormalizedObject],
        after: Optional[NormalizedObject],
    ) -> Optional[DiffItem]:
        item = super().compare(before, after)
        if item is None or before is None or after is None:
            return item

        before_version = before.config.get("version")
        after_version = after.config.get("version")
        if (
            before_version
            and after_version
            and before_version != after_version
            and after.health.status == HealthStatus.HEALTHY
            and item.health_transition != HealthTransition.NEWLY_REGRESSED
        ):
            cp = after.config.get("control_plane", {})
            workers = after.config.get("workers", {})
            item.change_type = "version_upgrade"
            item.severity = Severity.INFO
            item.summary = (
                f"Upgrade detected: {before_version} -> {after_version}; "
                f"{_rollout_summary('ControlPlane', cp.get('desired'), cp.get('ready'))}; "
                f"{_rollout_summary('Workers', workers.get('desired'), workers.get('ready'))}"
            )
        return item


class MachinePlugin(WorkloadNSBasePlugin):
    name = "workload_ns.capi_machines"
    family = "capi_machines"
    role = ReportingRole.SUPPORTING
    queries = [ResourceQuery("machines.cluster.x-k8s.io", all_namespaces=False, optional=True)]
    semantic_fields = ["version"]

    def normalize(
        self,
        obj: Dict[str, Any],
        *,
        provider: str,
        cluster: str,
        owner_index: Dict[str, NormalizedObject],
    ) -> Optional[NormalizedObject]:
        spec = _spec(obj)
        status = _status(obj)
        config = {
            "version": spec.get("version"),
            "phase": status.get("phase"),
            "provider_id": status.get("providerID"),
            "node_ref": (status.get("nodeRef") or {}).get("name"),
            "bootstrap_ready": condition_bool(obj, "BootstrapReady"),
            "infrastructure_ready": condition_bool(obj, "InfrastructureReady"),
            "ready": condition_bool(obj, "Ready"),
            "available": condition_bool(obj, "Available"),
            "failure_reason": status.get("failureReason"),
            "failure_message": status.get("failureMessage"),
            "conditions_summary": normalized_conditions(obj),
            "owner_kind": ((_meta(obj).get("ownerReferences") or [{}])[0]).get("kind"),
            "owner_name": ((_meta(obj).get("ownerReferences") or [{}])[0]).get("name"),
        }
        item = base_object(
            obj,
            provider=provider,
            cluster=cluster,
            plugin=self.name,
            family=self.family,
            role=self.role,
            config=config,
            health=_machine_like_health(obj),
            owner_index=owner_index,
            kind="Machine",
        )
        return _attach_cluster_root(item, obj, provider=provider, cluster=cluster)


class MachineSetPlugin(WorkloadNSBasePlugin):
    name = "workload_ns.capi_machinesets"
    family = "capi_machinesets"
    role = ReportingRole.SUPPORTING
    queries = [ResourceQuery("machinesets.cluster.x-k8s.io", all_namespaces=False, optional=True)]
    semantic_fields = ["replicas.desired", "version"]

    def normalize(
        self,
        obj: Dict[str, Any],
        *,
        provider: str,
        cluster: str,
        owner_index: Dict[str, NormalizedObject],
    ) -> Optional[NormalizedObject]:
        spec = _spec(obj)
        status = _status(obj)
        desired = _int(spec.get("replicas"))
        ready = _int(status.get("readyReplicas"))
        available = _int(status.get("availableReplicas"))
        healthy = (
            desired is not None
            and ready is not None
            and ready >= desired
            and (available is None or available >= desired)
        )
        health = Health(HealthStatus.HEALTHY if healthy else HealthStatus.UNKNOWN)
        if desired is not None and ready is not None and ready < desired:
            health = Health(HealthStatus.UNHEALTHY, reason=f"readyReplicas={ready}/{desired}")
        config = {
            "replicas": {
                "desired": desired,
                "ready": ready,
                "available": available,
                "fully_labeled": _int(status.get("fullyLabeledReplicas")),
            },
            "version": ((spec.get("template") or {}).get("spec") or {}).get("version"),
            "selector": spec.get("selector"),
            "conditions_summary": normalized_conditions(obj),
        }
        item = base_object(
            obj,
            provider=provider,
            cluster=cluster,
            plugin=self.name,
            family=self.family,
            role=self.role,
            config=config,
            health=health,
            owner_index=owner_index,
            kind="MachineSet",
        )
        return _attach_cluster_root(item, obj, provider=provider, cluster=cluster)


class KubeadmControlPlanePlugin(WorkloadNSBasePlugin):
    name = "workload_ns.capi_control_planes"
    family = "capi_control_planes"
    role = ReportingRole.PRIMARY
    queries = [
        ResourceQuery(
            "kubeadmcontrolplanes.controlplane.cluster.x-k8s.io",
            all_namespaces=False,
            optional=True,
        )
    ]
    semantic_fields = ["replicas.desired", "version"]

    def normalize(
        self,
        obj: Dict[str, Any],
        *,
        provider: str,
        cluster: str,
        owner_index: Dict[str, NormalizedObject],
    ) -> Optional[NormalizedObject]:
        spec = _spec(obj)
        status = _status(obj)
        desired = _int(spec.get("replicas"))
        ready = _int(status.get("readyReplicas"))
        updated = _int(status.get("updatedReplicas"))
        unavailable = _int(status.get("unavailableReplicas"))
        available = condition_bool(obj, "Available")

        if available is False:
            health = Health(
                HealthStatus.UNHEALTHY,
                reason=condition_reason(obj, "Available") or "Available=False",
            )
        elif desired is not None and ready is not None and ready == desired and unavailable in (None, 0):
            health = Health(HealthStatus.HEALTHY)
        elif desired is not None and ready is not None and ready < desired:
            health = Health(HealthStatus.UNHEALTHY, reason=f"readyReplicas={ready}/{desired}")
        else:
            health = Health(HealthStatus.UNKNOWN)

        config = {
            "replicas": {
                "desired": desired,
                "ready": ready,
                "updated": updated,
                "unavailable": unavailable,
            },
            "version": spec.get("version"),
            "conditions_summary": normalized_conditions(obj),
            "available": available,
            "initialized": condition_bool(obj, "Initialized"),
        }
        item = base_object(
            obj,
            provider=provider,
            cluster=cluster,
            plugin=self.name,
            family=self.family,
            role=self.role,
            config=config,
            health=health,
            owner_index=owner_index,
            kind="KubeadmControlPlane",
        )
        return _attach_cluster_root(item, obj, provider=provider, cluster=cluster)

    def compare(
        self,
        before: Optional[NormalizedObject],
        after: Optional[NormalizedObject],
    ) -> Optional[DiffItem]:
        item = super().compare(before, after)
        if item is None or before is None or after is None:
            return item

        before_version = before.config.get("version")
        after_version = after.config.get("version")
        if (
            before_version
            and after_version
            and before_version != after_version
            and after.health.status == HealthStatus.HEALTHY
            and item.health_transition != HealthTransition.NEWLY_REGRESSED
        ):
            replicas = after.config.get("replicas", {})
            item.change_type = "version_upgrade"
            item.severity = Severity.INFO
            item.summary = (
                f"Control plane upgrade detected: {before_version} -> {after_version}; "
                f"{_rollout_summary('ControlPlane', replicas.get('desired'), replicas.get('ready'))}"
            )
        return item
