from __future__ import annotations

from typing import Any, Dict, Optional

from ...model import Health, HealthStatus, NormalizedObject, ReportingRole
from ...plugin import ResourcePlugin, ResourceQuery
from .common import base_object


class PVCPlugin(ResourcePlugin):
    name = "kubernetes.pvc"
    family = "storage"
    role = ReportingRole.PRIMARY
    queries = [ResourceQuery("persistentvolumeclaims")]
    semantic_fields = ["phase", "storage_class", "volume_name", "access_modes", "requested_storage"]

    def normalize(self, obj: Dict[str, Any], *, provider: str, cluster: str, owner_index: Dict[str, NormalizedObject]) -> Optional[NormalizedObject]:
        spec = obj.get("spec", {})
        phase = obj.get("status", {}).get("phase")
        config = {
            "phase": phase,
            "storage_class": spec.get("storageClassName"),
            "volume_name": spec.get("volumeName"),
            "access_modes": spec.get("accessModes", []),
            "requested_storage": spec.get("resources", {}).get("requests", {}).get("storage"),
        }
        return base_object(
            obj,
            provider=provider,
            cluster=cluster,
            plugin=self.name,
            family=self.family,
            role=self.role,
            config=config,
            health=Health(HealthStatus.HEALTHY if phase == "Bound" else HealthStatus.UNHEALTHY, phase or ""),
            owner_index=owner_index,
        )


class PVPlugin(ResourcePlugin):
    name = "kubernetes.pv"
    family = "storage"
    role = ReportingRole.PRIMARY
    queries = [ResourceQuery("persistentvolumes", namespaced=False)]
    semantic_fields = ["phase", "storage_class", "capacity", "claim_ref", "reclaim_policy"]

    def normalize(self, obj: Dict[str, Any], *, provider: str, cluster: str, owner_index: Dict[str, NormalizedObject]) -> Optional[NormalizedObject]:
        spec = obj.get("spec", {})
        phase = obj.get("status", {}).get("phase")
        config = {
            "phase": phase,
            "storage_class": spec.get("storageClassName"),
            "capacity": spec.get("capacity", {}),
            "claim_ref": spec.get("claimRef"),
            "reclaim_policy": spec.get("persistentVolumeReclaimPolicy"),
        }
        return base_object(
            obj,
            provider=provider,
            cluster=cluster,
            plugin=self.name,
            family=self.family,
            role=self.role,
            config=config,
            health=Health(HealthStatus.HEALTHY if phase == "Bound" else HealthStatus.UNKNOWN, phase or ""),
            owner_index=owner_index,
        )


class PDBPlugin(ResourcePlugin):
    name = "kubernetes.pdb"
    family = "pdb"
    role = ReportingRole.PRIMARY
    queries = [ResourceQuery("poddisruptionbudgets.policy")]
    semantic_fields = ["min_available", "max_unavailable", "selector", "disruptions_allowed"]

    def normalize(self, obj: Dict[str, Any], *, provider: str, cluster: str, owner_index: Dict[str, NormalizedObject]) -> Optional[NormalizedObject]:
        spec = obj.get("spec", {})
        status = obj.get("status", {})
        allowed = status.get("disruptionsAllowed", 0)
        config = {
            "min_available": spec.get("minAvailable"),
            "max_unavailable": spec.get("maxUnavailable"),
            "selector": spec.get("selector"),
            "disruptions_allowed": allowed,
        }
        return base_object(
            obj,
            provider=provider,
            cluster=cluster,
            plugin=self.name,
            family=self.family,
            role=self.role,
            config=config,
            health=Health(HealthStatus.HEALTHY if allowed > 0 else HealthStatus.UNKNOWN, "no disruptions currently allowed" if allowed == 0 else ""),
            owner_index=owner_index,
        )
