from __future__ import annotations

from typing import Any, Dict, Optional

from ...model import DiffItem, Health, HealthStatus, HealthTransition, NormalizedObject, ObjectRef, ReportingRole, Severity
from ...plugin import ResourcePlugin, ResourceQuery
from .common import base_object


class ServicePlugin(ResourcePlugin):
    name = "kubernetes.services"
    family = "services"
    role = ReportingRole.PRIMARY
    queries = [ResourceQuery("services")]
    semantic_fields = ["type", "selector", "ports", "cluster_ips", "load_balancer"]

    def normalize(self, obj: Dict[str, Any], *, provider: str, cluster: str, owner_index: Dict[str, NormalizedObject]) -> Optional[NormalizedObject]:
        spec = obj.get("spec", {})
        status = obj.get("status", {})
        config = {
            "type": spec.get("type"),
            "selector": spec.get("selector", {}),
            "ports": [
                {
                    "name": p.get("name"),
                    "port": p.get("port"),
                    "targetPort": p.get("targetPort"),
                    "protocol": p.get("protocol"),
                }
                for p in spec.get("ports", []) or []
            ],
            "cluster_ips": spec.get("clusterIPs") or [spec.get("clusterIP")],
            "load_balancer": status.get("loadBalancer", {}).get("ingress", []),
        }
        item = base_object(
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
        return item

    def compare(
        self,
        before: Optional[NormalizedObject],
        after: Optional[NormalizedObject],
    ) -> Optional[DiffItem]:
        item = super().compare(before, after)
        if item is None or before is None or after is None:
            return item
        if (
            item.health_transition == HealthTransition.UNCHANGED_HEALTHY
            and before.health.status == HealthStatus.HEALTHY
            and after.health.status == HealthStatus.HEALTHY
        ):
            changed_fields = {change.field for change in item.config_changes}
            if "load_balancer" in changed_fields:
                item.severity = Severity.CRITICAL
                item.change_type = "external_address_changed"
                item.summary = f"{after.ref.display()} external address changed after maintenance"
            elif changed_fields and changed_fields.issubset({"cluster_ips"}):
                item.severity = Severity.INFO
                item.change_type = "service_address_changed"
                item.summary = f"{after.ref.display()} service address updated"
        return item


class IngressPlugin(ResourcePlugin):
    name = "kubernetes.ingresses"
    family = "ingress"
    role = ReportingRole.PRIMARY
    queries = [
        ResourceQuery("ingresses.networking.k8s.io", optional=True),
        ResourceQuery("httpproxies.projectcontour.io", optional=True),
        ResourceQuery("gateways.gateway.networking.k8s.io", optional=True),
        ResourceQuery("httproutes.gateway.networking.k8s.io", optional=True),
    ]
    semantic_fields = ["rules", "tls", "addresses"]

    def normalize(self, obj: Dict[str, Any], *, provider: str, cluster: str, owner_index: Dict[str, NormalizedObject]) -> Optional[NormalizedObject]:
        spec = obj.get("spec", {})
        status = obj.get("status", {})
        config = {
            "rules": spec.get("rules") or spec.get("routes") or spec.get("listeners"),
            "tls": spec.get("tls"),
            "addresses": status.get("loadBalancer", {}).get("ingress") or status.get("addresses"),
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
        if item is None or before is None or after is None:
            return item
        changed_fields = {change.field for change in item.config_changes}
        if (
            item.health_transition == HealthTransition.UNCHANGED_HEALTHY
            and before.health.status == HealthStatus.HEALTHY
            and after.health.status == HealthStatus.HEALTHY
        ):
            if "addresses" in changed_fields:
                item.severity = Severity.CRITICAL
                item.change_type = "external_address_changed"
                item.summary = f"{after.ref.display()} external address changed after maintenance"
            elif changed_fields and changed_fields.issubset({"rules", "tls"}):
                item.severity = Severity.WARNING
                item.change_type = "routing_changed"
                item.summary = f"{after.ref.display()} routing configuration changed"
        return item


class EndpointSlicePlugin(ResourcePlugin):
    name = "kubernetes.endpointslices"
    family = "endpoints"
    role = ReportingRole.SUPPORTING
    queries = [ResourceQuery("endpointslices.discovery.k8s.io", optional=True), ResourceQuery("endpoints", optional=True)]
    semantic_fields = ["ready_endpoint_count", "addresses"]

    def normalize(self, obj: Dict[str, Any], *, provider: str, cluster: str, owner_index: Dict[str, NormalizedObject]) -> Optional[NormalizedObject]:
        endpoints = obj.get("endpoints", []) or []
        ready = 0
        addresses = []
        if obj.get("kind") == "EndpointSlice":
            for ep in endpoints:
                is_ready = ep.get("conditions", {}).get("ready", True)
                if is_ready:
                    ready += len(ep.get("addresses", []) or [])
                addresses.extend(ep.get("addresses", []) or [])
        else:
            for subset in obj.get("subsets", []) or []:
                ready += len(subset.get("addresses", []) or [])
                addresses.extend(a.get("ip") for a in subset.get("addresses", []) or [] if a.get("ip"))
        config = {"ready_endpoint_count": ready, "addresses": sorted(addresses)}
        item = base_object(
            obj,
            provider=provider,
            cluster=cluster,
            plugin=self.name,
            family=self.family,
            role=self.role,
            config=config,
            health=Health(HealthStatus.HEALTHY if ready > 0 else HealthStatus.UNHEALTHY, "no ready endpoints" if ready == 0 else ""),
            owner_index=owner_index,
        )
        service_name = obj.get("metadata", {}).get("labels", {}).get("kubernetes.io/service-name")
        if not service_name and obj.get("kind") == "Endpoints":
            service_name = obj.get("metadata", {}).get("name")
        if service_name:
            item.root_ref = ObjectRef(provider, cluster, obj.get("metadata", {}).get("namespace"), "Service", service_name)
        return item

    def compare(
        self,
        before: Optional[NormalizedObject],
        after: Optional[NormalizedObject],
    ) -> Optional[DiffItem]:
        item = super().compare(before, after)
        if item is None or before is None or after is None:
            return item
        if (
            item.health_transition == HealthTransition.UNCHANGED_HEALTHY
            and before.health.status == HealthStatus.HEALTHY
            and after.health.status == HealthStatus.HEALTHY
        ):
            changed_fields = {change.field for change in item.config_changes}
            if changed_fields and changed_fields.issubset({"addresses"}):
                item.severity = Severity.INFO
                item.change_type = "rollout_churn"
                item.summary = f"{after.ref.display()} backend endpoint set changed during maintenance"
        return item
