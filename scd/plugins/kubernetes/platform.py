from __future__ import annotations

import hashlib
import json
from typing import Any, Dict, Optional

from ...model import DiffItem, Health, HealthStatus, HealthTransition, NormalizedObject, ReportingRole, Severity, transition
from ...plugin import ResourcePlugin, ResourceQuery
from .common import base_object, condition_reason, condition_status, normalized_conditions
from .workloads import is_system_upgrade_namespace


def _json_hash(data: Any) -> str:
    return hashlib.sha256(json.dumps(data, sort_keys=True, separators=(",", ":")).encode("utf-8")).hexdigest()[:12]


def _package_install_fields(obj: Dict[str, Any]) -> Dict[str, Any]:
    spec = obj.get("spec", {}) or {}
    package_ref = spec.get("packageRef", {}) or {}
    paused = spec.get("paused")
    values = spec.get("values", []) or []
    return {
        "package_name": package_ref.get("refName"),
        "version_constraint": package_ref.get("versionSelection", {}).get("constraints"),
        "service_account": spec.get("serviceAccountName"),
        "paused": paused,
        "values_hash": _json_hash(values) if values else None,
    }


def _carvel_app_fields(obj: Dict[str, Any]) -> Dict[str, Any]:
    spec = obj.get("spec", {}) or {}
    fetch = spec.get("fetch", []) or []
    imgpkg_bundle = None
    for item in fetch:
        imgpkg = item.get("imgpkgBundle")
        if imgpkg and imgpkg.get("image"):
            imgpkg_bundle = imgpkg.get("image")
            break
    return {
        "imgpkg_bundle": imgpkg_bundle,
        "service_account": spec.get("serviceAccountName"),
        "spec_hash": _json_hash(spec),
    }


def _version_hint(value: Any) -> str:
    if value is None:
        return ""
    text = str(value)
    if "@sha256:" in text:
        return text.split("@sha256:", 1)[1][:12]
    if ":" in text:
        return text.rsplit(":", 1)[1]
    return text


def _package_upgrade_summary(after_ref, package_name: str | None, before_version: Any, after_version: Any) -> str:
    target = package_name or after_ref.name
    return f"{after_ref.display()} package upgrade: {target} {before_version} -> {after_version}"


class ConditionedCRPlugin(ResourcePlugin):
    role = ReportingRole.PRIMARY
    semantic_fields = ["ready", "conditions_summary"]

    def normalize(self, obj: Dict[str, Any], *, provider: str, cluster: str, owner_index: Dict[str, NormalizedObject]) -> Optional[NormalizedObject]:
        ready = (
            condition_status(obj, "Ready")
            or condition_status(obj, "ReconcileSucceeded")
            or condition_status(obj, "Released")
        )
        status = obj.get("status", {})
        healthy = ready == "True" if ready is not None else HealthStatus.UNKNOWN
        if healthy == HealthStatus.UNKNOWN:
            health = Health(HealthStatus.UNKNOWN)
        else:
            health = Health(HealthStatus.HEALTHY if healthy else HealthStatus.UNHEALTHY, condition_reason(obj, "Ready"))
        config = {
            "spec": obj.get("spec", {}),
            "ready": ready,
            "conditions": status.get("conditions", []),
            "conditions_summary": normalized_conditions(obj),
            "observed_generation": status.get("observedGeneration"),
        }
        config.update(self.semantic_config(obj))
        return base_object(
            obj,
            provider=provider,
            cluster=cluster,
            plugin=self.name,
            family=self.family,
            role=self.role,
            config=config,
            health=health,
            owner_index=owner_index,
        )

    def semantic_config(self, obj: Dict[str, Any]) -> Dict[str, Any]:
        return {"spec_hash": _json_hash(obj.get("spec", {}))}

    def compare(
        self,
        before: Optional[NormalizedObject],
        after: Optional[NormalizedObject],
    ) -> Optional[DiffItem]:
        item = super().compare(before, after)
        if item is None:
            return None
        if before and after:
            after_reason = after.health.reason or ""
            before_reason = before.health.reason or ""
            if item.health_transition == HealthTransition.NEWLY_REGRESSED:
                if "reconcilefailed" in after_reason.lower():
                    item.severity = Severity.WARNING
                    item.summary = f"{after.ref.display()} reconciliation failed"
                else:
                    item.severity = Severity.CRITICAL
            elif item.health_transition == HealthTransition.RECOVERED:
                item.severity = Severity.INFO
                item.summary = f"{after.ref.display()} recovered"
            elif before_reason != after_reason and "reconcilefailed" in after_reason.lower():
                item.severity = Severity.WARNING
                item.summary = f"{after.ref.display()} reconciliation failed"
            elif (
                item.health_transition == HealthTransition.UNCHANGED_HEALTHY
                and before.health.status == HealthStatus.HEALTHY
                and after.health.status == HealthStatus.HEALTHY
            ):
                self.classify_healthy_change(item, before, after)
        return item

    def classify_healthy_change(
        self,
        item: DiffItem,
        before: NormalizedObject,
        after: NormalizedObject,
    ) -> None:
        return


class CarvelAppPlugin(ConditionedCRPlugin):
    name = "platform.carvel_apps"
    family = "carvel_apps"
    queries = [ResourceQuery("apps.kappctrl.k14s.io", optional=True)]

    semantic_fields = ["imgpkg_bundle", "service_account", "spec_hash", "ready", "conditions_summary"]

    def semantic_config(self, obj: Dict[str, Any]) -> Dict[str, Any]:
        return _carvel_app_fields(obj)

    def classify_healthy_change(self, item: DiffItem, before: NormalizedObject, after: NormalizedObject) -> None:
        if not is_system_upgrade_namespace(after.ref.namespace):
            return
        before_bundle = before.config.get("imgpkg_bundle")
        after_bundle = after.config.get("imgpkg_bundle")
        if before_bundle != after_bundle and after_bundle:
            item.severity = Severity.INFO
            item.change_type = "system_component_upgrade"
            item.summary = (
                f"{after.ref.display()} component upgrade: "
                f"{_version_hint(before_bundle)} -> {_version_hint(after_bundle)}"
            )


class PackageInstallPlugin(ConditionedCRPlugin):
    name = "platform.pkgi"
    family = "packages"
    queries = [
        ResourceQuery("packageinstalls.packaging.carvel.dev", optional=True),
        ResourceQuery("pkgi", optional=True),
    ]
    semantic_fields = [
        "package_name",
        "version_constraint",
        "service_account",
        "paused",
        "values_hash",
        "ready",
        "conditions_summary",
    ]

    def semantic_config(self, obj: Dict[str, Any]) -> Dict[str, Any]:
        return _package_install_fields(obj)

    def classify_healthy_change(self, item: DiffItem, before: NormalizedObject, after: NormalizedObject) -> None:
        if not is_system_upgrade_namespace(after.ref.namespace):
            return
        before_version = before.config.get("version_constraint")
        after_version = after.config.get("version_constraint")
        if before_version != after_version and after_version:
            item.severity = Severity.INFO
            item.change_type = "system_component_upgrade"
            item.summary = _package_upgrade_summary(
                after.ref,
                after.config.get("package_name"),
                before_version,
                after_version,
            )


class FluxKustomizationPlugin(ConditionedCRPlugin):
    name = "platform.flux_kustomizations"
    family = "flux"
    queries = [ResourceQuery("kustomizations.kustomize.toolkit.fluxcd.io", optional=True)]


class FluxSourcePlugin(ConditionedCRPlugin):
    name = "platform.flux_sources"
    family = "flux"
    queries = [
        ResourceQuery("gitrepositories.source.toolkit.fluxcd.io", optional=True),
        ResourceQuery("ocirepositories.source.toolkit.fluxcd.io", optional=True),
    ]


class HelmReleasePlugin(ConditionedCRPlugin):
    name = "platform.helmreleases"
    family = "helmreleases"
    queries = [ResourceQuery("helmreleases.helm.toolkit.fluxcd.io", optional=True)]
