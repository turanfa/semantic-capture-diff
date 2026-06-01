from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Dict, List, Optional


class ReportingRole(str, Enum):
    PRIMARY = "primary"
    SUPPORTING = "supporting"
    IGNORED_BY_DEFAULT = "ignored_by_default"


class HealthStatus(str, Enum):
    HEALTHY = "healthy"
    UNHEALTHY = "unhealthy"
    UNKNOWN = "unknown"


class HealthTransition(str, Enum):
    NEWLY_REGRESSED = "newly_regressed"
    RECOVERED = "recovered"
    UNCHANGED_HEALTHY = "unchanged_healthy"
    UNCHANGED_UNHEALTHY = "unchanged_unhealthy"
    UNKNOWN = "unknown"


class Severity(str, Enum):
    CRITICAL = "critical"
    WARNING = "warning"
    INFO = "info"


@dataclass(frozen=True)
class ObjectRef:
    provider: str
    cluster: str
    namespace: Optional[str]
    kind: str
    name: str

    def key(self) -> str:
        ns = self.namespace or ""
        return f"{self.provider}/{self.cluster}/{ns}/{self.kind}/{self.name}"

    def display(self) -> str:
        prefix = f"{self.cluster}:"
        if self.namespace:
            return f"{prefix}{self.namespace}/{self.kind}/{self.name}"
        return f"{prefix}{self.kind}/{self.name}"


@dataclass
class Health:
    status: HealthStatus
    reason: str = ""
    evidence: List[str] = field(default_factory=list)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "status": self.status.value,
            "reason": self.reason,
            "evidence": self.evidence,
        }


@dataclass
class NormalizedObject:
    ref: ObjectRef
    plugin: str
    role: ReportingRole
    family: str
    root_ref: Optional[ObjectRef]
    owner_chain: List[Dict[str, str]]
    config: Dict[str, Any]
    health: Health
    evidence: Dict[str, Any] = field(default_factory=dict)
    raw_fingerprint: Optional[str] = None

    def key(self) -> str:
        return self.ref.key()

    def root_key(self) -> str:
        return self.root_ref.key() if self.root_ref else self.key()

    def to_dict(self) -> Dict[str, Any]:
        return {
            "ref": self.ref.__dict__,
            "plugin": self.plugin,
            "role": self.role.value,
            "family": self.family,
            "root_ref": self.root_ref.__dict__ if self.root_ref else None,
            "owner_chain": self.owner_chain,
            "config": self.config,
            "health": {
                "status": self.health.status.value,
                "reason": self.health.reason,
                "evidence": self.health.evidence,
            },
            "evidence": self.evidence,
            "raw_fingerprint": self.raw_fingerprint,
        }

    @staticmethod
    def from_dict(data: Dict[str, Any]) -> "NormalizedObject":
        root = data.get("root_ref")
        health = data.get("health", {})
        return NormalizedObject(
            ref=ObjectRef(**data["ref"]),
            plugin=data["plugin"],
            role=ReportingRole(data["role"]),
            family=data["family"],
            root_ref=ObjectRef(**root) if root else None,
            owner_chain=data.get("owner_chain", []),
            config=data.get("config", {}),
            health=Health(
                status=HealthStatus(health.get("status", "unknown")),
                reason=health.get("reason", ""),
                evidence=health.get("evidence", []),
            ),
            evidence=data.get("evidence", {}),
            raw_fingerprint=data.get("raw_fingerprint"),
        )


@dataclass
class CaptureMeta:
    capture_id: str
    timestamp: str
    environment: str
    provider: str
    cluster: str
    foundation: Optional[str] = None
    domain: Optional[str] = None
    label: Optional[str] = None
    effective_kube_context: Optional[str] = None
    remote_host: Optional[str] = None
    run_type: str = "manual"
    retention_class: str = "normal"
    expires_at: Optional[str] = None
    is_pinned: bool = False
    notes: Optional[str] = None
    warnings: List[str] = field(default_factory=list)
    skipped_optional_resources: List[str] = field(default_factory=list)

    def to_dict(self) -> Dict[str, Any]:
        return self.__dict__.copy()


@dataclass
class CaptureBatchMeta:
    capture_batch_id: int
    batch_uid: str
    created_at: str
    environment: str
    foundation: str
    provider: str
    domain: Optional[str] = None
    label: Optional[str] = None
    run_type: str = "manual"
    retention_class: str = "normal"
    expires_at: Optional[str] = None
    is_pinned: bool = False
    notes: Optional[str] = None
    capture_count: int = 0
    failed_count: int = 0
    status: str = "running"
    previous_comparable_batch_id: Optional[int] = None
    comparison_scope: Optional[str] = None
    comparison_eligible: bool = True
    auto_diff_status: Optional[str] = None
    auto_diff_batch_id: Optional[int] = None
    auto_diff_reason: Optional[str] = None

    def to_dict(self) -> Dict[str, Any]:
        return self.__dict__.copy()


@dataclass
class FieldChange:
    field: str
    before: Any
    after: Any


@dataclass
class DiffItem:
    ref: ObjectRef
    family: str
    change_type: str
    severity: Severity
    health_transition: HealthTransition
    summary: str
    role: str = "primary"
    config_changes: List[FieldChange] = field(default_factory=list)
    health_before: Optional[Health] = None
    health_after: Optional[Health] = None
    supporting_evidence: List[str] = field(default_factory=list)
    suppressed: bool = False

    def to_dict(self) -> Dict[str, Any]:
        return {
            "ref": self.ref.__dict__,
            "family": self.family,
            "change_type": self.change_type,
            "severity": self.severity.value,
            "health_transition": self.health_transition.value,
            "summary": self.summary,
            "role": self.role,
            "config_changes": [c.__dict__ for c in self.config_changes],
            "health_before": self.health_before.to_dict() if self.health_before else None,
            "health_after": self.health_after.to_dict() if self.health_after else None,
            "supporting_evidence": self.supporting_evidence,
            "suppressed": self.suppressed,
        }


@dataclass
class DiffResult:
    from_capture: CaptureMeta
    to_capture: CaptureMeta
    items: List[DiffItem]
    appendix: List[DiffItem]
    ignored_noise: Dict[str, int] = field(default_factory=dict)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "from_capture": self.from_capture.to_dict(),
            "to_capture": self.to_capture.to_dict(),
            "summary": summarize_diff(self),
            "items": [item.to_dict() for item in self.items],
            "appendix": [item.to_dict() for item in self.appendix],
            "ignored_noise": self.ignored_noise,
        }


@dataclass
class DiffBatchResult:
    foundation: str
    provider: str
    from_label: str
    to_label: str
    matched: List[DiffResult]
    domain: Optional[str] = None
    from_capture_batch_id: Optional[int] = None
    to_capture_batch_id: Optional[int] = None
    from_batch_created_at: Optional[str] = None
    to_batch_created_at: Optional[str] = None
    selection_source: str = "artifacts"
    selection_reason: str = "artifacts:db_missing"
    unmatched_from: List[CaptureMeta] = field(default_factory=list)
    unmatched_to: List[CaptureMeta] = field(default_factory=list)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "foundation": self.foundation,
            "provider": self.provider,
            "domain": self.domain,
            "from_capture_batch_id": self.from_capture_batch_id,
            "to_capture_batch_id": self.to_capture_batch_id,
            "from_batch_created_at": self.from_batch_created_at,
            "to_batch_created_at": self.to_batch_created_at,
            "selection_source": self.selection_source,
            "selection_reason": self.selection_reason,
            "from_label": self.from_label,
            "to_label": self.to_label,
            "matched": [result.to_dict() for result in self.matched],
            "unmatched_from": [meta.to_dict() for meta in self.unmatched_from],
            "unmatched_to": [meta.to_dict() for meta in self.unmatched_to],
        }


def transition(before: Health, after: Health) -> HealthTransition:
    if before.status == HealthStatus.HEALTHY and after.status == HealthStatus.UNHEALTHY:
        return HealthTransition.NEWLY_REGRESSED
    if before.status == HealthStatus.UNHEALTHY and after.status == HealthStatus.HEALTHY:
        return HealthTransition.RECOVERED
    if before.status == HealthStatus.HEALTHY and after.status == HealthStatus.HEALTHY:
        return HealthTransition.UNCHANGED_HEALTHY
    if before.status == HealthStatus.UNHEALTHY and after.status == HealthStatus.UNHEALTHY:
        return HealthTransition.UNCHANGED_UNHEALTHY
    return HealthTransition.UNKNOWN


def summarize_diff(result: DiffResult) -> Dict[str, Any]:
    visible = [i for i in result.items if not i.suppressed]
    counts = {
        "critical": sum(1 for i in visible if i.severity == Severity.CRITICAL),
        "warning": sum(1 for i in visible if i.severity == Severity.WARNING),
        "info": sum(1 for i in visible if i.severity == Severity.INFO),
        "recovered": sum(1 for i in visible if i.health_transition == HealthTransition.RECOVERED),
        "newly_regressed": sum(
            1 for i in visible if i.health_transition == HealthTransition.NEWLY_REGRESSED
        ),
        "unchanged_pre_existing_issues": sum(
            1 for i in result.appendix if i.health_transition == HealthTransition.UNCHANGED_UNHEALTHY
        ),
    }
    families: Dict[str, Dict[str, int]] = {}
    for item in visible:
        fam = families.setdefault(
            item.family,
            {"checked_changes": 0, "health_regressions": 0, "config_changes": 0, "recovered": 0},
        )
        fam["checked_changes"] += 1
        if item.health_transition == HealthTransition.NEWLY_REGRESSED:
            fam["health_regressions"] += 1
        if item.config_changes:
            fam["config_changes"] += 1
        if item.health_transition == HealthTransition.RECOVERED:
            fam["recovered"] += 1
    return {
        "clusters_checked": sorted({result.from_capture.cluster, result.to_capture.cluster}),
        **counts,
        "families": families,
    }
