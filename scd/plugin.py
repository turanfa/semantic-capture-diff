from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Dict, Iterable, List, Optional

from .model import (
    DiffItem,
    FieldChange,
    HealthTransition,
    NormalizedObject,
    ReportingRole,
    Severity,
    transition,
)


@dataclass(frozen=True)
class ResourceQuery:
    api_resource: str
    namespaced: bool = True
    all_namespaces: bool = True
    optional: bool = False


class ResourcePlugin:
    name = "base"
    family = "base"
    role = ReportingRole.PRIMARY
    queries: List[ResourceQuery] = []
    semantic_fields: List[str] = []

    def normalize(
        self,
        obj: Dict[str, Any],
        *,
        provider: str,
        cluster: str,
        owner_index: Dict[str, NormalizedObject],
    ) -> Optional[NormalizedObject]:
        raise NotImplementedError

    def compare(
        self,
        before: Optional[NormalizedObject],
        after: Optional[NormalizedObject],
    ) -> Optional[DiffItem]:
        if before is None and after is None:
            return None
        obj = after or before
        assert obj is not None

        if before is None:
            return DiffItem(
                ref=obj.ref,
                family=obj.family,
                change_type="created",
                severity=Severity.WARNING if obj.health.status.value == "unhealthy" else Severity.INFO,
                health_transition=HealthTransition.NEWLY_REGRESSED
                if obj.health.status.value == "unhealthy"
                else HealthTransition.UNKNOWN,
                summary=f"{obj.ref.display()} created",
                health_after=obj.health,
            )
        if after is None:
            return DiffItem(
                ref=obj.ref,
                family=obj.family,
                change_type="removed",
                severity=Severity.WARNING,
                health_transition=HealthTransition.UNKNOWN,
                summary=f"{obj.ref.display()} removed",
                health_before=obj.health,
            )

        changes = compare_dict(before.config, after.config, self.semantic_fields)
        health_transition = transition(before.health, after.health)
        if not changes and health_transition in (
            HealthTransition.UNCHANGED_HEALTHY,
            HealthTransition.UNKNOWN,
        ):
            return None

        severity = Severity.INFO
        if health_transition == HealthTransition.NEWLY_REGRESSED:
            severity = Severity.CRITICAL
        elif changes or health_transition == HealthTransition.RECOVERED:
            severity = Severity.WARNING if health_transition != HealthTransition.RECOVERED else Severity.INFO

        summary = f"{after.ref.display()} changed"
        if health_transition == HealthTransition.NEWLY_REGRESSED:
            summary = f"{after.ref.display()} {regression_phrase(after)}"
        elif health_transition == HealthTransition.RECOVERED:
            summary = f"{after.ref.display()} became healthy again"

        return DiffItem(
            ref=after.ref,
            family=after.family,
            change_type="changed",
            severity=severity,
            health_transition=health_transition,
            summary=summary,
            config_changes=changes,
            health_before=before.health,
            health_after=after.health,
        )


def regression_phrase(obj: NormalizedObject) -> str:
    reason = (obj.health.reason or "").lower()
    if "not ready" in reason:
        return "became not ready"
    if "no ready endpoints" in reason:
        return "had no ready backends after maintenance"
    return "became unhealthy"


def compare_dict(before: Dict[str, Any], after: Dict[str, Any], fields: Iterable[str]) -> List[FieldChange]:
    changes: List[FieldChange] = []
    for field in fields:
        old = get_path(before, field)
        new = get_path(after, field)
        if old != new:
            changes.append(FieldChange(field=field, before=old, after=new))
    return changes


def get_path(data: Dict[str, Any], dotted: str) -> Any:
    current: Any = data
    for part in dotted.split("."):
        if not isinstance(current, dict):
            return None
        current = current.get(part)
    return current
