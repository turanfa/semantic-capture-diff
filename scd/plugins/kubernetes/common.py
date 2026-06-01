from __future__ import annotations

import hashlib
import json
import re
from typing import Any, Dict, List, Optional

from ...model import Health, HealthStatus, NormalizedObject, ObjectRef, ReportingRole


NOISE_FIELDS = {
    "metadata.uid",
    "metadata.resourceVersion",
    "metadata.generation",
    "metadata.managedFields",
    "metadata.creationTimestamp",
    "metadata.annotations.deployment.kubernetes.io/revision",
    "status.observedGeneration",
    "status.lastTransitionTime",
}


def meta(obj: Dict[str, Any]) -> Dict[str, Any]:
    return obj.get("metadata", {})


def ref_for(obj: Dict[str, Any], provider: str, cluster: str, kind: Optional[str] = None) -> ObjectRef:
    md = meta(obj)
    return ObjectRef(
        provider=provider,
        cluster=cluster,
        namespace=md.get("namespace"),
        kind=kind or obj.get("kind", "Unknown"),
        name=md.get("name", "unknown"),
    )


def owner_chain(obj: Dict[str, Any]) -> List[Dict[str, str]]:
    chain = []
    for owner in meta(obj).get("ownerReferences", []) or []:
        chain.append(
            {
                "apiVersion": owner.get("apiVersion", ""),
                "kind": owner.get("kind", ""),
                "name": owner.get("name", ""),
                "controller": str(owner.get("controller", False)).lower(),
            }
        )
    return chain


def owner_root(
    obj: Dict[str, Any],
    provider: str,
    cluster: str,
    owner_index: Dict[str, NormalizedObject],
) -> Optional[ObjectRef]:
    namespace = meta(obj).get("namespace")
    owners = owner_chain(obj)
    if not owners:
        return None
    owner = next((o for o in owners if o.get("controller") == "true"), owners[0])
    owner_ref = ObjectRef(provider, cluster, namespace, owner["kind"], owner["name"])
    owner_obj = owner_index.get(owner_ref.key())
    if owner_obj:
        return owner_obj.root_ref or owner_obj.ref
    return owner_ref


def fingerprint(data: Dict[str, Any]) -> str:
    encoded = json.dumps(data, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def condition_status(obj: Dict[str, Any], condition_type: str) -> Optional[str]:
    for condition in obj.get("status", {}).get("conditions", []) or []:
        if condition.get("type") == condition_type:
            return condition.get("status")
    return None


def condition_entry(obj: Dict[str, Any], condition_type: str) -> Optional[Dict[str, Any]]:
    for condition in obj.get("status", {}).get("conditions", []) or []:
        if condition.get("type") == condition_type:
            return condition
    return None


def condition_bool(obj: Dict[str, Any], condition_type: str) -> Optional[bool]:
    status = condition_status(obj, condition_type)
    if status == "True":
        return True
    if status == "False":
        return False
    return None


def condition_reason(obj: Dict[str, Any], condition_type: str) -> str:
    for condition in obj.get("status", {}).get("conditions", []) or []:
        if condition.get("type") == condition_type:
            return condition.get("reason") or condition.get("message") or ""
    return ""


def ready_health(ready: bool, reason: str = "") -> Health:
    return Health(HealthStatus.HEALTHY if ready else HealthStatus.UNHEALTHY, reason=reason)


def normalized_conditions(obj: Dict[str, Any]) -> List[Dict[str, str]]:
    conditions = []
    for condition in obj.get("status", {}).get("conditions", []) or []:
        conditions.append(
            {
                "type": str(condition.get("type") or ""),
                "status": str(condition.get("status") or ""),
                "reason": str(condition.get("reason") or ""),
                "message": str(condition.get("message") or ""),
            }
        )
    return sorted(conditions, key=lambda item: (item["type"], item["status"], item["reason"], item["message"]))


def parse_cpu(value: Any) -> Optional[float]:
    if value is None:
        return None
    text = str(value).strip()
    if not text:
        return None
    if text.endswith("m"):
        return float(text[:-1]) / 1000.0
    return float(text)


def parse_memory_bytes(value: Any) -> Optional[float]:
    if value is None:
        return None
    text = str(value).strip()
    if not text:
        return None
    match = re.fullmatch(r"([0-9.]+)([KMGTE]i)?", text)
    if not match:
        return None
    amount = float(match.group(1))
    unit = match.group(2)
    scale = {
        None: 1,
        "Ki": 1024,
        "Mi": 1024**2,
        "Gi": 1024**3,
        "Ti": 1024**4,
        "Ei": 1024**6,
    }
    return amount * scale[unit]


def images_from_template(spec: Dict[str, Any]) -> List[str]:
    containers = (
        spec.get("template", {})
        .get("spec", {})
        .get("containers", [])
    )
    init = (
        spec.get("template", {})
        .get("spec", {})
        .get("initContainers", [])
    )
    return [c.get("image", "") for c in containers + init if c.get("image")]


def base_object(
    obj: Dict[str, Any],
    *,
    provider: str,
    cluster: str,
    plugin: str,
    family: str,
    role: ReportingRole,
    config: Dict[str, Any],
    health: Health,
    owner_index: Dict[str, NormalizedObject],
    kind: Optional[str] = None,
    evidence: Optional[Dict[str, Any]] = None,
) -> NormalizedObject:
    ref = ref_for(obj, provider, cluster, kind)
    root = owner_root(obj, provider, cluster, owner_index)
    return NormalizedObject(
        ref=ref,
        plugin=plugin,
        role=role,
        family=family,
        root_ref=root,
        owner_chain=owner_chain(obj),
        config=config,
        health=health,
        evidence=evidence or {},
        raw_fingerprint=fingerprint(config),
    )
