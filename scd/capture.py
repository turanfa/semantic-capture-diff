from __future__ import annotations

import json
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable, Dict, Iterable, List, Optional, Tuple

import subprocess

from .foundations import DiscoveredContexts, FoundationConfig, discover_contexts, get_foundation
from .lifecycle import local_now, resolve_lifecycle
from .model import CaptureMeta, NormalizedObject
from .plugin import ResourceQuery
from .remote_supervisor import (
    RemoteSupervisorError,
    remote_host as resolved_remote_host,
    remote_kubectl_json,
    remote_kubectl_preflight,
    resolve_remote_settings,
)
from .registry import default_plugins

PROVIDER_TO_DOMAIN = {
    "kubernetes-workload": "workload",
    "kubernetes-workload-ns": "workload-ns",
    "kubernetes-supervisor": "supervisor",
    "kubernetes-supervisor-ssh": "supervisor-ssh",
}
DOMAIN_TO_PROVIDER = {value: key for key, value in PROVIDER_TO_DOMAIN.items()}


class KubectlAccessError(RuntimeError):
    pass


class CaptureLoadError(RuntimeError):
    pass


@dataclass
class BatchCaptureResult:
    foundation: str
    provider: str
    label: Optional[str]
    capture_batch_id: int | None
    batch_uid: str | None
    status: str
    manifest_path: Path
    succeeded: List[Dict[str, Any]]
    failed: List[Dict[str, Any]]


@dataclass
class PreflightResult:
    foundation: Optional[str]
    provider: str
    succeeded: List[Dict[str, str]]
    failed: List[Dict[str, str]]


def capture(
    *,
    out_dir: Path,
    environment: str,
    provider: str,
    cluster: str,
    foundation: str | None = None,
    label: str | None = None,
    plugins: Iterable[str] | None = None,
    kube_context: str | None = None,
    run_type: str | None = None,
    retention_class: str | None = None,
    is_pinned: bool = False,
    notes: str | None = None,
) -> Tuple[CaptureMeta, List[NormalizedObject]]:
    domain = domain_for_provider(provider)
    effective_context = resolve_kube_context(provider=provider, cluster=cluster, kube_context=kube_context)
    remote_host = None
    warnings: List[str] = []
    skipped_optional_resources: List[str] = []
    if effective_context:
        ensure_kubectl_access(provider=provider, context=effective_context, foundation=foundation)
    if provider == "kubernetes-supervisor-ssh":
        remote_host = resolved_remote_host(resolve_remote_settings(foundation_name=foundation))

    now = local_now()
    capture_id = new_capture_id(
        environment=environment,
        foundation=foundation,
        provider=provider,
        cluster=cluster,
        label=label,
    )
    lifecycle = resolve_lifecycle(
        timestamp=now,
        label=label,
        run_type=run_type,
        retention_class=retention_class,
        is_pinned=is_pinned,
        notes=notes,
    )
    meta = CaptureMeta(
        capture_id=capture_id,
        timestamp=now.isoformat(timespec="seconds"),
        environment=environment,
        foundation=foundation,
        provider=provider,
        cluster=cluster,
        domain=domain,
        label=label,
        effective_kube_context=effective_context,
        remote_host=remote_host,
        run_type=lifecycle.run_type,
        retention_class=lifecycle.retention_class,
        expires_at=lifecycle.expires_at,
        is_pinned=lifecycle.is_pinned,
        notes=lifecycle.notes,
        warnings=warnings,
        skipped_optional_resources=skipped_optional_resources,
    )
    capture_dir = out_dir / "captures" / capture_id
    raw_dir = capture_dir / "raw"
    raw_dir.mkdir(parents=True, exist_ok=True)

    plugin_list = default_plugins(provider, plugins)
    owner_index: Dict[str, NormalizedObject] = {}
    normalized: List[NormalizedObject] = []

    for plugin in plugin_list:
        for query in plugin.queries:
            payload = kubectl_get_json(
                query,
                provider=provider,
                kube_context=effective_context,
                warnings=warnings,
                skipped_optional_resources=skipped_optional_resources,
                foundation=foundation,
                force_all_namespaces=(provider == "kubernetes-supervisor-ssh"),
            )
            if payload is None:
                continue
            raw_name = f"{plugin.name}.{query.api_resource.replace('/', '_')}.json"
            write_json(raw_dir / raw_name, payload)
            for obj in payload.get("items", []):
                item = plugin.normalize(
                    obj,
                    provider=provider,
                    cluster=cluster,
                    owner_index=owner_index,
                )
                if not item:
                    continue
                normalized.append(item)
                owner_index[item.key()] = item

    write_json(capture_dir / "metadata.json", meta.to_dict())
    write_json(capture_dir / "normalized.json", [obj.to_dict() for obj in normalized])
    return meta, normalized


def capture_all(
    *,
    out_dir: Path,
    foundation_name: str,
    provider: str,
    label: str | None = None,
    plugins: Iterable[str] | None = None,
    config_path: Path | None = None,
    persist_fn: Callable[[Path, CaptureMeta, Iterable[NormalizedObject]], None] | None = None,
    db_path: Path | None = None,
    fail_fast: bool = False,
    run_type: str | None = None,
    retention_class: str | None = None,
    is_pinned: bool = False,
    notes: str | None = None,
) -> BatchCaptureResult:
    foundation = get_foundation(foundation_name, path=config_path)
    manifest_id = new_batch_id(foundation_name, provider, label)
    manifest_path = out_dir / "batches" / f"{manifest_id}.json"
    succeeded: List[Dict[str, Any]] = []
    failed: List[Dict[str, Any]] = []
    capture_batch_id: int | None = None
    batch_uid: str | None = None

    if db_path:
        from .persistence import create_capture_batch

        lifecycle = resolve_lifecycle(
            timestamp=local_now(),
            label=label,
            run_type=run_type,
            retention_class=retention_class,
            is_pinned=is_pinned,
            notes=notes,
        )
        capture_batch = create_capture_batch(
            db_path,
            environment=foundation.environment,
            foundation=foundation_name,
            provider=provider,
            domain=domain_for_provider(provider),
            label=label,
            run_type=lifecycle.run_type,
            retention_class=lifecycle.retention_class,
            expires_at=lifecycle.expires_at,
            is_pinned=lifecycle.is_pinned,
            notes=lifecycle.notes,
        )
        capture_batch_id = capture_batch.capture_batch_id
        batch_uid = capture_batch.batch_uid

    for cluster_name, context in batch_targets(provider, foundation):
        try:
            meta, objects = capture(
                out_dir=out_dir,
                environment=foundation.environment,
                foundation=foundation_name,
                provider=provider,
                cluster=cluster_name,
                label=label,
                plugins=plugins,
                kube_context=context,
                run_type=run_type,
                retention_class=retention_class,
                is_pinned=is_pinned,
                notes=notes,
            )
            if persist_fn and db_path:
                persist_fn(
                    db_path,
                    meta,
                    objects,
                    capture_batch_id=capture_batch_id,
                    member_status="succeeded",
                )
            succeeded.append(
                {
                    "cluster": cluster_name,
                    "context": context or "",
                    "capture_id": meta.capture_id,
                    "warnings": meta.warnings,
                    "warnings_count": len(meta.warnings),
                    "skipped_optional_resources_count": len(meta.skipped_optional_resources),
                }
            )
        except Exception as exc:
            if db_path and capture_batch_id is not None:
                from .persistence import add_capture_batch_member

                add_capture_batch_member(
                    db_path,
                    capture_batch_id=capture_batch_id,
                    cluster=cluster_name,
                    capture_id=None,
                    status="failed",
                    error=str(exc),
                )
            failed.append({"cluster": cluster_name, "context": context or "", "error": str(exc)})
            if fail_fast:
                break

    status = "ok" if not failed else ("partial" if succeeded else "failed")
    if db_path and capture_batch_id is not None:
        from .persistence import finalize_capture_batch

        finalize_capture_batch(
            db_path,
            capture_batch_id=capture_batch_id,
            capture_count=len(succeeded),
            failed_count=len(failed),
            status=status,
        )

    manifest = {
        "batch_id": manifest_id,
        "capture_batch_id": capture_batch_id,
        "batch_uid": batch_uid,
        "timestamp": local_now().isoformat(timespec="seconds"),
        "environment": foundation.environment,
        "foundation": foundation_name,
        "provider": provider,
        "domain": domain_for_provider(provider),
        "label": label,
        "succeeded": succeeded,
        "failed": failed,
    }
    write_json(manifest_path, manifest)
    return BatchCaptureResult(
        foundation=foundation_name,
        provider=provider,
        label=label,
        capture_batch_id=capture_batch_id,
        batch_uid=batch_uid,
        status=status,
        manifest_path=manifest_path,
        succeeded=succeeded,
        failed=failed,
    )


def preflight_kubernetes(
    *,
    foundation_name: str | None,
    provider: str,
    cluster: str | None,
    kube_context: str | None = None,
    config_path: Path | None = None,
    fail_fast: bool = False,
) -> PreflightResult:
    if foundation_name:
        foundation = get_foundation(foundation_name, path=config_path)
        targets = batch_targets(provider, foundation)
    else:
        if not cluster:
            raise ValueError("--cluster is required when --foundation is not provided")
        context = resolve_kube_context(provider=provider, cluster=cluster, kube_context=kube_context)
        targets = [(cluster, context)] if context else []

    succeeded: List[Dict[str, str]] = []
    failed: List[Dict[str, str]] = []

    for target_cluster, context in targets:
        try:
            ensure_kubectl_access(provider=provider, context=context, foundation=foundation_name)
            succeeded.append({"cluster": target_cluster, "context": context or ""})
        except Exception as exc:
            failed.append({"cluster": target_cluster, "context": context or "", "error": str(exc)})
            if fail_fast:
                break

    return PreflightResult(
        foundation=foundation_name,
        provider=provider,
        succeeded=succeeded,
        failed=failed,
    )


def resolve_provider(provider: str | None = None, domain: str | None = None) -> str:
    if provider and domain:
        expected = DOMAIN_TO_PROVIDER.get(domain)
        if expected != provider:
            raise ValueError(f"--provider {provider} does not match --domain {domain}")
        return provider
    if provider:
        return provider
    if domain:
        if domain not in DOMAIN_TO_PROVIDER:
            raise ValueError(f"Unsupported domain: {domain}")
        return DOMAIN_TO_PROVIDER[domain]
    raise ValueError("Either --provider or --domain is required")


def domain_for_provider(provider: str) -> str:
    if provider not in PROVIDER_TO_DOMAIN:
        raise ValueError(f"Unsupported provider: {provider}")
    return PROVIDER_TO_DOMAIN[provider]


def resolve_kube_context(*, provider: str, cluster: str, kube_context: str | None) -> str | None:
    if provider == "kubernetes-supervisor-ssh":
        return "<remote-supervisor>"
    if provider.startswith("kubernetes"):
        if kube_context:
            return kube_context
        if provider == "kubernetes-workload-ns" and not cluster.endswith("-ns"):
            return f"{cluster}-ns"
        return cluster
    return kube_context


def ensure_kubectl_access(*, provider: str, context: str | None, foundation: str | None = None) -> None:
    if not context:
        raise KubectlAccessError("No Kubernetes context was resolved for this target.")
    if provider == "kubernetes-supervisor-ssh":
        try:
            remote_kubectl_preflight(foundation_name=foundation)
            return
        except RemoteSupervisorError as exc:
            raise KubectlAccessError(str(exc)) from exc
    cmd = preflight_command(provider, context)
    result = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    if result.returncode == 0:
        return
    stderr = result.stderr.strip() or result.stdout.strip() or "unknown kubectl error"
    if provider == "kubernetes-workload-ns" and "forbidden" in stderr.lower():
        return
    raise KubectlAccessError(classify_kubectl_error(context=context, raw_error=stderr, foundation=foundation))


def preflight_command(provider: str, context: str) -> List[str]:
    if provider == "kubernetes-workload-ns":
        return ["kubectl", "--context", context, "get", "clusters.cluster.x-k8s.io", "-o", "json"]
    return ["kubectl", "--context", context, "get", "--raw", "/version"]


def classify_kubectl_error(*, context: str, raw_error: str, foundation: str | None = None) -> str:
    lower = raw_error.lower()
    if f'context "{context}" does not exist' in lower or "does not exist" in lower:
        suffix = f" --foundation {foundation}" if foundation else ""
        return (
            f"Kubernetes context '{context}' does not exist. "
            f"Run scd login-vks{suffix} or kubectl vsphere login."
        )
    if "no such host" in lower or "cannot be resolved" in lower or "lookup " in lower:
        return (
            f"Kubernetes API endpoint for '{context}' cannot be resolved. "
            f"This may be a DNS/VIP record issue, not an authentication issue. "
            f"Original kubectl error: {raw_error}"
        )
    if (
        "provide credentials" in lower
        or "you must be logged in" in lower
        or "unauthorized" in lower
        or "the server has asked for the client to provide credentials" in lower
    ):
        return f"Context '{context}' exists but authentication failed. Re-login is required. Original kubectl error: {raw_error}"
    return (
        f"Unable to access Kubernetes context '{context}'. "
        f"VKS/supervisor login is required before capture. "
        f"Original kubectl error: {raw_error}"
    )


def kubectl_get_json(
    query: ResourceQuery,
    *,
    provider: str,
    kube_context: str | None = None,
    warnings: Optional[List[str]] = None,
    skipped_optional_resources: Optional[List[str]] = None,
    foundation: str | None = None,
    force_all_namespaces: bool = False,
) -> Dict[str, Any] | None:
    if provider == "kubernetes-supervisor-ssh":
        args = ["get", query.api_resource, "-o", "json"]
        if query.namespaced and (query.all_namespaces or force_all_namespaces):
            args.insert(2, "--all-namespaces")
        try:
            return remote_kubectl_json(
                kubectl_args=args,
                foundation_name=foundation,
            )
        except RemoteSupervisorError as exc:
            if query.optional:
                message = str(exc)
                if is_missing_resource_error(message):
                    if skipped_optional_resources is not None:
                        skipped_optional_resources.append(query.api_resource)
                elif warnings is not None:
                    warnings.append(f"Skipped optional remote resource '{query.api_resource}': {message}")
                return None
            raise RuntimeError(f"remote kubectl failed for resource '{query.api_resource}': {exc}") from exc

    cmd = ["kubectl"]
    context_desc = kube_context or "<current-context>"
    if kube_context:
        cmd.extend(["--context", kube_context])
    cmd.extend(["get", query.api_resource, "-o", "json"])
    if query.namespaced and (query.all_namespaces or force_all_namespaces):
        cmd.insert(len(cmd) - 2, "--all-namespaces")
    result = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    if result.returncode != 0:
        message = result.stderr.strip() or result.stdout.strip()
        if query.optional:
            if is_missing_resource_error(message):
                if skipped_optional_resources is not None:
                    skipped_optional_resources.append(query.api_resource)
            elif warnings is not None:
                warnings.append(
                    f"Skipped optional resource '{query.api_resource}' using context '{context_desc}': {message}"
                )
            return None
        raise RuntimeError(
            f"kubectl failed for resource '{query.api_resource}' using context '{context_desc}': {message}"
        )
    return json.loads(result.stdout)


def is_missing_resource_error(message: str) -> bool:
    lower = message.lower()
    return (
        "doesn't have a resource type" in lower
        or "could not find the requested resource" in lower
        or "no matches for kind" in lower
        or "the server doesn't have a resource type" in lower
    )


def load_capture_from_artifacts(out_dir: Path, capture_id: str) -> Tuple[CaptureMeta, List[NormalizedObject]]:
    capture_dir = out_dir / "captures" / capture_id
    data = read_json(capture_dir / "metadata.json")
    meta = CaptureMeta(
        capture_id=data["capture_id"],
        timestamp=data["timestamp"],
        environment=data["environment"],
        foundation=data.get("foundation"),
        provider=data["provider"],
        cluster=data["cluster"],
        domain=data.get("domain"),
        label=data.get("label"),
        effective_kube_context=data.get("effective_kube_context"),
        remote_host=data.get("remote_host"),
        run_type=data.get("run_type", "manual"),
        retention_class=data.get("retention_class", "normal"),
        expires_at=data.get("expires_at"),
        is_pinned=bool(data.get("is_pinned", False)),
        notes=data.get("notes"),
        warnings=data.get("warnings", []),
        skipped_optional_resources=data.get("skipped_optional_resources", []),
    )
    objects = [NormalizedObject.from_dict(item) for item in read_json(capture_dir / "normalized.json")]
    return meta, objects


def load_capture(
    out_dir: Path,
    capture_id: str,
    *,
    db_path: Path | None = None,
    strategy: str = "db-first",
) -> Tuple[CaptureMeta, List[NormalizedObject]]:
    from .persistence import CaptureDBLoadError, load_capture_from_db

    artifact_error: Exception | None = None
    db_error: Exception | None = None

    if strategy == "artifact-only":
        try:
            return load_capture_from_artifacts(out_dir, capture_id)
        except FileNotFoundError as exc:
            raise CaptureLoadError(
                f"Artifacts missing for capture '{capture_id}'. Strict artifact mode was requested."
            ) from exc

    if db_path and db_path.exists():
        try:
            return load_capture_from_db(db_path, capture_id)
        except CaptureDBLoadError as exc:
            db_error = exc

    try:
        return load_capture_from_artifacts(out_dir, capture_id)
    except FileNotFoundError as exc:
        artifact_error = exc

    if db_error is not None:
        raise CaptureLoadError(f"{db_error}. Artifacts missing and DB fallback unavailable.") from artifact_error
    raise CaptureLoadError(
        f"Artifacts missing for capture '{capture_id}' and no usable DB payload was available."
    ) from artifact_error


def list_captures(out_dir: Path) -> List[CaptureMeta]:
    capture_root = out_dir / "captures"
    if not capture_root.exists():
        return []
    metas = []
    for path in sorted(capture_root.iterdir()):
        meta_path = path / "metadata.json"
        if not meta_path.exists():
            continue
        data = read_json(meta_path)
        metas.append(
            CaptureMeta(
                capture_id=data["capture_id"],
                timestamp=data["timestamp"],
                environment=data["environment"],
                foundation=data.get("foundation"),
                provider=data["provider"],
                cluster=data["cluster"],
                domain=data.get("domain"),
                label=data.get("label"),
                effective_kube_context=data.get("effective_kube_context"),
                remote_host=data.get("remote_host"),
                run_type=data.get("run_type", "manual"),
                retention_class=data.get("retention_class", "normal"),
                expires_at=data.get("expires_at"),
                is_pinned=bool(data.get("is_pinned", False)),
                notes=data.get("notes"),
                warnings=data.get("warnings", []),
                skipped_optional_resources=data.get("skipped_optional_resources", []),
            )
        )
    return metas


def batch_targets(provider: str, foundation: FoundationConfig) -> List[Tuple[str, str | None]]:
    contexts = discover_contexts(foundation)
    suffix = foundation.context_discovery.workload_ns_suffix or "-ns"
    if provider == "kubernetes-workload":
        return [(cluster, cluster) for cluster in contexts.workload]
    if provider == "kubernetes-workload-ns":
        return [(logical_cluster_from_ns(ctx, suffix), ctx) for ctx in contexts.workload_ns]
    if provider in {"kubernetes-supervisor", "kubernetes-supervisor-ssh"}:
        return [(ctx, ctx) for ctx in contexts.supervisor]
    raise ValueError(f"Unsupported provider for batch capture: {provider}")


def discover_context_groups(foundation_name: str, config_path: Path | None = None) -> DiscoveredContexts:
    foundation = get_foundation(foundation_name, path=config_path)
    return discover_contexts(foundation)


def logical_cluster_from_ns(context: str, suffix: str) -> str:
    if context.endswith(suffix):
        return context[: -len(suffix)]
    return context


def write_json(path: Path, data: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data, indent=2, sort_keys=True) + "\n", encoding="utf-8")


def read_json(path: Path) -> Any:
    return json.loads(path.read_text(encoding="utf-8"))


def new_capture_id(
    *,
    environment: str,
    foundation: str | None,
    provider: str,
    cluster: str,
    label: str | None,
) -> str:
    stamp = local_now().strftime("%Y%m%dT%H%M%S%z")
    parts = [environment, foundation, provider, cluster, label or "capture"]
    safe = "-".join(part for part in parts if part)
    safe = "".join(ch if ch.isalnum() or ch in "-_+" else "-" for ch in safe).strip("-")
    return f"{stamp}-{safe}-{uuid.uuid4().hex[:8]}"


def new_batch_id(foundation: str, provider: str, label: str | None) -> str:
    stamp = local_now().strftime("%Y%m%dT%H%M%S%z")
    parts = [foundation, provider, label or "batch"]
    safe = "-".join(part for part in parts if part)
    safe = "".join(ch if ch.isalnum() or ch in "-_+" else "-" for ch in safe).strip("-")
    return f"{stamp}-{safe}"
