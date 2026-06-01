from __future__ import annotations

import json
import os
import subprocess
from dataclasses import dataclass, field
from pathlib import Path
from typing import Dict, List, Optional, Set

from .capture import KubectlAccessError, ensure_kubectl_access
from .foundations import (
    FoundationConfig,
    discover_contexts,
    get_foundation,
    is_foundation_related_context,
    is_workload_ns_context,
    list_kubectl_contexts,
)


@dataclass
class ClusterValidationResult:
    cluster: str
    namespace_context: str
    login_ok: bool
    login_error: Optional[str] = None
    workload_context_status: str = "SKIPPED"
    workload_ns_context_status: str = "SKIPPED"
    workload_context_error: Optional[str] = None
    workload_ns_context_error: Optional[str] = None

    @property
    def ok(self) -> bool:
        return self.login_ok and self.workload_context_status == "OK" and self.workload_ns_context_status == "OK"


@dataclass
class CleanupPlan:
    contexts: List[str] = field(default_factory=list)
    clusters: List[str] = field(default_factory=list)
    users: List[str] = field(default_factory=list)


@dataclass
class VKSLoginResult:
    foundation: str
    supervisor_address: str
    supervisor_ok: bool
    supervisor_error: Optional[str]
    dry_run: bool = False
    cleanup_plan: CleanupPlan = field(default_factory=CleanupPlan)
    cluster_results: List[ClusterValidationResult] = field(default_factory=list)
    intended_namespace_contexts: List[str] = field(default_factory=list)

    @property
    def workload_ok(self) -> List[str]:
        return [item.cluster for item in self.cluster_results if item.ok]

    @property
    def workload_failed(self) -> List[dict]:
        failed = []
        for item in self.cluster_results:
            if item.ok:
                continue
            failed.append(
                {
                    "cluster": item.cluster,
                    "namespace_context": item.namespace_context,
                    "login_error": item.login_error,
                    "workload_context_status": item.workload_context_status,
                    "workload_context_error": item.workload_context_error,
                    "workload_ns_context_status": item.workload_ns_context_status,
                    "workload_ns_context_error": item.workload_ns_context_error,
                }
            )
        return failed

    @property
    def exit_code(self) -> int:
        if not self.supervisor_ok:
            return 1
        if self.workload_failed:
            return 2
        return 0


def login_vks(
    *,
    foundation_name: str,
    config_path: Path | None = None,
    clean_existing: bool = False,
    dry_run: bool = False,
) -> VKSLoginResult:
    foundation = get_foundation(foundation_name, path=config_path)
    supervisor_address = resolve_supervisor_address(foundation_name, config_path)
    cleanup_plan = build_cleanup_plan(foundation)
    if clean_existing:
        apply_cleanup_plan(cleanup_plan, dry_run=dry_run)
        if dry_run:
            intended = discover_contexts(foundation).workload_ns
            return VKSLoginResult(
                foundation=foundation_name,
                supervisor_address=supervisor_address,
                supervisor_ok=True,
                supervisor_error=None,
                dry_run=True,
                cleanup_plan=cleanup_plan,
                cluster_results=[],
                intended_namespace_contexts=intended,
            )

    user = os.environ.get(foundation.vks_login.user_env)
    password = os.environ.get(foundation.vks_login.password_env)
    if not user or not password:
        raise RuntimeError(
            f"{foundation.vks_login.user_env} and {foundation.vks_login.password_env} "
            "must be set for VKS login refresh."
        )

    base_env = os.environ.copy()
    base_env["KUBECTL_VSPHERE_PASSWORD"] = password

    supervisor_cmd = [
        "kubectl",
        "vsphere",
        "login",
        "--server",
        supervisor_address,
        "--vsphere-username",
        user,
        "--insecure-skip-tls-verify",
    ]
    supervisor_result = run_login(supervisor_cmd, env=base_env)
    if supervisor_result.returncode != 0:
        return VKSLoginResult(
            foundation=foundation_name,
            supervisor_address=supervisor_address,
            supervisor_ok=False,
            supervisor_error=supervisor_result.stderr.strip() or supervisor_result.stdout.strip(),
            cleanup_plan=cleanup_plan,
            cluster_results=[],
        )

    ns_contexts = sorted(ctx for ctx in list_kubectl_contexts() if is_workload_ns_context(ctx, foundation))
    cluster_results: List[ClusterValidationResult] = []
    suffix = foundation.context_discovery.workload_ns_suffix or "-ns"
    for ns_ctx in ns_contexts:
        cluster_name = ns_ctx[: -len(suffix)] if ns_ctx.endswith(suffix) else ns_ctx
        cmd = [
            "kubectl",
            "vsphere",
            "login",
            "--server",
            supervisor_address,
            "--tanzu-kubernetes-cluster-name",
            cluster_name,
            "--tanzu-kubernetes-cluster-namespace",
            ns_ctx,
            "--vsphere-username",
            user,
            "--insecure-skip-tls-verify",
        ]
        login_result = run_login(cmd, env=base_env)
        item = ClusterValidationResult(
            cluster=cluster_name,
            namespace_context=ns_ctx,
            login_ok=login_result.returncode == 0,
            login_error=None if login_result.returncode == 0 else (login_result.stderr.strip() or login_result.stdout.strip()),
        )
        validate_cluster_contexts(item, foundation_name)
        cluster_results.append(item)

    return VKSLoginResult(
        foundation=foundation_name,
        supervisor_address=supervisor_address,
        supervisor_ok=True,
        supervisor_error=None,
        cleanup_plan=cleanup_plan,
        cluster_results=cluster_results,
        intended_namespace_contexts=ns_contexts,
    )


def validate_cluster_contexts(item: ClusterValidationResult, foundation_name: str) -> None:
    try:
        ensure_kubectl_access(provider="kubernetes-workload", context=item.cluster, foundation=foundation_name)
        item.workload_context_status = "OK"
    except KubectlAccessError as exc:
        item.workload_context_status = "FAILED"
        item.workload_context_error = str(exc)

    try:
        ensure_kubectl_access(provider="kubernetes-workload-ns", context=item.namespace_context, foundation=foundation_name)
        item.workload_ns_context_status = "OK"
    except KubectlAccessError as exc:
        item.workload_ns_context_status = "AUTH_FAILED" if "authentication failed" in str(exc).lower() else "FAILED"
        error = str(exc)
        if "authentication failed" in error.lower():
            error = (
                f"{error} Stale kubeconfig credentials may exist. Try: "
                f"scd login-vks --foundation {foundation_name} --clean-existing"
            )
        item.workload_ns_context_error = error


def build_cleanup_plan(foundation: FoundationConfig) -> CleanupPlan:
    view = kubectl_config_view()
    contexts = view.get("contexts") or []
    removable_contexts = sorted(
        ctx["name"]
        for ctx in contexts
        if is_foundation_related_context(ctx["name"], foundation)
    )
    removed_context_set = set(removable_contexts)

    referenced_clusters = {
        ctx["context"].get("cluster")
        for ctx in contexts
        if ctx["name"] in removed_context_set
    }
    referenced_users = {
        ctx["context"].get("user")
        for ctx in contexts
        if ctx["name"] in removed_context_set
    }
    remaining_cluster_refs = {
        ctx["context"].get("cluster")
        for ctx in contexts
        if ctx["name"] not in removed_context_set
    }
    remaining_user_refs = {
        ctx["context"].get("user")
        for ctx in contexts
        if ctx["name"] not in removed_context_set
    }

    removable_clusters = sorted(
        name for name in referenced_clusters if name and name not in remaining_cluster_refs
    )
    removable_users = sorted(
        name for name in referenced_users if name and name not in remaining_user_refs
    )
    return CleanupPlan(
        contexts=removable_contexts,
        clusters=removable_clusters,
        users=removable_users,
    )


def apply_cleanup_plan(plan: CleanupPlan, *, dry_run: bool) -> None:
    if dry_run:
        return
    for context in plan.contexts:
        subprocess.run(["kubectl", "config", "delete-context", context], stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    for cluster in plan.clusters:
        subprocess.run(["kubectl", "config", "unset", f"clusters.{cluster}"], stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    for user in plan.users:
        subprocess.run(["kubectl", "config", "unset", f"users.{user}"], stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)


def kubectl_config_view() -> Dict:
    result = subprocess.run(
        ["kubectl", "config", "view", "-o", "json"],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    if result.returncode != 0:
        raise RuntimeError(
            f"Unable to inspect kubeconfig: {result.stderr.strip() or result.stdout.strip()}"
        )
    return json.loads(result.stdout)


def resolve_supervisor_address(foundation_name: str, config_path: Path | None = None) -> str:
    env_address = os.environ.get("VKS_SUPERVISOR_ADDRESS")
    if env_address:
        return env_address
    foundation = get_foundation(foundation_name, path=config_path)
    if foundation.supervisor_url:
        return foundation.supervisor_url
    raise RuntimeError(
        f"VKS_SUPERVISOR_ADDRESS is not set and foundation '{foundation_name}' has no supervisor_url."
    )


def run_login(cmd: List[str], env: dict) -> subprocess.CompletedProcess:
    return subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, env=env)
