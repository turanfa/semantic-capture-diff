from __future__ import annotations

import subprocess
from dataclasses import dataclass, field
from pathlib import Path
from typing import Dict, List, Optional

try:
    import yaml
except ImportError as exc:  # pragma: no cover
    raise RuntimeError(
        "PyYAML is required to load foundation config. Install the project dependencies first."
    ) from exc


DEFAULT_SHARED_CONF_DIR = Path("/data/automation/semantic_capture_diff/conf")
DEFAULT_SHARED_FOUNDATIONS_PATH = DEFAULT_SHARED_CONF_DIR / "foundations.yaml"
LOCAL_FOUNDATIONS_PATH = Path("config/foundations.yaml")
DEFAULT_FOUNDATIONS_PATH = DEFAULT_SHARED_FOUNDATIONS_PATH


@dataclass
class ContextDiscoveryConfig:
    mode: str = "static"
    workload_include_prefix: Optional[str] = None
    workload_ns_suffix: str = "-ns"


@dataclass
class SupervisorSSHConfig:
    host_env: str = "VKS_SUPERVISOR_SSH_HOST"
    user_env: str = "VKS_SUPERVISOR_SSH_USER"
    password_env: str = "VKS_SUPERVISOR_SSH_PASSWORD"
    port_env: str = "VKS_SUPERVISOR_SSH_PORT"
    options_env: str = "VKS_SUPERVISOR_SSH_OPTIONS"
    exec_env: str = "VKS_SUPERVISOR_EXEC"


@dataclass
class VKSLoginConfig:
    user_env: str = "VKS_SERVICE_USER"
    password_env: str = "VKS_SERVICE_PASSWORD"


@dataclass
class FoundationConfig:
    name: str
    environment: str
    supervisor_url: Optional[str] = None
    supervisor_context: Optional[str] = None
    vks_login: VKSLoginConfig = field(default_factory=VKSLoginConfig)
    supervisor_ssh: SupervisorSSHConfig = field(default_factory=SupervisorSSHConfig)
    context_discovery: ContextDiscoveryConfig = field(default_factory=ContextDiscoveryConfig)
    workload_clusters: List[str] = field(default_factory=list)
    workload_ns_contexts: List[str] = field(default_factory=list)


@dataclass
class DiscoveredContexts:
    workload: List[str] = field(default_factory=list)
    workload_ns: List[str] = field(default_factory=list)
    supervisor: List[str] = field(default_factory=list)


class FoundationLookupError(RuntimeError):
    pass


def resolve_foundations_path(path: Path | None = None) -> Path:
    if path is not None:
        if not path.exists():
            raise FileNotFoundError(f"Foundation config not found: {path}")
        return path
    if DEFAULT_SHARED_FOUNDATIONS_PATH.exists():
        return DEFAULT_SHARED_FOUNDATIONS_PATH
    if LOCAL_FOUNDATIONS_PATH.exists():
        return LOCAL_FOUNDATIONS_PATH
    raise FileNotFoundError(
        f"Foundation config not found. Checked: {DEFAULT_SHARED_FOUNDATIONS_PATH}, {LOCAL_FOUNDATIONS_PATH}"
    )


def load_foundations(path: Path | None = None) -> Dict[str, FoundationConfig]:
    path = resolve_foundations_path(path)
    if not path.exists():
        raise FileNotFoundError(f"Foundation config not found: {path}")
    data = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
    items = data.get("foundations", {})
    foundations: Dict[str, FoundationConfig] = {}
    for name, entry in items.items():
        discovery = entry.get("context_discovery") or {}
        vks_login = entry.get("vks_login") or {}
        supervisor_ssh = entry.get("supervisor_ssh") or {}
        foundations[name] = FoundationConfig(
            name=name,
            environment=entry.get("environment", ""),
            supervisor_url=entry.get("supervisor_url"),
            supervisor_context=entry.get("supervisor_context"),
            vks_login=VKSLoginConfig(
                user_env=vks_login.get("user_env", "VKS_SERVICE_USER"),
                password_env=vks_login.get("password_env", "VKS_SERVICE_PASSWORD"),
            ),
            supervisor_ssh=SupervisorSSHConfig(
                host_env=supervisor_ssh.get("host_env", "VKS_SUPERVISOR_SSH_HOST"),
                user_env=supervisor_ssh.get("user_env", "VKS_SUPERVISOR_SSH_USER"),
                password_env=supervisor_ssh.get("password_env", "VKS_SUPERVISOR_SSH_PASSWORD"),
                port_env=supervisor_ssh.get("port_env", "VKS_SUPERVISOR_SSH_PORT"),
                options_env=supervisor_ssh.get("options_env", "VKS_SUPERVISOR_SSH_OPTIONS"),
                exec_env=supervisor_ssh.get("exec_env", "VKS_SUPERVISOR_EXEC"),
            ),
            context_discovery=ContextDiscoveryConfig(
                mode=discovery.get("mode", "static"),
                workload_include_prefix=discovery.get("workload_include_prefix"),
                workload_ns_suffix=discovery.get("workload_ns_suffix", "-ns"),
            ),
            workload_clusters=list(entry.get("workload_clusters", []) or []),
            workload_ns_contexts=list(entry.get("workload_ns_contexts", []) or []),
        )
    return foundations


def get_foundation(name: str, path: Path | None = None) -> FoundationConfig:
    path = resolve_foundations_path(path)
    foundations = load_foundations(path)
    if name not in foundations:
        available = ", ".join(sorted(foundations)) if foundations else "<none>"
        raise FoundationLookupError(
            f"Foundation '{name}' not found in {path}. Available foundations: {available}"
        )
    return foundations[name]


def discover_contexts(foundation: FoundationConfig) -> DiscoveredContexts:
    supervisor = foundation.supervisor_context
    discovered = DiscoveredContexts()
    need_kubectl_discovery = (
        foundation.context_discovery.mode == "kubectl-contexts"
        and foundation.context_discovery.workload_include_prefix
        and (not foundation.workload_clusters or not foundation.workload_ns_contexts)
    )
    contexts: List[str] = []
    if need_kubectl_discovery:
        contexts = list_kubectl_contexts()

    if foundation.workload_clusters:
        discovered.workload.extend(sorted(foundation.workload_clusters))
    elif foundation.context_discovery.mode == "kubectl-contexts" and foundation.context_discovery.workload_include_prefix:
        discovered.workload.extend(
            sorted(
                ctx
                for ctx in contexts
                if is_workload_context(ctx, foundation) and ctx != supervisor
            )
        )

    if foundation.workload_ns_contexts:
        discovered.workload_ns.extend(sorted(foundation.workload_ns_contexts))
    elif foundation.context_discovery.mode == "kubectl-contexts" and foundation.context_discovery.workload_include_prefix:
        discovered.workload_ns.extend(
            sorted(
                ctx
                for ctx in contexts
                if is_workload_ns_context(ctx, foundation) and ctx != supervisor
            )
        )

    if supervisor:
        discovered.supervisor.append(supervisor)
    return discovered


def list_kubectl_contexts() -> List[str]:
    result = subprocess.run(
        ["kubectl", "config", "get-contexts", "-o", "name"],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    if result.returncode != 0:
        raise RuntimeError(
            f"Unable to list kubectl contexts: {result.stderr.strip() or result.stdout.strip()}"
        )
    return [line.strip() for line in result.stdout.splitlines() if line.strip()]


def is_workload_context(context: str, foundation: FoundationConfig) -> bool:
    prefix = foundation.context_discovery.workload_include_prefix or ""
    suffix = foundation.context_discovery.workload_ns_suffix or "-ns"
    if not prefix or not context.startswith(prefix):
        return False
    if context == foundation.supervisor_context:
        return False
    if context.endswith(suffix):
        return False
    if f"{suffix}-" in context:
        return False
    return True


def is_workload_ns_context(context: str, foundation: FoundationConfig) -> bool:
    prefix = foundation.context_discovery.workload_include_prefix or ""
    suffix = foundation.context_discovery.workload_ns_suffix or "-ns"
    if not prefix or not context.startswith(prefix):
        return False
    if context == foundation.supervisor_context:
        return False
    if f"{suffix}-" in context:
        return False
    return context.endswith(suffix)


def is_foundation_related_context(context: str, foundation: FoundationConfig) -> bool:
    prefix = foundation.context_discovery.workload_include_prefix or ""
    suffix = foundation.context_discovery.workload_ns_suffix or "-ns"
    if context == foundation.supervisor_context:
        return True
    if prefix and context.startswith(prefix):
        return True
    if prefix and f"{suffix}-" in context and context.startswith(prefix):
        return True
    return False
