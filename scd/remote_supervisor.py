from __future__ import annotations

import json
import os
import shlex
import shutil
import subprocess
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Dict, List, Optional

from .foundations import get_foundation


@dataclass(frozen=True)
class RemoteSupervisorSettings:
    host: Optional[str]
    user: Optional[str]
    password: Optional[str]
    port: Optional[str]
    ssh_options: List[str]
    wrapper_exec: Optional[List[str]]


class RemoteSupervisorError(RuntimeError):
    pass


def resolve_remote_settings(
    foundation_name: str | None = None,
    config_path: Path | None = None,
) -> RemoteSupervisorSettings:
    foundation = None
    if foundation_name:
        foundation = get_foundation(foundation_name, path=config_path)

    host_env = foundation.supervisor_ssh.host_env if foundation else "VKS_SUPERVISOR_SSH_HOST"
    user_env = foundation.supervisor_ssh.user_env if foundation else "VKS_SUPERVISOR_SSH_USER"
    password_env = foundation.supervisor_ssh.password_env if foundation else "VKS_SUPERVISOR_SSH_PASSWORD"
    port_env = foundation.supervisor_ssh.port_env if foundation else "VKS_SUPERVISOR_SSH_PORT"
    options_env = foundation.supervisor_ssh.options_env if foundation else "VKS_SUPERVISOR_SSH_OPTIONS"
    exec_env = foundation.supervisor_ssh.exec_env if foundation else "VKS_SUPERVISOR_EXEC"

    wrapper = os.environ.get(exec_env)
    wrapper_exec = shlex.split(wrapper) if wrapper else None

    return RemoteSupervisorSettings(
        host=os.environ.get(host_env) or (foundation.supervisor_url if foundation else None),
        user=os.environ.get(user_env),
        password=os.environ.get(password_env),
        port=os.environ.get(port_env),
        ssh_options=shlex.split(os.environ.get(options_env, "")),
        wrapper_exec=wrapper_exec,
    )


def remote_host(settings: RemoteSupervisorSettings) -> Optional[str]:
    return settings.host


def remote_kubectl_json(
    *,
    kubectl_args: List[str],
    foundation_name: str | None = None,
    config_path: Path | None = None,
) -> Dict[str, Any]:
    result = remote_kubectl_run(
        kubectl_args=kubectl_args,
        foundation_name=foundation_name,
        config_path=config_path,
    )
    if result.returncode != 0:
        raise RemoteSupervisorError(classify_remote_error(clean_remote_text(result.stderr) or clean_remote_text(result.stdout)))
    stdout = extract_json_payload(result.stdout)
    try:
        return json.loads(stdout)
    except json.JSONDecodeError as exc:
        raise RemoteSupervisorError("Remote kubectl returned non-JSON output.") from exc


def remote_kubectl_preflight(
    *,
    foundation_name: str | None = None,
    config_path: Path | None = None,
) -> None:
    result = remote_kubectl_run(
        kubectl_args=["get", "--raw", "/version"],
        foundation_name=foundation_name,
        config_path=config_path,
    )
    if result.returncode != 0:
        raise RemoteSupervisorError(classify_remote_error(clean_remote_text(result.stderr) or clean_remote_text(result.stdout)))


def remote_kubectl_run(
    *,
    kubectl_args: List[str],
    foundation_name: str | None = None,
    config_path: Path | None = None,
) -> subprocess.CompletedProcess:
    settings = resolve_remote_settings(foundation_name=foundation_name, config_path=config_path)
    if settings.wrapper_exec:
        cmd = settings.wrapper_exec + ["kubectl"] + kubectl_args
        return subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)

    if not settings.host or not settings.user or not settings.password:
        raise RemoteSupervisorError(
            "VKS_SUPERVISOR_SSH_HOST, VKS_SUPERVISOR_SSH_USER, and VKS_SUPERVISOR_SSH_PASSWORD "
            "are required for kubernetes-supervisor-ssh."
        )
    if not shutil.which("sshpass"):
        raise RemoteSupervisorError("sshpass is required for kubernetes-supervisor-ssh but was not found in PATH.")

    ssh_cmd = ["sshpass", "-p", settings.password, "ssh", "-T"]
    if settings.port:
        ssh_cmd.extend(["-p", settings.port])
    ssh_cmd.extend(["-o", "StrictHostKeyChecking=no"])
    ssh_cmd.extend(settings.ssh_options)
    ssh_cmd.append(f"{settings.user}@{settings.host}")
    ssh_cmd.append(shlex.join(["kubectl"] + kubectl_args))
    return subprocess.run(ssh_cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)


def classify_remote_error(raw_error: str) -> str:
    raw_error = clean_remote_text(raw_error)
    lower = raw_error.lower()
    if "command not found" in lower and "sshpass" in lower:
        return "sshpass is required for kubernetes-supervisor-ssh but was not found in PATH."
    if "could not resolve hostname" in lower:
        return f"Supervisor SSH host could not be resolved. Original error: {raw_error}"
    if "permission denied" in lower or "authentication failed" in lower:
        return f"Supervisor SSH authentication failed. Original error: {raw_error}"
    if "connection refused" in lower or "operation timed out" in lower or "no route to host" in lower:
        return f"Supervisor SSH connection failed. Original error: {raw_error}"
    if "the connection to the server" in lower or "forbidden" in lower or "error from server" in lower:
        return f"Remote kubectl failed on the supervisor host. Original error: {raw_error}"
    return f"Unable to run remote supervisor kubectl. Original error: {raw_error}"


def clean_remote_text(text: str) -> str:
    if not text:
        return ""
    lines = []
    for line in text.splitlines():
        stripped = line.strip()
        if not stripped:
            continue
        if stripped.startswith("You are connected to the ") and stripped.endswith(" Supervisor"):
            continue
        lines.append(line)
    return "\n".join(lines).strip()


def extract_json_payload(stdout: str) -> str:
    cleaned = clean_remote_text(stdout)
    if not cleaned:
        return cleaned
    for index, char in enumerate(cleaned):
        if char in "[{":
            return cleaned[index:]
    return cleaned
