from __future__ import annotations

import os
from pathlib import Path

from .capture import resolve_provider
from .cli_runtime import DEFAULT_SHARED_ENV_PATH
from .foundations import get_foundation
from .remote_supervisor import resolve_remote_settings


def validate_runtime_requirements(args) -> None:
    if args.command == "login-vks":
        if not getattr(args, "dry_run", False):
            validate_vks_login_env(
                foundation_name=getattr(args, "foundation", None),
                config_path=getattr(args, "config", None),
            )
    elif getattr(args, "refresh_login", False):
        validate_vks_login_env(
            foundation_name=getattr(args, "foundation", None),
            config_path=getattr(args, "config", None),
        )

    if args.command in {"capture", "capture-all", "snapshot", "preflight"}:
        provider = resolve_provider(getattr(args, "provider", None), getattr(args, "domain", None))
        if provider == "kubernetes-supervisor-ssh":
            validate_supervisor_ssh_env(
                foundation_name=getattr(args, "foundation", None),
                config_path=getattr(args, "config", None),
            )


def validate_vks_login_env(
    *,
    foundation_name: str | None,
    config_path: Path | None,
) -> None:
    if foundation_name:
        foundation = get_foundation(foundation_name, path=config_path)
        user_name = foundation.vks_login.user_env
        password_name = foundation.vks_login.password_env
    else:
        user_name = "VKS_SERVICE_USER"
        password_name = "VKS_SERVICE_PASSWORD"
    missing = [name for name in (user_name, password_name) if not os.environ.get(name)]
    if missing:
        raise RuntimeError(
            "Missing required runtime environment variables: "
            f"{', '.join(missing)}.\n"
            "Provide them via process environment or --env-file.\n"
            f"Default env file path is {DEFAULT_SHARED_ENV_PATH}."
        )


def validate_supervisor_ssh_env(
    *,
    foundation_name: str | None,
    config_path: Path | None,
) -> None:
    foundation = get_foundation(foundation_name, path=config_path) if foundation_name else None
    settings = resolve_remote_settings(foundation_name=foundation_name, config_path=config_path)
    if settings.wrapper_exec:
        return

    if foundation:
        host_name = foundation.supervisor_ssh.host_env
        user_name = foundation.supervisor_ssh.user_env
        password_name = foundation.supervisor_ssh.password_env
        exec_name = foundation.supervisor_ssh.exec_env
    else:
        host_name = "VKS_SUPERVISOR_SSH_HOST"
        user_name = "VKS_SUPERVISOR_SSH_USER"
        password_name = "VKS_SUPERVISOR_SSH_PASSWORD"
        exec_name = "VKS_SUPERVISOR_EXEC"

    missing = []
    if not os.environ.get(host_name):
        missing.append(host_name)
    if not os.environ.get(user_name):
        missing.append(user_name)
    if not os.environ.get(password_name):
        missing.append(password_name)
    if missing:
        raise RuntimeError(
            "Missing required runtime environment variables: "
            f"{', '.join(missing)}.\n"
            f"Provide {exec_name} or these variables via process environment or --env-file.\n"
            f"Default env file path is {DEFAULT_SHARED_ENV_PATH}."
        )
