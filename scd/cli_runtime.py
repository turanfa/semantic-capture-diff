from __future__ import annotations

import os
import sqlite3
import sys
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from zoneinfo import ZoneInfo


DEFAULT_SHARED_ROOT = Path("/data/automation/semantic_capture_diff")
DEFAULT_SHARED_OUT_PATH = DEFAULT_SHARED_ROOT / "out"
DEFAULT_SHARED_DB_PATH = DEFAULT_SHARED_OUT_PATH / "scd.db"
DEFAULT_SHARED_ENV_PATH = DEFAULT_SHARED_ROOT / "conf" / "scd.env"
OPERATOR_TIMEZONE = ZoneInfo("Europe/Istanbul")


@dataclass
class EnvLoadResult:
    path: Path | None
    default_checked: Path
    loaded_count: int = 0
    preserved_count: int = 0
    status: str = "not_found_default"


def default_db_path(out_dir: Path) -> Path:
    return out_dir / "scd.db"


def resolve_db_path(path: Path | None, no_db: bool, out_dir: Path) -> Path | None:
    if no_db:
        return None
    return path or default_db_path(out_dir)


def resolve_capture_load_strategy(
    *,
    no_db: bool,
    strict_artifacts: bool,
    prefer_db: bool,
    db_path: Path | None,
) -> str:
    if strict_artifacts or no_db:
        return "artifact-only"
    if db_path and db_path.exists():
        return "db-first"
    if prefer_db:
        return "db-first"
    return "artifact-only"


def load_runtime_env(explicit_path: Path | None) -> EnvLoadResult:
    if explicit_path is not None:
        if not explicit_path.exists():
            raise FileNotFoundError(f"Env file not found: {explicit_path}")
        path = explicit_path
    elif DEFAULT_SHARED_ENV_PATH.exists():
        path = DEFAULT_SHARED_ENV_PATH
    else:
        return EnvLoadResult(path=None, default_checked=DEFAULT_SHARED_ENV_PATH, status="not_found_default")

    result = EnvLoadResult(path=path, default_checked=DEFAULT_SHARED_ENV_PATH, status="loaded")
    for raw_line in path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith("export "):
            line = line[len("export ") :].strip()
        if "=" not in line:
            continue
        key, value = line.split("=", 1)
        key = key.strip()
        value = value.strip()
        if len(value) >= 2 and value[0] == value[-1] and value[0] in {"'", '"'}:
            value = value[1:-1]
        if not key:
            continue
        if key in os.environ:
            result.preserved_count += 1
            continue
        os.environ[key] = value
        result.loaded_count += 1
    result.status = f"loaded:{result.loaded_count}:preserved:{result.preserved_count}"
    return result


def emit_startup_log(args, env_result: EnvLoadResult) -> None:
    if hasattr(args, "config"):
        print(f"config_file={args.config}", file=sys.stderr)
    if env_result.path is not None:
        print(f"env_file={env_result.path}", file=sys.stderr)
    else:
        print(f"env_file=<none>; default_checked={env_result.default_checked}", file=sys.stderr)
    print(f"env_status={env_result.status}", file=sys.stderr)


def format_sqlite_error(exc: sqlite3.Error) -> str:
    message = str(exc)
    if "no such table" in message or "no such column" in message:
        return (
            "DB schema is older or migration did not run. "
            "Run any scd command that initializes DB or run backfill/init."
        )
    if "unable to open database file" in message or "disk I/O error" in message or "access permission denied" in message:
        return f"Cannot access SQLite DB: {message}"
    return f"SQLite error: {message}"


def format_no_snapshot_message(db_path: Path, *, explicit_db: bool) -> str:
    if not explicit_db and db_path == DEFAULT_SHARED_DB_PATH and not db_path.exists():
        return (
            f"Shared DB not found: {db_path}\n"
            "Run `scd snapshot ...` first or provide --db PATH"
        )
    return "No snapshots found. Run `scd snapshot ...` first."


def format_no_diffs_message(db_path: Path, *, explicit_db: bool) -> str:
    if not explicit_db and db_path == DEFAULT_SHARED_DB_PATH and not db_path.exists():
        return (
            f"Shared DB not found: {db_path}\n"
            "Run `scd snapshot ...` first or provide --db PATH"
        )
    return "No diffs found. Run `scd compare --from A --to B` or `scd snapshot --auto-diff` first."


def format_no_captures_message(db_path: Path, *, explicit_db: bool) -> str:
    if not explicit_db and db_path == DEFAULT_SHARED_DB_PATH and not db_path.exists():
        return (
            f"Shared DB not found: {db_path}\n"
            "Run `scd snapshot ...` first or provide --db PATH"
        )
    return "No captures found. Run `scd snapshot ...` first."


def format_operator_timestamp(value: str | None) -> str:
    if not value:
        return ""
    candidate = value.strip()
    if candidate.endswith("Z"):
        candidate = candidate[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(candidate)
    except ValueError:
        return value
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    local = dt.astimezone(OPERATOR_TIMEZONE)
    return local.isoformat(sep=" ", timespec="minutes")
