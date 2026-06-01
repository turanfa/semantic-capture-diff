from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Optional
from zoneinfo import ZoneInfo


LOCAL_TIMEZONE = ZoneInfo("Europe/Istanbul")
RUN_TYPES = ("test", "manual", "maintenance", "scheduled")
RETENTION_CLASSES = ("short", "normal", "long", "keep")
RETENTION_PERIODS = {
    "short": timedelta(days=14),
    "normal": timedelta(days=90),
    "long": timedelta(days=365),
    "keep": None,
}


@dataclass(frozen=True)
class LifecyclePolicy:
    run_type: str
    retention_class: str
    expires_at: Optional[str]
    is_pinned: bool
    notes: Optional[str]


def local_now() -> datetime:
    return datetime.now(LOCAL_TIMEZONE)


def resolve_lifecycle(
    *,
    timestamp: Optional[datetime] = None,
    label: Optional[str] = None,
    run_type: Optional[str] = None,
    retention_class: Optional[str] = None,
    is_pinned: bool = False,
    notes: Optional[str] = None,
) -> LifecyclePolicy:
    effective_run_type = run_type or "manual"
    if effective_run_type not in RUN_TYPES:
        raise ValueError(f"Unsupported run_type: {effective_run_type}")

    effective_retention = retention_class or infer_retention_class(
        run_type=effective_run_type,
        label=label,
    )
    if effective_retention not in RETENTION_CLASSES:
        raise ValueError(f"Unsupported retention_class: {effective_retention}")

    current = timestamp or local_now()
    expiry = compute_expiry(current, effective_retention)
    return LifecyclePolicy(
        run_type=effective_run_type,
        retention_class=effective_retention,
        expires_at=expiry.isoformat(timespec="seconds") if expiry else None,
        is_pinned=is_pinned,
        notes=notes,
    )


def infer_retention_class(*, run_type: str, label: Optional[str]) -> str:
    if run_type == "maintenance":
        return "long"
    label_text = (label or "").lower()
    if any(token in label_text for token in ("test", "dev", "smoke")):
        return "short"
    return "normal"


def compute_expiry(timestamp: datetime, retention_class: str) -> Optional[datetime]:
    period = RETENTION_PERIODS[retention_class]
    if period is None:
        return None
    return timestamp + period


def parse_timestamp(value: str) -> datetime:
    return datetime.fromisoformat(value)


def parse_age_spec(value: str) -> timedelta:
    if not value:
        raise ValueError("Age specification is required.")
    unit = value[-1].lower()
    amount = int(value[:-1])
    if unit == "d":
        return timedelta(days=amount)
    if unit == "h":
        return timedelta(hours=amount)
    raise ValueError("Unsupported age format. Use values like 30d or 12h.")
