from __future__ import annotations

from .cli_runtime import format_operator_timestamp
from .model import CaptureMeta


def truncate(value: str, width: int) -> str:
    if len(value) <= width:
        return value
    if width <= 3:
        return value[:width]
    return value[: width - 3] + "..."


def print_table(headers: list[str], rows: list[list[str]]) -> None:
    widths = [len(header) for header in headers]
    for row in rows:
        for idx, value in enumerate(row):
            widths[idx] = min(max(widths[idx], len(value)), 40)
    fmt = " | ".join(f"{{:<{width}}}" for width in widths)
    print(fmt.format(*headers))
    print("-+-".join("-" * width for width in widths))
    for row in rows:
        print(fmt.format(*[truncate(value, widths[idx]) for idx, value in enumerate(row)]))


def print_capture_batches_table(rows) -> None:
    headers = ["ID", "DATE", "FOUNDATION", "DOMAIN", "PROVIDER", "STATUS", "CAPTURES", "FAILED", "RUN_TYPE", "LABEL"]
    table_rows = []
    for row in rows:
        table_rows.append(
            [
                str(row.capture_batch_id),
                format_operator_timestamp(row.created_at),
                row.foundation,
                row.domain or "",
                row.provider,
                row.status,
                str(row.capture_count),
                str(row.failed_count),
                row.run_type,
                truncate(row.label or "", 36),
            ]
        )
    print_table(headers, table_rows)


def print_diff_batches_table(rows: list[dict[str, object]]) -> None:
    headers = [
        "DIFF_ID", "DATE", "FOUNDATION", "DOMAIN", "PROVIDER", "FROM_SNAPSHOT", "TO_SNAPSHOT",
        "MATCHED", "CRIT", "WARN", "INFO", "RECOVERED", "TRIGGER", "FROM_LABEL", "TO_LABEL",
    ]
    table_rows: list[list[str]] = []
    for row in rows:
        table_rows.append(
            [
                str(row["batch_diff_id"]),
                format_operator_timestamp(str(row["created_at"])),
                str(row["foundation"]),
                str(row.get("domain") or ""),
                str(row["provider"]),
                str(row.get("from_capture_batch_id") or ""),
                str(row.get("to_capture_batch_id") or ""),
                str(row["matched_count"]),
                str(row["critical_total"]),
                str(row["warning_total"]),
                str(row["info_total"]),
                str(row["recovered_total"]),
                str(row.get("trigger_mode") or "manual"),
                truncate(str(row.get("from_label") or ""), 24),
                truncate(str(row.get("to_label") or ""), 24),
            ]
        )
    print_table(headers, table_rows)


def print_capture_list_table(captures: list[CaptureMeta]) -> None:
    rows: list[list[str]] = []
    for meta in captures:
        rows.append(
            [
                truncate(meta.capture_id, 28),
                format_operator_timestamp(meta.timestamp),
                meta.foundation or "",
                meta.domain or "",
                meta.provider,
                truncate(meta.cluster, 28),
                meta.run_type or "",
                truncate(meta.label or "", 32),
            ]
        )
    print_table(
        ["CAPTURE_ID", "DATE", "FOUNDATION", "DOMAIN", "PROVIDER", "CLUSTER", "RUN_TYPE", "LABEL"],
        rows,
    )


def print_db_captures_table(rows: list[dict[str, object]], *, full: bool = False) -> None:
    headers = ["SNAPSHOT", "CAPTURE_ID", "DATE", "FOUNDATION", "DOMAIN", "PROVIDER", "CLUSTER", "RUN_TYPE", "LABEL"]
    table_rows: list[list[str]] = []
    for row in rows:
        capture_id = str(row["capture_id"])
        table_rows.append(
            [
                str(row.get("capture_batch_id") or ""),
                capture_id if full else truncate(capture_id, 28),
                format_operator_timestamp(str(row["timestamp"])),
                str(row.get("foundation") or ""),
                str(row.get("domain") or ""),
                str(row["provider"]),
                truncate(str(row["cluster"]), 36),
                str(row.get("run_type") or ""),
                truncate(str(row.get("label") or ""), 28),
            ]
        )
    if not full:
        print_table(headers, table_rows)
        return
    widths = [len(header) for header in headers]
    for row in table_rows:
        for idx, value in enumerate(row):
            widths[idx] = max(widths[idx], len(value))
    fmt = " | ".join(f"{{:<{width}}}" for width in widths)
    print(fmt.format(*headers))
    print("-+-".join("-" * width for width in widths))
    for row in table_rows:
        print(fmt.format(*row))


def print_foundations_table(rows: list[list[str]]) -> None:
    print_table(["FOUNDATION", "ENV", "SUPERVISOR_CONTEXT", "WORKLOAD", "WORKLOAD_NS"], rows)
