from __future__ import annotations

import argparse
import os
import sqlite3
import sys
from pathlib import Path

from .capture import (
    CaptureLoadError,
    BatchCaptureResult,
    KubectlAccessError,
    capture,
    capture_all,
    discover_context_groups,
    domain_for_provider,
    list_captures,
    load_capture,
    preflight_kubernetes,
    resolve_provider,
)
from .cli_output import (
    auto_diff_meta_dict,
    compare_follow_up_hints,
    format_compare_summary,
    print_auto_diff_meta,
    print_backfill_result,
    print_cleanup_summary,
    print_login_result,
    print_snapshot_summary,
    render_capture_show,
    render_persisted_diff_batch,
    summarize_batch_counts,
)
from .cli_runtime import (
    DEFAULT_SHARED_DB_PATH,
    DEFAULT_SHARED_ENV_PATH,
    DEFAULT_SHARED_OUT_PATH,
    EnvLoadResult,
    default_db_path,
    emit_startup_log,
    format_no_captures_message,
    format_no_diffs_message,
    format_no_snapshot_message,
    format_sqlite_error,
    load_runtime_env,
    resolve_capture_load_strategy,
    resolve_db_path,
)
from .cli_tables import (
    print_capture_batches_table,
    print_db_captures_table,
    print_capture_list_table,
    print_diff_batches_table,
    print_foundations_table,
    truncate,
)
from .cli_validation import validate_runtime_requirements
from .diff import diff_all_captures, diff_capture_batches, diff_captures
from .foundations import FoundationLookupError, discover_contexts, get_foundation, load_foundations, resolve_foundations_path
from .lifecycle import RETENTION_CLASSES, RUN_TYPES
from .model import DiffBatchResult
from .persistence import (
    BackfillResult,
    CleanupSelection,
    backfill_captures_from_artifacts,
    delete_cleanup,
    find_previous_comparable_batch,
    get_capture_batch_member_capture,
    get_capture_batch,
    get_capture_meta,
    get_persisted_diff_batch,
    capture_batch_id_for_capture,
    list_captures_from_db,
    list_capture_batches,
    list_diff_batches,
    mark_capture_batch_auto_diff,
    persist_capture,
    persist_diff,
    persist_diff_batch,
    select_cleanup,
)
from .remote_supervisor import resolve_remote_settings
from .report import render_json, render_json_batch, render_markdown, render_markdown_batch
from .vks_login import VKSLoginResult, login_vks

PROVIDERS = [
    "kubernetes-workload",
    "kubernetes-workload-ns",
    "kubernetes-supervisor",
    "kubernetes-supervisor-ssh",
]
DOMAINS = ["workload", "workload-ns", "supervisor", "supervisor-ssh"]


def main(argv: list[str] | None = None) -> int:
    os.umask(0o002)
    argv = list(sys.argv[1:] if argv is None else argv)
    parser = argparse.ArgumentParser(description="Semantic capture-and-diff framework")
    parser.add_argument("--env-file", type=Path, help="Load runtime secrets from this env file before running the command")
    sub = parser.add_subparsers(dest="command", required=True)

    capture_parser = sub.add_parser("capture", help="Capture a semantic cluster snapshot")
    add_common_capture_args(capture_parser)
    capture_parser.add_argument("--cluster", required=True)
    capture_parser.add_argument("--context", help="kubectl context; defaults to --cluster for Kubernetes providers")
    capture_parser.add_argument("--plugin", action="append", dest="plugins", help="Enable only this plugin/family; repeatable")
    capture_parser.add_argument("--config", type=Path)
    capture_parser.add_argument("--db", type=Path)
    capture_parser.add_argument("--no-db", action="store_true")

    capture_all_parser = sub.add_parser("capture-all", help="Capture all configured clusters for a foundation")
    capture_all_parser.add_argument("--out", type=Path, default=DEFAULT_SHARED_OUT_PATH)
    capture_all_parser.add_argument("--foundation", required=True)
    add_provider_or_domain_args(capture_all_parser, require_one=True)
    capture_all_parser.add_argument("--label")
    capture_all_parser.add_argument("--plugin", action="append", dest="plugins", help="Enable only this plugin/family; repeatable")
    capture_all_parser.add_argument("--config", type=Path)
    capture_all_parser.add_argument("--fail-fast", action="store_true")
    capture_all_parser.add_argument("--allow-partial", action="store_true")
    capture_all_parser.add_argument("--refresh-login", action="store_true")
    capture_all_parser.add_argument("--db", type=Path)
    capture_all_parser.add_argument("--no-db", action="store_true")
    capture_all_parser.add_argument("--auto-diff", action="store_true")
    capture_all_parser.add_argument("--auto-diff-on-partial", action="store_true")
    capture_all_parser.add_argument("--allow-partial-baseline", action="store_true")
    capture_all_parser.add_argument("--require-previous", action="store_true")
    add_lifecycle_args(capture_all_parser)

    snapshot_parser = sub.add_parser("snapshot", help="Create a user-friendly snapshot batch")
    snapshot_parser.add_argument("--out", type=Path, default=DEFAULT_SHARED_OUT_PATH)
    snapshot_parser.add_argument("--foundation", required=True)
    add_provider_or_domain_args(snapshot_parser, require_one=True)
    snapshot_parser.add_argument("--message")
    snapshot_parser.add_argument("--plugin", action="append", dest="plugins", help="Enable only this plugin/family; repeatable")
    snapshot_parser.add_argument("--config", type=Path)
    snapshot_parser.add_argument("--fail-fast", action="store_true")
    snapshot_parser.add_argument("--allow-partial", action="store_true")
    snapshot_parser.add_argument("--refresh-login", action="store_true")
    snapshot_parser.add_argument("--db", type=Path)
    snapshot_parser.add_argument("--no-db", action="store_true")
    snapshot_parser.add_argument("--auto-diff", action="store_true")
    snapshot_parser.add_argument("--auto-diff-on-partial", action="store_true")
    snapshot_parser.add_argument("--allow-partial-baseline", action="store_true")
    snapshot_parser.add_argument("--require-previous", action="store_true")
    add_lifecycle_args(snapshot_parser)

    snapshots_parser = sub.add_parser("snapshots", help="List available snapshot batches")
    snapshots_parser.add_argument("--out", type=Path, default=DEFAULT_SHARED_OUT_PATH)
    snapshots_parser.add_argument("--db", type=Path)
    snapshots_parser.add_argument("--foundation")
    snapshots_parser.add_argument("--domain", choices=DOMAINS)
    snapshots_parser.add_argument("--provider", choices=PROVIDERS)
    snapshots_parser.add_argument("--run-type", choices=RUN_TYPES)
    snapshots_parser.add_argument("--status")
    snapshots_parser.add_argument("--limit", type=int, default=20)
    snapshots_parser.add_argument("--all", action="store_true")

    captures_parser = sub.add_parser("captures", help="List persisted captures")
    captures_parser.add_argument("--out", type=Path, default=DEFAULT_SHARED_OUT_PATH)
    captures_parser.add_argument("--db", type=Path)
    captures_parser.add_argument("--foundation")
    captures_parser.add_argument("--domain", choices=DOMAINS)
    captures_parser.add_argument("--provider", choices=PROVIDERS)
    captures_parser.add_argument("--snapshot-id", "--capture-batch-id", dest="capture_batch_id", type=int)
    captures_parser.add_argument("--cluster")
    captures_parser.add_argument("--label")
    captures_parser.add_argument("--limit", type=int, default=20)
    captures_parser.add_argument("--all", action="store_true")
    captures_parser.add_argument("--full", action="store_true")

    capture_show_parser = sub.add_parser("capture-show", help="Show one persisted capture")
    capture_show_parser.add_argument("capture_id", nargs="?")
    capture_show_parser.add_argument("--snapshot", type=int)
    capture_show_parser.add_argument("--cluster")
    capture_show_parser.add_argument("--out", type=Path, default=DEFAULT_SHARED_OUT_PATH)
    capture_show_parser.add_argument("--db", type=Path)
    capture_show_parser.add_argument("--format", choices=["summary", "markdown", "json"], default="summary")
    capture_show_parser.add_argument("--report-file", type=Path)

    diffs_parser = sub.add_parser("diffs", help="List persisted diff batches")
    diffs_parser.add_argument("--out", type=Path, default=DEFAULT_SHARED_OUT_PATH)
    diffs_parser.add_argument("--db", type=Path)
    diffs_parser.add_argument("--foundation")
    diffs_parser.add_argument("--domain", choices=DOMAINS)
    diffs_parser.add_argument("--provider", choices=PROVIDERS)
    diffs_parser.add_argument("--limit", type=int, default=20)
    diffs_parser.add_argument("--all", action="store_true")
    diffs_parser.add_argument("--trigger-mode", choices=["manual", "auto"])
    diffs_parser.add_argument("--from-batch-id", type=int)
    diffs_parser.add_argument("--to-batch-id", type=int)

    list_foundations_parser = sub.add_parser("list-foundations", help="List configured foundations")
    list_foundations_parser.add_argument("--config", type=Path)

    discover_contexts_parser = sub.add_parser("discover-contexts", help="Discover workload, workload-ns, and supervisor contexts")
    discover_contexts_parser.add_argument("--foundation", required=True)
    discover_contexts_parser.add_argument("--config", type=Path)
    discover_contexts_parser.add_argument("--refresh-login", action="store_true")

    login_parser = sub.add_parser("login-vks", help="Refresh VKS supervisor and workload kubeconfig contexts")
    login_parser.add_argument("--foundation", required=True)
    login_parser.add_argument("--config", type=Path)
    login_parser.add_argument("--clean-existing", action="store_true")
    login_parser.add_argument("--dry-run", action="store_true")

    preflight_parser = sub.add_parser("preflight", help="Validate Kubernetes contexts before capture")
    preflight_parser.add_argument("--foundation")
    add_provider_or_domain_args(preflight_parser, require_one=True)
    preflight_parser.add_argument("--cluster")
    preflight_parser.add_argument("--context", help="kubectl context; defaults to --cluster for Kubernetes providers")
    preflight_parser.add_argument("--config", type=Path)
    preflight_parser.add_argument("--refresh-login", action="store_true")
    preflight_parser.add_argument("--fail-fast", action="store_true")

    diff_parser = sub.add_parser("diff", help="Diff any two captures")
    diff_parser.add_argument("--out", type=Path, default=DEFAULT_SHARED_OUT_PATH)
    diff_parser.add_argument("--from-capture", required=True)
    diff_parser.add_argument("--to-capture", required=True)
    diff_parser.add_argument("--format", choices=["markdown", "json"], default="markdown")
    diff_parser.add_argument("--report-file", type=Path)
    diff_parser.add_argument("--db", type=Path)
    diff_parser.add_argument("--no-db", action="store_true")
    diff_parser.add_argument("--prefer-db", action="store_true")
    diff_parser.add_argument("--strict-artifacts", action="store_true")

    diff_all_parser = sub.add_parser("diff-all", help="Diff matched captures by foundation and label")
    diff_all_parser.add_argument("--out", type=Path, default=DEFAULT_SHARED_OUT_PATH)
    diff_all_parser.add_argument("--foundation", required=True)
    add_provider_or_domain_args(diff_all_parser, require_one=True)
    diff_all_parser.add_argument("--from-label", required=True)
    diff_all_parser.add_argument("--to-label", required=True)
    diff_all_parser.add_argument("--format", choices=["markdown", "json"], default="markdown")
    diff_all_parser.add_argument("--report-file", type=Path)
    diff_all_parser.add_argument("--db", type=Path)
    diff_all_parser.add_argument("--no-db", action="store_true")
    diff_all_parser.add_argument("--prefer-db", action="store_true")
    diff_all_parser.add_argument("--strict-artifacts", action="store_true")

    diff_batches_parser = sub.add_parser("diff-batches", help="Diff two explicit capture batches")
    diff_batches_parser.add_argument("--out", type=Path, default=DEFAULT_SHARED_OUT_PATH)
    diff_batches_parser.add_argument("--from-batch-id", type=int, required=True)
    diff_batches_parser.add_argument("--to-batch-id", type=int, required=True)
    diff_batches_parser.add_argument("--format", choices=["markdown", "json"], default="markdown")
    diff_batches_parser.add_argument("--report-file", type=Path)
    diff_batches_parser.add_argument("--db", type=Path)
    diff_batches_parser.add_argument("--no-db", action="store_true")
    diff_batches_parser.add_argument("--prefer-db", action="store_true")
    diff_batches_parser.add_argument("--strict-artifacts", action="store_true")

    compare_parser = sub.add_parser("compare", help="Compare two explicit snapshot batches")
    compare_parser.add_argument("--out", type=Path, default=DEFAULT_SHARED_OUT_PATH)
    compare_parser.add_argument("--from", dest="from_batch_id", type=int, required=True)
    compare_parser.add_argument("--to", dest="to_batch_id", type=int, required=True)
    compare_parser.add_argument("--format", choices=["summary", "markdown", "json"], default="summary")
    compare_parser.add_argument("--report-file", type=Path)
    compare_parser.add_argument("--db", type=Path)
    compare_parser.add_argument("--persist", action=argparse.BooleanOptionalAction, default=True)
    compare_parser.add_argument("--force", action="store_true")
    compare_parser.add_argument("--prefer-db", action="store_true")
    compare_parser.add_argument("--strict-artifacts", action="store_true")

    diff_show_parser = sub.add_parser("diff-show", help="Show an existing persisted diff batch")
    diff_show_parser.add_argument("diff_id", type=int)
    diff_show_parser.add_argument("--out", type=Path, default=DEFAULT_SHARED_OUT_PATH)
    diff_show_parser.add_argument("--db", type=Path)
    diff_show_parser.add_argument("--format", choices=["summary", "markdown", "json"], default="summary")
    diff_show_parser.add_argument("--report-file", type=Path)

    backfill_parser = sub.add_parser("backfill-db", help="Import existing capture artifacts into SQLite")
    backfill_parser.add_argument("--out", type=Path, default=DEFAULT_SHARED_OUT_PATH)
    backfill_parser.add_argument("--db", type=Path, default=DEFAULT_SHARED_DB_PATH)

    list_parser = sub.add_parser("list", help="List captures")
    list_parser.add_argument("--out", type=Path, default=DEFAULT_SHARED_OUT_PATH)

    cleanup_parser = sub.add_parser("cleanup", help="Clean expired captures, diffs, and orphan artifacts")
    cleanup_parser.add_argument("--out", type=Path, default=DEFAULT_SHARED_OUT_PATH)
    cleanup_parser.add_argument("--db", type=Path)
    cleanup_parser.add_argument("--expired", action="store_true")
    cleanup_parser.add_argument("--older-than")
    cleanup_parser.add_argument("--run-type", choices=RUN_TYPES)
    cleanup_parser.add_argument("--retention-class", choices=RETENTION_CLASSES)
    cleanup_parser.add_argument("--orphan-artifacts", action="store_true")
    cleanup_parser.add_argument("--delete-artifacts", action="store_true")
    cleanup_parser.add_argument("--dry-run", action="store_true")

    try:
        if not argv:
            parser.print_help(sys.stdout)
            return 0
        args = parser.parse_args(argv)
        env_result = load_runtime_env(args.env_file)
        if hasattr(args, "config"):
            args.config = resolve_foundations_path(args.config)
        emit_startup_log(args, env_result)
        validate_runtime_requirements(args)
        if args.command == "capture":
            provider = resolve_provider(args.provider, args.domain)
            environment = resolve_environment(args.environment, args.foundation, args.config)
            db_path = resolve_db_path(args.db, args.no_db, args.out)
            meta, objects = capture(
                out_dir=args.out,
                environment=environment,
                foundation=args.foundation,
                provider=provider,
                cluster=args.cluster,
                label=args.label,
                plugins=args.plugins,
                kube_context=args.context,
                run_type=args.run_type,
                retention_class=args.retention_class,
                is_pinned=args.pin,
                notes=args.notes,
            )
            if db_path:
                persist_capture(db_path, meta, objects)
            print(meta.capture_id)
            return 0

        if args.command == "capture-all":
            provider = resolve_provider(args.provider, args.domain)
            db_path = resolve_db_path(args.db, args.no_db, args.out)
            login_exit = maybe_refresh_login(args.foundation, args.config, args.refresh_login)
            if login_exit == 1:
                return 1
            result = capture_all(
                out_dir=args.out,
                foundation_name=args.foundation,
                provider=provider,
                label=args.label,
                plugins=args.plugins,
                config_path=args.config,
                persist_fn=persist_capture if db_path else None,
                db_path=db_path,
                fail_fast=args.fail_fast,
                run_type=args.run_type,
                retention_class=args.retention_class,
                is_pinned=args.pin,
                notes=args.notes,
            )
            status = "OK" if not result.failed else "PARTIAL"
            print(f"status={status}")
            print(f"manifest={result.manifest_path}")
            if result.capture_batch_id is not None:
                print(f"capture_batch_id={result.capture_batch_id}")
            if result.batch_uid:
                print(f"batch_uid={result.batch_uid}")
            auto_diff_exit_code = 0
            if args.auto_diff:
                if not db_path or result.capture_batch_id is None:
                    raise ValueError("--auto-diff requires SQLite persistence from capture-all")
                auto_diff_exit_code, _auto_diff_meta = handle_auto_diff_after_capture_all(
                    out_dir=args.out,
                    db_path=db_path,
                    capture_batch_id=result.capture_batch_id,
                    auto_diff_on_partial=args.auto_diff_on_partial,
                    allow_partial_baseline=args.allow_partial_baseline,
                    require_previous=args.require_previous,
                )
            print(f"succeeded={len(result.succeeded)}")
            for item in result.succeeded:
                print(
                    f"ok cluster={item['cluster']} context={item['context']} "
                    f"capture_id={item['capture_id']} warnings={item['warnings_count']}"
                )
            print(f"failed={len(result.failed)}")
            for item in result.failed:
                print(f"failed cluster={item['cluster']} context={item['context']} error={item['error']}")
            if result.failed:
                base_code = 0 if args.allow_partial else 2
                return auto_diff_exit_code or base_code
            return auto_diff_exit_code

        if args.command == "snapshot":
            provider = resolve_provider(args.provider, args.domain)
            db_path = resolve_db_path(args.db, args.no_db, args.out)
            login_exit = maybe_refresh_login(args.foundation, args.config, args.refresh_login)
            if login_exit == 1:
                return 1
            label = args.message
            notes = args.notes or args.message
            result = capture_all(
                out_dir=args.out,
                foundation_name=args.foundation,
                provider=provider,
                label=label,
                plugins=args.plugins,
                config_path=args.config,
                persist_fn=persist_capture if db_path else None,
                db_path=db_path,
                fail_fast=args.fail_fast,
                run_type=args.run_type or "manual",
                retention_class=args.retention_class,
                is_pinned=args.pin,
                notes=notes,
            )
            auto_diff_meta: dict[str, str | int | None] | None = None
            auto_diff_exit_code = 0
            created_at = ""
            if args.auto_diff:
                if not db_path or result.capture_batch_id is None:
                    raise ValueError("--auto-diff requires SQLite persistence from snapshot")
                auto_diff_exit_code, auto_diff_meta = handle_auto_diff_after_capture_all(
                    out_dir=args.out,
                    db_path=db_path,
                    capture_batch_id=result.capture_batch_id,
                    auto_diff_on_partial=args.auto_diff_on_partial,
                    allow_partial_baseline=args.allow_partial_baseline,
                    require_previous=args.require_previous,
                    emit_summary=False,
                )
            if db_path and result.capture_batch_id is not None:
                created_at = get_capture_batch(db_path, result.capture_batch_id).created_at
            print_snapshot_summary(
                result,
                provider=provider,
                domain=domain_for_provider(provider),
                created_at=created_at,
                auto_diff_meta=auto_diff_meta,
            )
            if result.failed:
                base_code = 0 if args.allow_partial else 2
                return auto_diff_exit_code or base_code
            return auto_diff_exit_code

        if args.command == "snapshots":
            db_path = args.db or default_db_path(args.out)
            rows = list_capture_batches(
                db_path,
                foundation=args.foundation,
                domain=args.domain,
                provider=args.provider,
                run_type=args.run_type,
                status=args.status,
                limit=args.limit,
                all_rows=args.all,
            )
            if not rows:
                print(format_no_snapshot_message(db_path, explicit_db=args.db is not None), file=sys.stderr)
                return 1
            print_capture_batches_table(rows)
            return 0

        if args.command == "captures":
            db_path = args.db or default_db_path(args.out)
            rows = list_captures_from_db(
                db_path,
                foundation=args.foundation,
                domain=args.domain,
                provider=args.provider,
                capture_batch_id=args.capture_batch_id,
                cluster=args.cluster,
                label=args.label,
                limit=args.limit,
                all_rows=args.all,
            )
            if not rows:
                print(format_no_captures_message(db_path, explicit_db=args.db is not None), file=sys.stderr)
                return 1
            print_db_captures_table(rows, full=args.full)
            return 0

        if args.command == "capture-show":
            db_path = args.db or default_db_path(args.out)
            if args.capture_id:
                if args.snapshot is not None or args.cluster:
                    raise ValueError("Use either CAPTURE_ID or --snapshot with --cluster.")
                meta = get_capture_meta(db_path, args.capture_id)
            else:
                if args.snapshot is None or not args.cluster:
                    raise ValueError("Use CAPTURE_ID or provide both --snapshot and --cluster.")
                meta = get_capture_batch_member_capture(
                    db_path,
                    capture_batch_id=args.snapshot,
                    cluster=args.cluster,
                )
            capture_batch_id = capture_batch_id_for_capture(db_path, meta.capture_id)
            _meta, objects = load_capture(
                args.out,
                meta.capture_id,
                db_path=db_path,
                strategy="db-first",
            )
            output = render_capture_show(
                meta,
                objects,
                capture_batch_id=capture_batch_id,
                output_format=args.format,
            )
            if args.report_file:
                args.report_file.parent.mkdir(parents=True, exist_ok=True)
                args.report_file.write_text(output, encoding="utf-8")
            else:
                print(output, end="")
            return 0

        if args.command == "diffs":
            db_path = args.db or default_db_path(args.out)
            rows = list_diff_batches(
                db_path,
                foundation=args.foundation,
                domain=args.domain,
                provider=args.provider,
                trigger_mode=args.trigger_mode,
                from_batch_id=args.from_batch_id,
                to_batch_id=args.to_batch_id,
                limit=args.limit,
                all_rows=args.all,
            )
            if not rows:
                print(format_no_diffs_message(db_path, explicit_db=args.db is not None), file=sys.stderr)
                return 1
            print_diff_batches_table(rows)
            return 0

        if args.command == "list-foundations":
            foundations = load_foundations(args.config)
            rows: list[list[str]] = []
            for name in sorted(foundations):
                foundation = foundations[name]
                workload_count = len(foundation.workload_clusters or [])
                workload_ns_count = len(foundation.workload_ns_contexts or [])
                if foundation.context_discovery.mode == "kubectl-contexts" and not (workload_count or workload_ns_count):
                    try:
                        discovered = discover_contexts(foundation)
                        workload_count = len(discovered.workload)
                        workload_ns_count = len(discovered.workload_ns)
                    except RuntimeError:
                        pass
                rows.append(
                    [
                        name,
                        foundation.environment,
                        truncate(foundation.supervisor_context or "", 42),
                        str(workload_count),
                        str(workload_ns_count),
                    ]
                )
            print_foundations_table(rows)
            return 0

        if args.command == "discover-contexts":
            login_exit = maybe_refresh_login(args.foundation, args.config, args.refresh_login)
            if login_exit == 1:
                return 1
            contexts = discover_context_groups(args.foundation, config_path=args.config)
            print("workload:")
            for ctx in contexts.workload:
                print(f"  - {ctx}")
            print("workload-ns:")
            for ctx in contexts.workload_ns:
                print(f"  - {ctx}")
            print("supervisor:")
            for ctx in contexts.supervisor:
                print(f"  - {ctx}")
            return 0 if login_exit in (None, 0) else 2

        if args.command == "login-vks":
            if args.dry_run and not args.clean_existing:
                raise ValueError("--dry-run requires --clean-existing")
            result = login_vks(
                foundation_name=args.foundation,
                config_path=args.config,
                clean_existing=args.clean_existing,
                dry_run=args.dry_run,
            )
            print_login_result(result)
            return result.exit_code

        if args.command == "preflight":
            provider = resolve_provider(args.provider, args.domain)
            if args.refresh_login and args.foundation:
                login_exit = maybe_refresh_login(args.foundation, args.config, True)
                if login_exit == 1:
                    return 1
            result = preflight_kubernetes(
                foundation_name=args.foundation,
                provider=provider,
                cluster=args.cluster,
                kube_context=args.context,
                config_path=args.config,
                fail_fast=args.fail_fast,
            )
            if not result.succeeded and not result.failed:
                domain = args.domain or domain_for_provider(provider)
                print(
                    f"No targets found for foundation={args.foundation} provider={provider} domain={domain}",
                    file=sys.stderr,
                )
                return 1
            status = "OK" if not result.failed else "PARTIAL"
            print(f"status={status}")
            print(f"succeeded={len(result.succeeded)}")
            for target in result.succeeded:
                print(f"ok cluster={target['cluster']} context={target['context']}")
            print(f"failed={len(result.failed)}")
            for target in result.failed:
                print(f"failed cluster={target['cluster']} context={target['context']} error={target['error']}")
            return 0 if not result.failed else 2

        if args.command == "diff":
            db_path = resolve_db_path(args.db, args.no_db, args.out)
            capture_load_strategy = resolve_capture_load_strategy(
                no_db=args.no_db,
                strict_artifacts=args.strict_artifacts,
                prefer_db=args.prefer_db,
                db_path=db_path,
            )
            from_meta, from_objects = load_capture(
                args.out,
                args.from_capture,
                db_path=db_path,
                strategy=capture_load_strategy,
            )
            to_meta, to_objects = load_capture(
                args.out,
                args.to_capture,
                db_path=db_path,
                strategy=capture_load_strategy,
            )
            result = diff_captures(from_meta, from_objects, to_meta, to_objects)
            output = render_json(result) if args.format == "json" else render_markdown(result)
            if args.report_file:
                args.report_file.parent.mkdir(parents=True, exist_ok=True)
                args.report_file.write_text(output, encoding="utf-8")
            else:
                print(output, end="")
            if db_path:
                persist_diff(db_path, result)
            return 0

        if args.command == "diff-all":
            db_path = resolve_db_path(args.db, args.no_db, args.out)
            provider = resolve_provider(args.provider, args.domain)
            capture_load_strategy = resolve_capture_load_strategy(
                no_db=args.no_db,
                strict_artifacts=args.strict_artifacts,
                prefer_db=args.prefer_db,
                db_path=db_path,
            )
            batch = diff_all_captures(
                out_dir=args.out,
                foundation=args.foundation,
                provider=provider,
                from_label=args.from_label,
                to_label=args.to_label,
                db_path=db_path,
                capture_load_strategy=capture_load_strategy,
            )
            print(f"selection_source={batch.selection_source}", file=sys.stderr)
            print(f"selection_reason={batch.selection_reason}", file=sys.stderr)
            output = render_json_batch(batch) if args.format == "json" else render_markdown_batch(batch)
            if args.report_file:
                args.report_file.parent.mkdir(parents=True, exist_ok=True)
                args.report_file.write_text(output, encoding="utf-8")
            else:
                print(output, end="")
            if db_path:
                persist_diff_batch(db_path, batch)
            return 0

        if args.command == "diff-batches":
            db_path = resolve_db_path(args.db, args.no_db, args.out)
            if not db_path:
                raise ValueError("diff-batches requires SQLite persistence. Do not use --no-db.")
            capture_load_strategy = resolve_capture_load_strategy(
                no_db=args.no_db,
                strict_artifacts=args.strict_artifacts,
                prefer_db=args.prefer_db,
                db_path=db_path,
            )
            batch = diff_capture_batches(
                out_dir=args.out,
                from_batch_id=args.from_batch_id,
                to_batch_id=args.to_batch_id,
                db_path=db_path,
                capture_load_strategy=capture_load_strategy,
            )
            print(f"selection_source={batch.selection_source}", file=sys.stderr)
            print(f"selection_reason={batch.selection_reason}", file=sys.stderr)
            output = render_json_batch(batch) if args.format == "json" else render_markdown_batch(batch)
            if args.report_file:
                args.report_file.parent.mkdir(parents=True, exist_ok=True)
                args.report_file.write_text(output, encoding="utf-8")
            else:
                print(output, end="")
            persist_diff_batch(db_path, batch)
            return 0

        if args.command == "compare":
            db_path = args.db or default_db_path(args.out)
            from_batch = get_capture_batch(db_path, args.from_batch_id)
            to_batch = get_capture_batch(db_path, args.to_batch_id)
            if not args.force:
                comparable = (
                    from_batch.foundation == to_batch.foundation
                    and from_batch.provider == to_batch.provider
                    and (from_batch.domain or "") == (to_batch.domain or "")
                )
                if not comparable:
                    raise ValueError(
                        "Snapshot batches belong to different foundation/provider/domain streams. "
                        "Use --force to compare them explicitly."
                    )
            capture_load_strategy = resolve_capture_load_strategy(
                no_db=False,
                strict_artifacts=args.strict_artifacts,
                prefer_db=args.prefer_db,
                db_path=db_path,
            )
            batch = diff_capture_batches(
                out_dir=args.out,
                from_batch_id=args.from_batch_id,
                to_batch_id=args.to_batch_id,
                db_path=db_path,
                capture_load_strategy=capture_load_strategy,
            )
            batch.trigger_mode = "manual"
            batch.comparison_scope = "foundation+provider+domain"
            persisted_batch_diff_id: int | None = None
            if args.persist:
                persisted_batch_diff_id = persist_diff_batch(db_path, batch)
            if args.format == "summary":
                summary_output = format_compare_summary(batch, persisted_batch_diff_id)
                if args.report_file:
                    args.report_file.parent.mkdir(parents=True, exist_ok=True)
                    args.report_file.write_text(summary_output, encoding="utf-8")
                else:
                    print(summary_output, end="")
            else:
                output = render_json_batch(batch) if args.format == "json" else render_markdown_batch(batch)
                if args.report_file:
                    args.report_file.parent.mkdir(parents=True, exist_ok=True)
                    args.report_file.write_text(output, encoding="utf-8")
                else:
                    print(output, end="")
            if args.format == "summary":
                print(compare_follow_up_hints(batch, persisted_batch_diff_id), end="")
            return 0

        if args.command == "diff-show":
            db_path = args.db or default_db_path(args.out)
            persisted = get_persisted_diff_batch(db_path, args.diff_id)
            output = render_persisted_diff_batch(persisted, output_format=args.format)
            if args.report_file:
                args.report_file.parent.mkdir(parents=True, exist_ok=True)
                args.report_file.write_text(output, encoding="utf-8")
            else:
                print(output, end="")
            return 0

        if args.command == "backfill-db":
            result = backfill_captures_from_artifacts(
                out_dir=args.out,
                db_path=args.db,
                list_captures_fn=list_captures,
                load_capture_fn=load_capture,
            )
            print_backfill_result(result, db_path=args.db)
            return 0 if not result.failed else 2

        if args.command == "list":
            print_capture_list_table(list_captures(args.out))
            return 0

        if args.command == "cleanup":
            db_path = args.db or default_db_path(args.out)
            selection = select_cleanup(
                db_path=db_path,
                out_dir=args.out,
                expired=args.expired,
                older_than=args.older_than,
                run_type=args.run_type,
                retention_class=args.retention_class,
                orphan_artifacts=args.orphan_artifacts,
            )
            print_cleanup_summary(selection, delete_artifacts=args.delete_artifacts, dry_run=args.dry_run)
            if not args.dry_run:
                delete_cleanup(
                    db_path=db_path,
                    selection=selection,
                    delete_artifacts=args.delete_artifacts,
                )
            return 0
    except sqlite3.Error as exc:
        print(format_sqlite_error(exc), file=sys.stderr)
        return 1
    except (FoundationLookupError, FileNotFoundError, ValueError, KubectlAccessError, CaptureLoadError, RuntimeError) as exc:
        print(str(exc), file=sys.stderr)
        return 1

    return 2


def maybe_refresh_login(foundation: str, config: Path, refresh_login: bool) -> int | None:
    if not refresh_login:
        return None
    result = login_vks(foundation_name=foundation, config_path=config)
    print_login_result(result)
    return result.exit_code


def handle_auto_diff_after_capture_all(
    *,
    out_dir: Path,
    db_path: Path,
    capture_batch_id: int,
    auto_diff_on_partial: bool,
    allow_partial_baseline: bool,
    require_previous: bool,
    emit_summary: bool = True,
) -> tuple[int, dict[str, str | int | None]]:
    current = get_capture_batch(db_path, capture_batch_id)
    comparison_scope = "foundation+provider+domain"

    if current.status == "failed":
        reason = "current_batch_failed"
        mark_capture_batch_auto_diff(
            db_path,
            capture_batch_id=capture_batch_id,
            previous_comparable_batch_id=None,
            auto_diff_status="skipped",
            auto_diff_batch_id=None,
            auto_diff_reason=reason,
            comparison_scope=comparison_scope,
        )
        meta = auto_diff_meta_dict("skipped", None, None, reason, None)
        if emit_summary:
            print_auto_diff_meta(meta)
        return 0, meta

    if current.status == "partial" and not auto_diff_on_partial:
        reason = "current_batch_partial"
        mark_capture_batch_auto_diff(
            db_path,
            capture_batch_id=capture_batch_id,
            previous_comparable_batch_id=None,
            auto_diff_status="skipped",
            auto_diff_batch_id=None,
            auto_diff_reason=reason,
            comparison_scope=comparison_scope,
        )
        meta = auto_diff_meta_dict("skipped", None, None, reason, None)
        if emit_summary:
            print_auto_diff_meta(meta)
        return 0, meta

    previous = find_previous_comparable_batch(
        db_path,
        capture_batch_id,
        allow_partial_baseline=allow_partial_baseline,
    )
    if previous is None:
        reason = "no_previous_comparable_batch"
        mark_capture_batch_auto_diff(
            db_path,
            capture_batch_id=capture_batch_id,
            previous_comparable_batch_id=None,
            auto_diff_status="skipped",
            auto_diff_batch_id=None,
            auto_diff_reason=reason,
            comparison_scope=comparison_scope,
        )
        meta = auto_diff_meta_dict("skipped", None, None, reason, None)
        if emit_summary:
            print_auto_diff_meta(meta)
        return (1 if require_previous else 0), meta

    try:
        mark_capture_batch_auto_diff(
            db_path,
            capture_batch_id=capture_batch_id,
            previous_comparable_batch_id=previous.capture_batch_id,
            auto_diff_status="pending",
            auto_diff_batch_id=None,
            auto_diff_reason="auto_diff_started",
            comparison_scope=comparison_scope,
        )
        batch = diff_capture_batches(
            out_dir=out_dir,
            from_batch_id=previous.capture_batch_id,
            to_batch_id=capture_batch_id,
            db_path=db_path,
            capture_load_strategy="db-first",
        )
        batch.selection_source = "db"
        batch.selection_reason = "db:auto_diff"
        batch.trigger_mode = "auto"
        batch.comparison_scope = comparison_scope
        diff_batch_id = persist_diff_batch(db_path, batch)
        summary = summarize_batch_counts(batch)
        mark_capture_batch_auto_diff(
            db_path,
            capture_batch_id=capture_batch_id,
            previous_comparable_batch_id=previous.capture_batch_id,
            auto_diff_status="created",
            auto_diff_batch_id=diff_batch_id,
            auto_diff_reason="auto_diff_created",
            comparison_scope=comparison_scope,
        )
        meta = auto_diff_meta_dict("created", previous.capture_batch_id, diff_batch_id, "auto_diff_created", summary)
        if emit_summary:
            print_auto_diff_meta(meta)
        return 0, meta
    except Exception as exc:
        mark_capture_batch_auto_diff(
            db_path,
            capture_batch_id=capture_batch_id,
            previous_comparable_batch_id=previous.capture_batch_id,
            auto_diff_status="failed",
            auto_diff_batch_id=None,
            auto_diff_reason=str(exc),
            comparison_scope=comparison_scope,
        )
        meta = auto_diff_meta_dict("failed", previous.capture_batch_id, None, str(exc), None)
        if emit_summary:
            print_auto_diff_meta(meta)
        return 1, meta


def add_common_capture_args(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--out", type=Path, default=DEFAULT_SHARED_OUT_PATH)
    parser.add_argument("--environment")
    parser.add_argument("--foundation")
    add_provider_or_domain_args(parser, require_one=True)
    parser.add_argument("--label")
    add_lifecycle_args(parser)


def resolve_environment(environment: str | None, foundation: str | None, config: Path) -> str:
    if environment:
        return environment
    if foundation:
        return get_foundation(foundation, path=config).environment
    raise ValueError("--environment is required when --foundation is not provided")


def add_provider_or_domain_args(parser: argparse.ArgumentParser, require_one: bool) -> None:
    parser.add_argument("--provider", choices=PROVIDERS)
    parser.add_argument("--domain", choices=DOMAINS)
    if require_one:
        parser.epilog = "Provide either --provider or --domain."


def add_lifecycle_args(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--run-type", choices=RUN_TYPES)
    parser.add_argument("--retention-class", choices=RETENTION_CLASSES)
    parser.add_argument("--pin", action="store_true")
    parser.add_argument("--notes")

if __name__ == "__main__":
    sys.exit(main())
