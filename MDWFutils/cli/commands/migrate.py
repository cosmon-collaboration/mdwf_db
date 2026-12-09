"""CLI subcommands for MongoDB-to-PostgreSQL Lakehouse snapshot migration."""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path

from ...backends import get_backend
from ...migrate import (
    DEFAULT_SITE,
    DEFAULT_WORKSPACE,
    read_snapshot_jsonl_gz,
    transform_v1_snapshot,
    verify_backend_against_snapshot,
    write_snapshot_jsonl_gz,
)


def _cmd_export_mongo(args: argparse.Namespace) -> int:
    mongo_url = args.mongo_url or os.getenv("MDWF_DB_URL")
    if not mongo_url or not mongo_url.startswith(("mongodb://", "mongodb+srv://")):
        print("ERROR: Set MDWF_DB_URL (or pass --mongo-url) to a MongoDB connection string.")
        return 1

    output_path = Path(args.output).expanduser().resolve()
    backend = get_backend(mongo_url, validate_connection=True, ensure_indexes=False)
    try:
        if not hasattr(backend, "export_v1_snapshot"):
            print("ERROR: Selected backend does not support export_v1_snapshot().")
            return 1
        snapshot = backend.export_v1_snapshot()
    finally:
        backend.close()

    counts = write_snapshot_jsonl_gz(snapshot, output_path)
    size_mb = output_path.stat().st_size / (1024 * 1024)
    print(f"Exported read-only MongoDB snapshot to {output_path} ({size_mb:.2f} MB):")
    for coll, count in counts.items():
        print(f"  {coll:20s}: {count}")
    return 0


def _cmd_inspect_snapshot(args: argparse.Namespace) -> int:
    snap_path = Path(args.snapshot).expanduser().resolve()
    if not snap_path.is_file():
        print(f"ERROR: Snapshot file not found: {snap_path}")
        return 1

    header, snapshot = read_snapshot_jsonl_gz(snap_path)
    bundle = transform_v1_snapshot(
        snapshot,
        workspace=args.workspace,
        site=args.site,
    )
    summary = {
        "snapshot": str(snap_path),
        "exported_at": header.get("exported_at"),
        "v1_counts": {k: len(v) for k, v in snapshot.items()},
        "lakehouse_counts": {k: len(v) for k, v in bundle.items()},
    }
    if args.json:
        print(json.dumps(summary, indent=2))
        return 0

    print(f"Snapshot: {snap_path}")
    if header.get("exported_at"):
        print(f"Exported: {header['exported_at']}")
    print("\nv1 MongoDB collections:")
    for k, v in summary["v1_counts"].items():
        print(f"  {k:20s}: {v}")
    print("\nTarget Layer 0/1/2 PostgreSQL tables:")
    for k, v in summary["lakehouse_counts"].items():
        print(f"  {k:20s}: {v}")
    return 0


def _cmd_load_postgres(args: argparse.Namespace) -> int:
    snap_path = Path(args.snapshot).expanduser().resolve()
    if not snap_path.is_file():
        print(f"ERROR: Snapshot file not found: {snap_path}")
        return 1

    _header, snapshot = read_snapshot_jsonl_gz(snap_path)
    bundle = transform_v1_snapshot(
        snapshot,
        workspace=args.workspace,
        site=args.site,
    )

    if args.dry_run:
        print(f"DRY RUN: transformed {snap_path} into Layer 0/1/2 Lakehouse rows (no DB writes):")
        for table, rows in bundle.items():
            print(f"  {table:20s}: {len(rows)}")
        return 0

    pg_url = args.pg_url or os.getenv("MDWF_PG_URL") or os.getenv("MDWF_DB_URL")
    if not pg_url or not pg_url.startswith(("postgresql://", "postgres://")):
        print("ERROR: Pass --pg-url postgresql://... (or set MDWF_PG_URL).")
        return 1

    backend = get_backend(pg_url, validate_connection=True, ensure_indexes=True)
    try:
        loaded = backend.load_lakehouse_bundle(bundle)
    finally:
        backend.close()

    print("Loaded Lakehouse snapshot into PostgreSQL:")
    for table, count in loaded.items():
        print(f"  {table:20s}: {count}")
    return 0


def _cmd_verify(args: argparse.Namespace) -> int:
    snap_path = Path(args.snapshot).expanduser().resolve()
    if not snap_path.is_file():
        print(f"ERROR: Snapshot file not found: {snap_path}")
        return 1

    pg_url = args.pg_url or os.getenv("MDWF_PG_URL") or os.getenv("MDWF_DB_URL")
    if not pg_url or not pg_url.startswith(("postgresql://", "postgres://")):
        print("ERROR: Pass --pg-url postgresql://... (or set MDWF_PG_URL).")
        return 1

    _header, snapshot = read_snapshot_jsonl_gz(snap_path)
    backend = get_backend(pg_url, validate_connection=True, ensure_indexes=False)
    try:
        report = verify_backend_against_snapshot(snapshot, backend)
    finally:
        backend.close()

    if args.json:
        print(json.dumps(report.to_dict(), indent=2))
    else:
        status = "PASS" if report.ok else "FAIL"
        print(f"Parity verification: {status}")
        for key, val in report.checked.items():
            print(f"  checked {key:18s}: {val}")
        if report.mismatches:
            print(f"\nMismatches ({len(report.mismatches)}):")
            for msg in report.mismatches[:25]:
                print(f"  - {msg}")

    return 0 if report.ok else 1


def register(subparsers: argparse._SubParsersAction) -> None:
    """Register `mdwf_db migrate` and its subcommands."""
    parser = subparsers.add_parser(
        "migrate",
        help="Export MongoDB snapshots and load/verify the PostgreSQL Lakehouse catalog",
        description=(
            "Portable MongoDB-to-PostgreSQL Lakehouse migration commands.\n"
            "Export a read-only .jsonl.gz snapshot where MongoDB is reachable, copy it to\n"
            "the PostgreSQL host, then run load-postgres and verify."
        ),
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    sub = parser.add_subparsers(dest="migrate_command", metavar="<action>")
    sub.required = True

    p_exp = sub.add_parser("export-mongo", help="Export all v1 MongoDB collections to a .jsonl.gz snapshot (read-only)")
    p_exp.add_argument("-o", "--output", required=True, help="Output .jsonl.gz snapshot path")
    p_exp.add_argument("--mongo-url", help="MongoDB URL (defaults to MDWF_DB_URL)")
    p_exp.set_defaults(func=_cmd_export_mongo)

    p_insp = sub.add_parser("inspect-snapshot", help="Inspect a .jsonl.gz snapshot and preview Layer 0/1/2 row counts")
    p_insp.add_argument("snapshot", help="Path to .jsonl.gz snapshot file")
    p_insp.add_argument("--workspace", default=DEFAULT_WORKSPACE, help=f"Target workspace (default: {DEFAULT_WORKSPACE})")
    p_insp.add_argument("--site", default=DEFAULT_SITE, help=f"Default CFS site key (default: {DEFAULT_SITE})")
    p_insp.add_argument("--json", action="store_true", help="Output summary as JSON")
    p_insp.set_defaults(func=_cmd_inspect_snapshot)

    p_load = sub.add_parser("load-postgres", help="Idempotently load a .jsonl.gz snapshot into PostgreSQL + JSONB")
    p_load.add_argument("--snapshot", required=True, help="Path to .jsonl.gz snapshot file")
    p_load.add_argument("--pg-url", help="PostgreSQL connection URL (or set MDWF_PG_URL)")
    p_load.add_argument("--workspace", default=DEFAULT_WORKSPACE, help=f"Target workspace (default: {DEFAULT_WORKSPACE})")
    p_load.add_argument("--site", default=DEFAULT_SITE, help=f"Default CFS site key (default: {DEFAULT_SITE})")
    p_load.add_argument("--dry-run", action="store_true", help="Transform snapshot and print target row counts without connecting")
    p_load.set_defaults(func=_cmd_load_postgres)

    p_ver = sub.add_parser("verify", help="Verify full parity between a snapshot and a loaded PostgreSQL database")
    p_ver.add_argument("--snapshot", required=True, help="Path to .jsonl.gz snapshot file")
    p_ver.add_argument("--pg-url", help="PostgreSQL connection URL (or set MDWF_PG_URL)")
    p_ver.add_argument("--json", action="store_true", help="Output report as JSON")
    p_ver.set_defaults(func=_cmd_verify)
