"""CLI subcommands for HPSS and Globus ensemble archiving."""

from __future__ import annotations

import argparse
import json
import os
import stat
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from ...archive import (
    DEFAULT_CHUNK_GB,
    DEFAULT_DIRECT_THRESHOLD_GB,
    DEFAULT_GLOBUS_ROOT,
    DEFAULT_HPSS_GROUP,
    DEFAULT_HPSS_ROOT,
    DEFAULT_STAGING_ROOT,
    DEFAULT_STREAMS,
    build_archive_plan,
    compute_sha256,
    discover_stream_files,
    is_entry_archived,
    reconcile_hpss_listing,
    render_archive_script,
    render_scrontab_template,
    run_hsi_ls_recursive,
)
from ..ensemble_utils import add_ensemble_argument, get_backend_for_args

GIB = 1024 ** 3


def _fmt_gib(num_bytes: int) -> str:
    if num_bytes >= GIB:
        return f"{num_bytes / GIB:.2f} GiB"
    if num_bytes >= 1024 ** 2:
        return f"{num_bytes / (1024 ** 2):.2f} MiB"
    if num_bytes >= 1024:
        return f"{num_bytes / 1024:.2f} KiB"
    return f"{num_bytes} B"


def _add_plan_arguments(parser: argparse.ArgumentParser) -> None:
    add_ensemble_argument(
        parser,
        help_text="Ensemble ID, path, or nickname (requires MDWF_DB_URL unless --dir is used)",
        required=False,
    )
    parser.add_argument(
        "--dir",
        dest="ensemble_dir",
        help="Inspect an ensemble directory directly without connecting to the database",
    )
    parser.add_argument(
        "--strategy",
        choices=("auto", "staged_tar_hsi", "direct_hsi", "globus_sync"),
        default="auto",
        help="Archive transfer strategy (default: auto)",
    )
    parser.add_argument(
        "--streams",
        default=",".join(DEFAULT_STREAMS),
        help="Comma-separated streams to archive (default: cnfg,rng,measurements)",
    )
    parser.add_argument(
        "--include-derived",
        action="store_true",
        help="Also include derived gauge directories such as cnfg_STOUT* or cnfg_coul*",
    )
    parser.add_argument(
        "--chunk-gb",
        type=float,
        default=DEFAULT_CHUNK_GB,
        help=f"Target max GiB per staged tar chunk (default: {DEFAULT_CHUNK_GB})",
    )
    parser.add_argument(
        "--direct-threshold-gb",
        type=float,
        default=DEFAULT_DIRECT_THRESHOLD_GB,
        help=f"Auto-select direct_hsi when a cnfg file exceeds this GiB size (default: {DEFAULT_DIRECT_THRESHOLD_GB})",
    )
    parser.add_argument(
        "--hpss-root",
        default=None,
        help=f"Destination root path (default: {DEFAULT_HPSS_ROOT} for HPSS, {DEFAULT_GLOBUS_ROOT} for globus_sync)",
    )
    parser.add_argument(
        "--hpss-group",
        default=DEFAULT_HPSS_GROUP,
        help=f"Group applied on HPSS directories and files (default: {DEFAULT_HPSS_GROUP})",
    )
    parser.add_argument(
        "--staging-root",
        default=DEFAULT_STAGING_ROOT,
        help=f"Temporary tar staging root on scratch (default: {DEFAULT_STAGING_ROOT})",
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="Include files already recorded in ensemble['archives']",
    )


def _resolve_target(args: argparse.Namespace) -> tuple[Path, dict[str, Any] | None]:
    if args.ensemble_dir:
        target = Path(args.ensemble_dir).expanduser().resolve()
        if not target.is_dir():
            raise FileNotFoundError(f"Ensemble directory not found: {target}")
        return target, None

    if not args.ensemble:
        raise ValueError("Specify either -e/--ensemble or --dir <ensemble_path>.")

    backend = get_backend_for_args(args)
    try:
        _, ensemble = backend.resolve_ensemble_identifier(args.ensemble)
    finally:
        backend.close()

    return Path(ensemble["directory"]).expanduser().resolve(), ensemble


def _parse_streams(raw: str) -> list[str]:
    streams = [part.strip() for part in raw.split(",") if part.strip()]
    if not streams:
        raise ValueError("--streams must specify at least one stream (e.g. cnfg,rng,measurements)")
    return streams


def _destination_root_for(args: argparse.Namespace) -> str:
    if args.hpss_root:
        return args.hpss_root
    if args.strategy == "globus_sync":
        return DEFAULT_GLOBUS_ROOT
    return DEFAULT_HPSS_ROOT


def _print_plan_summary(plan) -> None:
    print(f"Archive Plan: {plan.plan_id}")
    print(f"  Ensemble:    {plan.ensemble_label} ({plan.ensemble_dir})")
    print(f"  Strategy:    {plan.strategy}")
    print(f"  Destination: {plan.destination_root}")
    if plan.strategy != "globus_sync":
        print(f"  Staging dir: {plan.staging_dir}")
    print(f"  Total size:  {_fmt_gib(plan.total_bytes)} across {len(plan.units)} unit(s)")
    if plan.skipped_files:
        print(f"  Skipped:     {plan.skipped_files} already-archived file(s)")
    if not plan.units:
        print("  Nothing new to archive.")
        return

    print("\nUnits:")
    for unit in plan.units:
        cfg_span = (
            f"configs {unit.config_start}-{unit.config_end}"
            if unit.config_start is not None
            else "non-config files"
        )
        print(
            f"  - {unit.unit_id} [{unit.stream}/{unit.mode}]: "
            f"{unit.file_count} files, {_fmt_gib(unit.total_bytes)} ({cfg_span}) -> {unit.artifact_name}"
        )


def _cmd_plan(args: argparse.Namespace) -> int:
    try:
        ensemble_dir, ensemble = _resolve_target(args)
        streams = _parse_streams(args.streams)
        plan = build_archive_plan(
            ensemble_dir,
            ensemble=ensemble,
            strategy=args.strategy,
            streams=streams,
            include_derived=args.include_derived,
            chunk_gb=args.chunk_gb,
            direct_threshold_gb=args.direct_threshold_gb,
            destination_root=_destination_root_for(args),
            staging_root=args.staging_root,
            hpss_group=args.hpss_group,
            force=args.force,
        )
    except Exception as exc:
        print(f"ERROR: {exc}")
        return 1

    if args.json:
        print(json.dumps(plan.to_dict(), indent=2))
    else:
        _print_plan_summary(plan)
    return 0


def _cmd_script(args: argparse.Namespace) -> int:
    try:
        ensemble_dir, ensemble = _resolve_target(args)
        streams = _parse_streams(args.streams)
        plan = build_archive_plan(
            ensemble_dir,
            ensemble=ensemble,
            strategy=args.strategy,
            streams=streams,
            include_derived=args.include_derived,
            chunk_gb=args.chunk_gb,
            direct_threshold_gb=args.direct_threshold_gb,
            destination_root=_destination_root_for(args),
            staging_root=args.staging_root,
            hpss_group=args.hpss_group,
            force=args.force,
        )
    except Exception as exc:
        print(f"ERROR: {exc}")
        return 1

    if not plan.units:
        _print_plan_summary(plan)
        return 0

    archive_root = ensemble_dir / "archive"
    plan_dir = archive_root / "plans"
    slurm_dir = archive_root / "slurm"
    script_path = slurm_dir / f"archive_{plan.plan_id}.sh"
    plan_json_path = plan_dir / f"{plan.plan_id}.plan.json"

    rendered = render_archive_script(
        plan,
        plan_dir=plan_dir,
        account=args.account,
        time_limit=args.time_limit,
        mem=args.mem,
        licenses=args.licenses,
        hsi_hash=args.hsi_hash,
        record_to_db=not args.no_db_record,
    )

    if args.dry_run:
        _print_plan_summary(plan)
        print(f"\n--- DRY RUN: would write {script_path} ---")
        print(rendered)
        return 0

    plan_dir.mkdir(parents=True, exist_ok=True)
    slurm_dir.mkdir(parents=True, exist_ok=True)
    (archive_root / "logs").mkdir(parents=True, exist_ok=True)
    (archive_root / "manifests").mkdir(parents=True, exist_ok=True)

    plan_json_path.write_text(json.dumps(plan.to_dict(), indent=2) + "\n", encoding="utf-8")
    for unit in plan.units:
        filelist_path = plan_dir / f"{unit.unit_id}.files.txt"
        filelist_path.write_text(
            "\n".join(entry.rel_path for entry in unit.files) + "\n",
            encoding="utf-8",
        )

    script_path.write_text(rendered, encoding="utf-8")
    mode = script_path.stat().st_mode
    os.chmod(script_path, mode | stat.S_IXUSR | stat.S_IXGRP)

    _print_plan_summary(plan)
    print(f"\nWrote plan:   {plan_json_path}")
    print(f"Wrote script: {script_path}")
    print(f"Submit with:  sbatch {script_path}")
    return 0


def _cmd_manifest(args: argparse.Namespace) -> int:
    plan_path = Path(args.plan)
    artifact_path = Path(args.artifact)
    output_path = Path(args.output)

    if not plan_path.is_file():
        print(f"ERROR: Plan file not found: {plan_path}")
        return 1
    if not artifact_path.is_file():
        print(f"ERROR: Artifact file not found: {artifact_path}")
        return 1

    plan_data = json.loads(plan_path.read_text(encoding="utf-8"))
    unit_data = next(
        (u for u in plan_data.get("units", []) if u.get("unit_id") == args.unit),
        None,
    )
    if unit_data is None:
        print(f"ERROR: Unit '{args.unit}' not found in {plan_path}")
        return 1

    ensemble_dir = Path(plan_data["ensemble_dir"])
    files_list: list[dict[str, Any]] = []
    for entry in unit_data.get("files", []):
        row = dict(entry)
        if args.hash_members:
            member_path = ensemble_dir / row["rel_path"]
            if member_path.is_file():
                row["sha256"] = compute_sha256(member_path)
        files_list.append(row)

    manifest = {
        "lakehouse_archive_manifest_version": "1.0",
        "created_at": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
        "plan_id": plan_data.get("plan_id"),
        "ensemble_id": plan_data.get("ensemble_id"),
        "ensemble_label": plan_data.get("ensemble_label"),
        "ensemble_dir": plan_data.get("ensemble_dir"),
        "strategy": plan_data.get("strategy"),
        "unit_id": unit_data["unit_id"],
        "stream": unit_data["stream"],
        "mode": unit_data["mode"],
        "artifact_name": unit_data["artifact_name"],
        "artifact_size_bytes": artifact_path.stat().st_size,
        "artifact_sha256": compute_sha256(artifact_path),
        "hpss_path": args.hpss_path,
        "config_start": unit_data.get("config_start"),
        "config_end": unit_data.get("config_end"),
        "file_count": len(files_list),
        "files": files_list,
    }

    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
    print(f"Wrote manifest: {output_path} (sha256={manifest['artifact_sha256'][:12]}...)")
    return 0


def _cmd_record(args: argparse.Namespace) -> int:
    manifest_path = Path(args.manifest)
    if not manifest_path.is_file():
        print(f"ERROR: Manifest file not found: {manifest_path}")
        return 1

    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    backend = get_backend_for_args(args)
    try:
        ens_id, ensemble = backend.resolve_ensemble_identifier(args.ensemble)
        records = list(ensemble.get("archives") or [])

        entry = {
            "unit_id": manifest["unit_id"],
            "plan_id": manifest.get("plan_id"),
            "strategy": manifest.get("strategy"),
            "stream": manifest.get("stream"),
            "mode": manifest.get("mode"),
            "artifact_name": manifest.get("artifact_name"),
            "artifact_size_bytes": manifest.get("artifact_size_bytes"),
            "artifact_sha256": manifest.get("artifact_sha256"),
            "hpss_path": args.hpss_path or manifest.get("hpss_path"),
            "config_start": manifest.get("config_start"),
            "config_end": manifest.get("config_end"),
            "file_count": manifest.get("file_count"),
            "files": [
                entry["rel_path"] if isinstance(entry, dict) else str(entry)
                for entry in (manifest.get("files") or [])
            ],
            "status": args.status,
            "recorded_at": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
        }

        updated = False
        for idx, existing in enumerate(records):
            if (
                existing.get("unit_id") == entry["unit_id"]
                and existing.get("artifact_name") == entry["artifact_name"]
            ):
                records[idx] = entry
                updated = True
                break
        if not updated:
            records.append(entry)

        backend.update_ensemble(ens_id, archives=records)
    finally:
        backend.close()

    verb = "Updated" if updated else "Recorded"
    print(f"{verb} archive unit '{entry['unit_id']}' ({entry['status']}) for ensemble {ens_id}.")
    return 0


def _cmd_status(args: argparse.Namespace) -> int:
    backend = get_backend_for_args(args)
    try:
        if args.ensemble:
            _, ens = backend.resolve_ensemble_identifier(args.ensemble)
            ensembles = [ens]
        else:
            ensembles = backend.list_ensembles(detailed=True)
    finally:
        backend.close()

    if not ensembles:
        print("No ensembles found.")
        return 0

    for ens in ensembles:
        ens_id = ens.get("ensemble_id") or ens.get("id")
        nick = ens.get("nickname")
        label = f"Ensemble {ens_id} ({nick})" if nick else f"Ensemble {ens_id}"
        records = [r for r in (ens.get("archives") or []) if r.get("status", "verified") == "verified"]
        archived_paths = {
            (f["rel_path"] if isinstance(f, dict) else str(f))
            for r in records
            for f in (r.get("files") or [])
        }
        ens_dir = Path(ens["directory"])
        if ens_dir.is_dir():
            discovered = discover_stream_files(ens_dir, ("cnfg", "rng"))
            cnfg_total = len(discovered["cnfg"])
            cnfg_done = sum(1 for e in discovered["cnfg"] if is_entry_archived(e, archived_paths))
            rng_total = len(discovered["rng"])
            rng_done = sum(1 for e in discovered["rng"] if is_entry_archived(e, archived_paths))
            print(
                f"{label}: {len(records)} verified archive(s) | "
                f"cnfg {cnfg_done}/{cnfg_total} | rng {rng_done}/{rng_total}"
            )
        else:
            print(f"{label}: {len(records)} verified archive(s) (directory not local)")
    return 0


def _cmd_scan_hpss(args: argparse.Namespace) -> int:
    hpss_root = args.hpss_root.rstrip("/")
    if args.from_file:
        listing_path = Path(args.from_file)
        if not listing_path.is_file():
            print(f"ERROR: Listing file not found: {listing_path}")
            return 1
        raw_output = listing_path.read_text(encoding="utf-8")
    else:
        scan_target = f"{hpss_root}/ENSEMBLES"
        try:
            raw_output = run_hsi_ls_recursive(scan_target)
        except Exception as exc:
            print(f"ERROR: {exc}")
            return 1

    backend = get_backend_for_args(args)
    try:
        if args.ensemble:
            _, ens = backend.resolve_ensemble_identifier(args.ensemble)
            ensembles = [ens]
        else:
            ensembles = backend.list_ensembles(detailed=True)

        result = reconcile_hpss_listing(raw_output, ensembles, hpss_root=hpss_root)
        ens_by_id = {int(e.get("ensemble_id") or e.get("id")): e for e in ensembles}

        print(
            f"HPSS scan matched {len(result.matched_ensembles)} ensemble(s): "
            f"{result.total_cnfg_files} cnfg file(s), {result.total_rng_files} rng file(s)"
        )
        for ens_id, new_records in sorted(result.matched_ensembles.items()):
            ens = ens_by_id[ens_id]
            nick = ens.get("nickname") or f"ens_{ens_id}"
            summary = ", ".join(f"{r['stream']}={r['file_count']}" for r in new_records)
            if args.dry_run:
                print(f"  [dry-run] Ensemble {ens_id} ({nick}): {summary}")
                continue

            existing = list(ens.get("archives") or [])
            by_key = {(r.get("unit_id"), r.get("artifact_name")): r for r in existing}
            for rec in new_records:
                by_key[(rec["unit_id"], rec["artifact_name"])] = rec
            backend.update_ensemble(ens_id, archives=list(by_key.values()))
            print(f"  [updated] Ensemble {ens_id} ({nick}): {summary}")

        if result.unmatched_folders:
            print(f"\nUnmatched HPSS folders ({len(result.unmatched_folders)}):")
            for name in result.unmatched_folders:
                print(f"  - {name}")
    finally:
        backend.close()
    return 0


def _cmd_scrontab(args: argparse.Namespace) -> int:
    rendered = render_scrontab_template(
        account=args.account,
        schedule=args.schedule,
        ensemble=args.ensemble,
        log_file=args.log_file,
        time_limit=args.time_limit,
    )
    print(rendered, end="")
    return 0


def register(subparsers: argparse._SubParsersAction) -> None:
    """Register `mdwf_db archive` and its subcommands."""
    parser = subparsers.add_parser(
        "archive",
        help="Plan and generate HPSS / Globus backup scripts and track archive records",
        description=(
            "Strategy-configurable archive planner and Perlmutter Slurm -q xfer script generator.\n"
            "Supports staged_tar_hsi (default for configs <50 GiB), direct_hsi, and globus_sync.\n"
            "All script commands are generate-only; submit rendered scripts manually with sbatch."
        ),
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    sub = parser.add_subparsers(dest="archive_command", metavar="<action>")
    sub.required = True

    p_plan = sub.add_parser("plan", help="Inspect incremental archive chunks without writing files")
    _add_plan_arguments(p_plan)
    p_plan.add_argument("--json", action="store_true", help="Output plan as JSON")
    p_plan.set_defaults(func=_cmd_plan)

    p_script = sub.add_parser("script", help="Generate Slurm -q xfer archive script and unit file lists")
    _add_plan_arguments(p_script)
    p_script.add_argument("-A", "--account", default="m2986", help="Slurm allocation account (default: m2986)")
    p_script.add_argument("-t", "--time", dest="time_limit", default="12:00:00", help="Slurm time limit (default: 12:00:00)")
    p_script.add_argument("--mem", default="8GB", help="Slurm xfer memory request (default: 8GB)")
    p_script.add_argument("--licenses", default="SCRATCH", help="Slurm licenses directive (default: SCRATCH)")
    p_script.add_argument("--hsi-hash", action="store_true", help="Run hsi hashcreate/hashverify on HPSS after cput")
    p_script.add_argument("--no-db-record", action="store_true", help="Omit mdwf_db update/record calls from rendered script")
    p_script.add_argument("--dry-run", action="store_true", help="Print rendered script without writing files")
    p_script.set_defaults(func=_cmd_script)

    p_manifest = sub.add_parser("manifest", help="Write a SHA-256 JSON manifest for a staged or direct archive artifact")
    p_manifest.add_argument("--plan", required=True, help="Path to plan JSON produced by 'archive script'")
    p_manifest.add_argument("--unit", required=True, help="Unit ID inside the plan JSON")
    p_manifest.add_argument("--artifact", required=True, help="Path to local tar or direct artifact file")
    p_manifest.add_argument("--hpss-path", required=True, help="Destination HPSS path for the artifact")
    p_manifest.add_argument("--output", required=True, help="Output path for manifest JSON")
    p_manifest.add_argument("--hash-members", action="store_true", help="Also compute SHA-256 of each source file inside the unit")
    p_manifest.set_defaults(func=_cmd_manifest)

    p_record = sub.add_parser("record", help="Record a verified archive manifest in the ensemble database record")
    add_ensemble_argument(p_record, required=True)
    p_record.add_argument("--manifest", required=True, help="Path to manifest JSON written by 'archive manifest'")
    p_record.add_argument("--hpss-path", help="Override HPSS destination path stored in the record")
    p_record.add_argument("--status", choices=("verified", "pending", "failed"), default="verified")
    p_record.set_defaults(func=_cmd_record)

    p_status = sub.add_parser("status", help="Show archived vs. unarchived cnfg and rng counts per ensemble")
    add_ensemble_argument(p_status, required=False)
    p_status.set_defaults(func=_cmd_status)

    p_scan = sub.add_parser(
        "scan-hpss",
        help="Reconcile pre-existing HPSS cnfg/rng files into ensemble archive records",
    )
    add_ensemble_argument(p_scan, required=False)
    p_scan.add_argument("--hpss-root", default=DEFAULT_HPSS_ROOT, help=f"HPSS root path (default: {DEFAULT_HPSS_ROOT})")
    p_scan.add_argument("--from-file", help="Parse a saved `hsi ls -lR` text file instead of invoking hsi")
    p_scan.add_argument("--dry-run", action="store_true", help="Report discovered HPSS files without updating database")
    p_scan.set_defaults(func=_cmd_scan_hpss)

    p_cron = sub.add_parser("scrontab", help="Print a Perlmutter scrontab template for weekly archive checks")
    add_ensemble_argument(p_cron, required=False)
    p_cron.add_argument("-A", "--account", default="m2986", help="Slurm account (default: m2986)")
    p_cron.add_argument("--schedule", default="0 3 * * 0", help="Cron expression (default: weekly Sunday 03:00)")
    p_cron.add_argument("-t", "--time", dest="time_limit", default="00:30:00", help="Scron time limit (default: 00:30:00)")
    p_cron.add_argument("--log-file", default="$HOME/mdwf_archive_cron.log", help="Log output path")
    p_cron.set_defaults(func=_cmd_scrontab)
