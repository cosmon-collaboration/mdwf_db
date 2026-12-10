"""Reconcile pre-existing HPSS backups into ensemble archive records."""

from __future__ import annotations

import subprocess
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Sequence

from .models import DEFAULT_HPSS_ROOT, flatten_ensemble_dirname
from .planner import CNFG_PATTERN, RNG_PATTERN


@dataclass(frozen=True)
class HpssDiscoveredFile:
    """Single file discovered from an `hsi ls -lR` listing."""

    folder_name: str
    rel_path: str
    hpss_path: str
    size_bytes: int
    stream: str
    config_number: int | None = None


@dataclass
class HpssReconcileResult:
    """Summary of reconciling HPSS folders against catalog ensembles."""

    matched_ensembles: dict[int, list[dict[str, Any]]] = field(default_factory=dict)
    unmatched_folders: list[str] = field(default_factory=list)
    total_cnfg_files: int = 0
    total_rng_files: int = 0


def parse_hsi_ls_recursive(
    output: str,
    *,
    hpss_root: str = DEFAULT_HPSS_ROOT,
) -> dict[str, list[HpssDiscoveredFile]]:
    """Parse `hsi -q 'ls -lR <root>'` output grouped by top-level ensemble folder name."""
    root = hpss_root.rstrip("/")
    by_folder: dict[str, list[HpssDiscoveredFile]] = {}
    current_dir: str | None = None

    for raw_line in output.splitlines():
        line = raw_line.strip()
        if not line:
            continue
        if line.endswith(":") and line.startswith("/"):
            current_dir = line[:-1].rstrip("/")
            continue
        if not current_dir or not line.startswith("-"):
            continue

        parts = line.split()
        if len(parts) < 9:
            continue
        try:
            size_bytes = int(parts[4])
        except ValueError:
            continue
        filename = " ".join(parts[8:])

        rel_to_root = current_dir
        if rel_to_root.startswith(root + "/"):
            rel_to_root = rel_to_root[len(root) + 1 :]
        elif rel_to_root == root:
            continue

        segments = [s for s in rel_to_root.split("/") if s]
        if len(segments) >= 2 and segments[0] in ("ENSEMBLES", "TUNING"):
            folder_name = segments[1]
            sub_parts = segments[2:]
        elif segments:
            folder_name = segments[0]
            sub_parts = segments[1:]
        else:
            continue

        rel_path = "/".join([*sub_parts, filename]) if sub_parts else filename
        hpss_path = f"{current_dir}/{filename}"

        stream = "other"
        cfg_num: int | None = None
        if sub_parts == ["cnfg"]:
            match = CNFG_PATTERN.match(filename)
            if match:
                stream = "cnfg"
                cfg_num = int(match.group(1))
        elif sub_parts == ["cnfg", "rng"] or sub_parts == ["rng"]:
            match = RNG_PATTERN.match(filename)
            if match:
                stream = "rng"
                cfg_num = int(match.group(1))
                # Normalize to canonical CFS relative path cnfg/rng/...
                rel_path = f"cnfg/rng/{filename}"

        if stream in ("cnfg", "rng"):
            by_folder.setdefault(folder_name, []).append(
                HpssDiscoveredFile(
                    folder_name=folder_name,
                    rel_path=rel_path,
                    hpss_path=hpss_path,
                    size_bytes=size_bytes,
                    stream=stream,
                    config_number=cfg_num,
                )
            )

    return by_folder


def _build_ensemble_lookup(ensembles: Sequence[dict[str, Any]]) -> dict[str, dict[str, Any]]:
    """Build lookup keys (with and without nickname) mapping HPSS folder names to ensembles."""
    lookup: dict[str, dict[str, Any]] = {}
    for ens in ensembles:
        directory = ens.get("directory")
        if not directory:
            continue
        nick = ens.get("nickname")
        _anchor, with_nick = flatten_ensemble_dirname(Path(directory), nickname=nick)
        _anchor2, without_nick = flatten_ensemble_dirname(Path(directory), nickname=None)
        lookup[with_nick] = ens
        lookup.setdefault(without_nick, ens)
    return lookup


def reconcile_hpss_listing(
    output: str,
    ensembles: Sequence[dict[str, Any]],
    *,
    hpss_root: str = DEFAULT_HPSS_ROOT,
) -> HpssReconcileResult:
    """Match parsed HPSS files to database ensembles and build verified ArchiveRecord entries."""
    by_folder = parse_hsi_ls_recursive(output, hpss_root=hpss_root)
    lookup = _build_ensemble_lookup(ensembles)

    # Merge files per (ensemble_id, stream), deduplicating by rel_path
    merged: dict[tuple[int, str], dict[str, HpssDiscoveredFile]] = {}
    folder_for_ens: dict[int, str] = {}
    unmatched: list[str] = []

    for folder_name, files in sorted(by_folder.items()):
        ens = lookup.get(folder_name)
        if ens is None:
            unmatched.append(folder_name)
            continue
        ens_id = int(ens.get("ensemble_id") or ens.get("id"))
        # Prefer folder name that includes nickname when duplicates exist
        if ens_id not in folder_for_ens or (ens.get("nickname") and folder_name.startswith(f"{ens['nickname']}_")):
            folder_for_ens[ens_id] = folder_name
        for f in files:
            merged.setdefault((ens_id, f.stream), {})[f.rel_path] = f

    now_iso = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
    result = HpssReconcileResult(unmatched_folders=unmatched)

    for (ens_id, stream), rel_map in sorted(merged.items()):
        ordered = sorted(rel_map.values(), key=lambda x: (x.config_number or 0, x.rel_path))
        cfg_nums = [f.config_number for f in ordered if f.config_number is not None]
        folder_name = folder_for_ens[ens_id]
        sub_dir = "cnfg" if stream == "cnfg" else "cnfg/rng"
        record = {
            "unit_id": f"hpss_existing_{stream}",
            "plan_id": "hpss_scan",
            "strategy": "direct_hsi",
            "stream": stream,
            "mode": "direct",
            "artifact_name": "direct_files",
            "artifact_size_bytes": sum(f.size_bytes for f in ordered),
            "artifact_sha256": None,
            "hpss_path": f"{hpss_root.rstrip('/')}/ENSEMBLES/{folder_name}/{sub_dir}",
            "config_start": min(cfg_nums) if cfg_nums else None,
            "config_end": max(cfg_nums) if cfg_nums else None,
            "file_count": len(ordered),
            "files": [f.rel_path for f in ordered],
            "status": "verified",
            "recorded_at": now_iso,
        }
        result.matched_ensembles.setdefault(ens_id, []).append(record)
        if stream == "cnfg":
            result.total_cnfg_files += len(ordered)
        elif stream == "rng":
            result.total_rng_files += len(ordered)

    return result


def run_hsi_ls_recursive(hpss_target: str) -> str:
    """Execute `hsi -q 'ls -lR <target>'` safely without shell interpretation."""
    proc = subprocess.run(
        ["hsi", "-q", f"ls -lR {hpss_target}"],
        capture_output=True,
        text=True,
        check=False,
    )
    if proc.returncode != 0:
        err = (proc.stderr or proc.stdout or "").strip()
        raise RuntimeError(f"hsi ls -lR failed (exit {proc.returncode}): {err}")
    return proc.stdout + ("\n" + proc.stderr if proc.stderr else "")
