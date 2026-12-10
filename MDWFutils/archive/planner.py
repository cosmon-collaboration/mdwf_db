"""Filesystem discovery, incremental deduplication, and tar chunk planning."""

from __future__ import annotations

import hashlib
import re
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable, Sequence

from .models import (
    DEFAULT_HPSS_GROUP,
    DEFAULT_HPSS_ROOT,
    DEFAULT_STAGING_ROOT,
    ArchiveFileEntry,
    ArchivePlan,
    ArchiveUnit,
    resolve_destination_path,
)

GIB = 1024 ** 3
DEFAULT_CHUNK_GB = 200.0
DEFAULT_DIRECT_THRESHOLD_GB = 50.0
DEFAULT_STREAMS: tuple[str, ...] = ("cnfg", "rng", "measurements")

CNFG_PATTERN = re.compile(r"^ckpoint_EODWF_lat\.(\d+)$")
RNG_PATTERN = re.compile(r"^ckpoint_EODWF_rng\.(\d+)$")
MEASUREMENT_DIRS = ("t0", "mres", "mres_mq", "meson2pt", "omega", "Zv")
METADATA_FILES = ("Readme.md", "README.md", "cnfg/HMCparameters.in")
DERIVED_DIR_PREFIXES = ("cnfg_",)


def _extract_archived_rel_paths(ensemble: dict[str, Any] | None) -> set[str]:
    """Return relative paths already verified in ensemble['archives']."""
    if not ensemble:
        return set()
    archived: set[str] = set()
    for rec in ensemble.get("archives") or []:
        if rec.get("status", "verified") != "verified":
            continue
        for member in rec.get("files") or []:
            if isinstance(member, str):
                archived.add(member)
            elif isinstance(member, dict) and member.get("rel_path"):
                archived.add(str(member["rel_path"]))
    return archived


def is_entry_archived(entry: ArchiveFileEntry, archived_paths: set[str]) -> bool:
    """Return True if entry is already covered by archived_paths (handling cnfg/ vs cnfg/rng/ RNG layouts)."""
    if entry.rel_path in archived_paths:
        return True
    name = Path(entry.rel_path).name
    if RNG_PATTERN.match(name):
        return f"cnfg/rng/{name}" in archived_paths or f"cnfg/{name}" in archived_paths
    return False


def discover_stream_files(
    ensemble_dir: Path,
    streams: Sequence[str] = DEFAULT_STREAMS,
    *,
    include_derived: bool = False,
) -> dict[str, list[ArchiveFileEntry]]:
    """Discover files belonging to each requested archive stream."""
    discovered: dict[str, list[ArchiveFileEntry]] = {s: [] for s in streams}
    if include_derived and "derived" not in discovered:
        discovered["derived"] = []

    if "cnfg" in discovered:
        cnfg_dir = ensemble_dir / "cnfg"
        if cnfg_dir.is_dir():
            entries: list[ArchiveFileEntry] = []
            for item in cnfg_dir.iterdir():
                if not item.is_file():
                    continue
                match = CNFG_PATTERN.match(item.name)
                if not match:
                    continue
                cfg_num = int(match.group(1))
                entries.append(
                    ArchiveFileEntry(
                        rel_path=item.relative_to(ensemble_dir).as_posix(),
                        size_bytes=item.stat().st_size,
                        config_number=cfg_num,
                    )
                )
            discovered["cnfg"] = sorted(entries, key=lambda e: (e.config_number or 0, e.rel_path))

    if "rng" in discovered:
        rng_by_cfg: dict[int, ArchiveFileEntry] = {}
        # Prefer cnfg/rng/ when present, and also discover flat cnfg/ckpoint_EODWF_rng.* files
        for candidate_dir in (ensemble_dir / "cnfg" / "rng", ensemble_dir / "cnfg"):
            if not candidate_dir.is_dir():
                continue
            for item in candidate_dir.iterdir():
                if not item.is_file():
                    continue
                match = RNG_PATTERN.match(item.name)
                if not match:
                    continue
                cfg_num = int(match.group(1))
                if cfg_num in rng_by_cfg:
                    continue
                rng_by_cfg[cfg_num] = ArchiveFileEntry(
                    rel_path=item.relative_to(ensemble_dir).as_posix(),
                    size_bytes=item.stat().st_size,
                    config_number=cfg_num,
                )
        discovered["rng"] = sorted(
            rng_by_cfg.values(), key=lambda e: (e.config_number or 0, e.rel_path)
        )

    if "measurements" in discovered:
        entries = []
        for rel_meta in METADATA_FILES:
            candidate = ensemble_dir / rel_meta
            if candidate.is_file():
                entries.append(
                    ArchiveFileEntry(
                        rel_path=candidate.relative_to(ensemble_dir).as_posix(),
                        size_bytes=candidate.stat().st_size,
                    )
                )
        for subdir_name in MEASUREMENT_DIRS:
            subdir = ensemble_dir / subdir_name
            if not subdir.is_dir():
                continue
            for item in sorted(subdir.rglob("*")):
                if not item.is_file():
                    continue
                entries.append(
                    ArchiveFileEntry(
                        rel_path=item.relative_to(ensemble_dir).as_posix(),
                        size_bytes=item.stat().st_size,
                    )
                )
        discovered["measurements"] = sorted(entries, key=lambda e: e.rel_path)

    if include_derived and "derived" in discovered:
        entries = []
        for child in sorted(ensemble_dir.iterdir()):
            if not child.is_dir():
                continue
            if not any(child.name.startswith(prefix) for prefix in DERIVED_DIR_PREFIXES):
                continue
            for item in sorted(child.rglob("*")):
                if not item.is_file():
                    continue
                entries.append(
                    ArchiveFileEntry(
                        rel_path=item.relative_to(ensemble_dir).as_posix(),
                        size_bytes=item.stat().st_size,
                    )
                )
        discovered["derived"] = entries

    return discovered


def chunk_entries_into_tar_units(
    stream: str,
    entries: Sequence[ArchiveFileEntry],
    *,
    max_chunk_bytes: int,
    tag: str,
) -> list[ArchiveUnit]:
    """Group ordered file entries into contiguous tar chunks up to max_chunk_bytes."""
    if not entries:
        return []
    if max_chunk_bytes <= 0:
        raise ValueError("max_chunk_bytes must be positive")

    groups: list[list[ArchiveFileEntry]] = []
    current: list[ArchiveFileEntry] = []
    current_bytes = 0

    for entry in entries:
        if current and current_bytes + entry.size_bytes > max_chunk_bytes:
            groups.append(current)
            current = [entry]
            current_bytes = entry.size_bytes
        else:
            current.append(entry)
            current_bytes += entry.size_bytes

    if current:
        groups.append(current)

    units: list[ArchiveUnit] = []
    for idx, group in enumerate(groups, start=1):
        cfg_nums = [e.config_number for e in group if e.config_number is not None]
        cfg_start = min(cfg_nums) if cfg_nums else None
        cfg_end = max(cfg_nums) if cfg_nums else None
        if cfg_start is not None and cfg_end is not None:
            stem = f"{stream}_{cfg_start:05d}-{cfg_end:05d}"
        elif len(groups) == 1:
            stem = f"{stream}_{tag}"
        else:
            stem = f"{stream}_{tag}_part{idx:02d}"

        units.append(
            ArchiveUnit(
                unit_id=stem,
                stream=stream,
                mode="tar",
                files=tuple(group),
                total_bytes=sum(e.size_bytes for e in group),
                artifact_name=f"{stem}.tar",
                manifest_name=f"{stem}.manifest.json",
                config_start=cfg_start,
                config_end=cfg_end,
            )
        )
    return units


def make_direct_units(stream: str, entries: Sequence[ArchiveFileEntry]) -> list[ArchiveUnit]:
    """Create one direct-transfer unit per file (no local tar copy)."""
    units: list[ArchiveUnit] = []
    for entry in entries:
        name = Path(entry.rel_path).name
        unit_id = (
            f"{stream}_{entry.config_number:05d}"
            if entry.config_number is not None
            else f"{stream}_{name}"
        )
        units.append(
            ArchiveUnit(
                unit_id=unit_id,
                stream=stream,
                mode="direct",
                files=(entry,),
                total_bytes=entry.size_bytes,
                artifact_name=name,
                manifest_name=f"{name}.manifest.json",
                config_start=entry.config_number,
                config_end=entry.config_number,
            )
        )
    return units


def select_hpss_strategy(
    cnfg_entries: Sequence[ArchiveFileEntry],
    requested_strategy: str = "auto",
    *,
    direct_threshold_gb: float = DEFAULT_DIRECT_THRESHOLD_GB,
) -> str:
    """Resolve 'auto' into 'direct_hsi' or 'staged_tar_hsi' from max config size."""
    if requested_strategy != "auto":
        return requested_strategy
    max_cnfg_bytes = max((e.size_bytes for e in cnfg_entries), default=0)
    if max_cnfg_bytes >= int(direct_threshold_gb * GIB):
        return "direct_hsi"
    return "staged_tar_hsi"


def compute_sha256(file_path: Path, chunk_size: int = 8 * 1024 * 1024) -> str:
    """Stream-hash a file with SHA-256 without loading it into memory."""
    digest = hashlib.sha256()
    with file_path.open("rb") as handle:
        while block := handle.read(chunk_size):
            digest.update(block)
    return digest.hexdigest()


def build_archive_plan(
    ensemble_dir: Path,
    *,
    ensemble: dict[str, Any] | None = None,
    strategy: str = "auto",
    streams: Iterable[str] = DEFAULT_STREAMS,
    include_derived: bool = False,
    chunk_gb: float = DEFAULT_CHUNK_GB,
    direct_threshold_gb: float = DEFAULT_DIRECT_THRESHOLD_GB,
    destination_root: str = DEFAULT_HPSS_ROOT,
    staging_root: str = DEFAULT_STAGING_ROOT,
    hpss_group: str = DEFAULT_HPSS_GROUP,
    force: bool = False,
    plan_tag: str | None = None,
) -> ArchivePlan:
    """Build a complete, incremental archive plan for an ensemble directory."""
    resolved_dir = ensemble_dir.resolve()
    stream_tuple = tuple(dict.fromkeys(streams))
    if include_derived and "derived" not in stream_tuple:
        stream_tuple = (*stream_tuple, "derived")

    discovered = discover_stream_files(
        resolved_dir,
        stream_tuple,
        include_derived=include_derived,
    )

    already_archived = set() if force else _extract_archived_rel_paths(ensemble)
    pending_by_stream: dict[str, list[ArchiveFileEntry]] = {}
    skipped_files = 0
    for stream, entries in discovered.items():
        pending: list[ArchiveFileEntry] = []
        for entry in entries:
            if is_entry_archived(entry, already_archived):
                skipped_files += 1
            else:
                pending.append(entry)
        pending_by_stream[stream] = pending

    resolved_strategy = select_hpss_strategy(
        pending_by_stream.get("cnfg", []),
        requested_strategy=strategy,
        direct_threshold_gb=direct_threshold_gb,
    )

    tag = plan_tag or datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    max_chunk_bytes = max(1, int(chunk_gb * GIB))

    units: list[ArchiveUnit] = []
    if resolved_strategy == "globus_sync":
        for stream in stream_tuple:
            entries = pending_by_stream.get(stream, [])
            if not entries:
                continue
            cfg_nums = [e.config_number for e in entries if e.config_number is not None]
            units.append(
                ArchiveUnit(
                    unit_id=f"sync_{stream}_{tag}",
                    stream=stream,
                    mode="sync",
                    files=tuple(entries),
                    total_bytes=sum(e.size_bytes for e in entries),
                    artifact_name=stream,
                    manifest_name=f"sync_{stream}_{tag}.manifest.json",
                    config_start=min(cfg_nums) if cfg_nums else None,
                    config_end=max(cfg_nums) if cfg_nums else None,
                )
            )
    else:
        for stream in stream_tuple:
            entries = pending_by_stream.get(stream, [])
            if not entries:
                continue
            if resolved_strategy == "direct_hsi" and stream == "cnfg":
                units.extend(make_direct_units(stream, entries))
            else:
                units.extend(
                    chunk_entries_into_tar_units(
                        stream,
                        entries,
                        max_chunk_bytes=max_chunk_bytes,
                        tag=tag,
                    )
                )

    ensemble_id = None
    nickname = None
    if ensemble:
        ensemble_id = ensemble.get("ensemble_id") or ensemble.get("id")
        nickname = ensemble.get("nickname")

    label = nickname or (f"ens_{ensemble_id}" if ensemble_id is not None else resolved_dir.name)
    safe_label = re.sub(r"[^A-Za-z0-9._-]+", "_", str(label))
    dest_path = resolve_destination_path(
        resolved_dir,
        destination_root=destination_root,
        nickname=nickname,
        flat=(resolved_strategy != "globus_sync"),
    )
    staging_dir = f"{staging_root.rstrip('/')}/{safe_label}"
    plan_id = f"{safe_label}_{resolved_strategy}_{tag}"

    return ArchivePlan(
        plan_id=plan_id,
        ensemble_id=ensemble_id,
        ensemble_label=label,
        ensemble_dir=str(resolved_dir),
        strategy=resolved_strategy,
        destination_root=dest_path,
        staging_dir=staging_dir,
        hpss_group=hpss_group,
        streams=stream_tuple,
        units=tuple(units),
        skipped_files=skipped_files,
        total_bytes=sum(u.total_bytes for u in units),
    )
