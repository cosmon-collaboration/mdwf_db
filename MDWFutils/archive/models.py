"""Data models for strategy-configurable archive planning and manifests."""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any, Literal

DEFAULT_HPSS_ROOT = "/nersc/projects/cosmon/mdwf"
DEFAULT_HPSS_GROUP = "m2986"
DEFAULT_GLOBUS_ROOT = "/global/cfs/cdirs/gc_arxiv"
DEFAULT_STAGING_ROOT = "$PSCRATCH/mdwf_archive"

ArchiveMode = Literal["tar", "direct", "sync"]
StreamName = Literal["cnfg", "rng", "measurements", "derived"]


@dataclass(frozen=True)
class ArchiveFileEntry:
    """Single source file included in an archive unit."""

    rel_path: str
    size_bytes: int
    config_number: int | None = None
    sha256: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class ArchiveUnit:
    """One atomic transfer artifact (a tar chunk, direct file, or sync root)."""

    unit_id: str
    stream: str
    mode: ArchiveMode
    files: tuple[ArchiveFileEntry, ...]
    total_bytes: int
    artifact_name: str
    manifest_name: str
    config_start: int | None = None
    config_end: int | None = None

    @property
    def file_count(self) -> int:
        return len(self.files)

    def to_dict(self) -> dict[str, Any]:
        return {
            "unit_id": self.unit_id,
            "stream": self.stream,
            "mode": self.mode,
            "artifact_name": self.artifact_name,
            "manifest_name": self.manifest_name,
            "file_count": self.file_count,
            "total_bytes": self.total_bytes,
            "config_start": self.config_start,
            "config_end": self.config_end,
            "files": [entry.to_dict() for entry in self.files],
        }


@dataclass(frozen=True)
class ArchivePlan:
    """Resolved archive plan for one ensemble."""

    plan_id: str
    ensemble_id: int | None
    ensemble_label: str
    ensemble_dir: str
    strategy: str
    destination_root: str
    staging_dir: str
    hpss_group: str
    streams: tuple[str, ...]
    units: tuple[ArchiveUnit, ...] = field(default_factory=tuple)
    skipped_files: int = 0
    total_bytes: int = 0

    def to_dict(self) -> dict[str, Any]:
        return {
            "plan_id": self.plan_id,
            "ensemble_id": self.ensemble_id,
            "ensemble_label": self.ensemble_label,
            "ensemble_dir": self.ensemble_dir,
            "strategy": self.strategy,
            "destination_root": self.destination_root,
            "staging_dir": self.staging_dir,
            "hpss_group": self.hpss_group,
            "streams": list(self.streams),
            "skipped_files": self.skipped_files,
            "total_bytes": self.total_bytes,
            "unit_count": len(self.units),
            "units": [unit.to_dict() for unit in self.units],
        }


def flatten_ensemble_dirname(ensemble_dir: Path, nickname: str | None = None) -> tuple[str, str]:
    """Return (anchor, flat_folder_name) matching Cosmon's HPSS naming convention.

    Example:
      /.../ENSEMBLES/b4.008/b1.75Ls10/mc0.8555/ms0.0725/ml0.002/L48/T96 + nickname='a12m135'
      -> ('ENSEMBLES', 'a12m135_b4.008_b1.75Ls10_mc0.8555_ms0.0725_ml0.002_L48_T96')
    """
    parts = ensemble_dir.parts
    for anchor in ("ENSEMBLES", "TUNING"):
        if anchor in parts:
            idx = parts.index(anchor)
            tail = [p for p in parts[idx + 1 :] if p]
            if tail:
                flat_tail = "_".join(tail)
                if nickname and not flat_tail.startswith(f"{nickname}_"):
                    return anchor, f"{nickname}_{flat_tail}"
                return anchor, flat_tail

    label = nickname or ensemble_dir.name
    return "ENSEMBLES", label


def resolve_destination_path(
    ensemble_dir: Path,
    destination_root: str = DEFAULT_HPSS_ROOT,
    nickname: str | None = None,
    *,
    flat: bool = True,
) -> str:
    """Resolve target archive directory under destination_root.

    When flat=True (default for HPSS), uses Cosmon's flat underscore convention:
      <root>/ENSEMBLES/<nickname>_b4.008_b1.75Ls10_..._L48_T96
    When flat=False (e.g. globus_sync), preserves nested CFS subdirectories.
    """
    root = destination_root.rstrip("/")
    if flat:
        anchor, flat_name = flatten_ensemble_dirname(ensemble_dir, nickname=nickname)
        return f"{root}/{anchor}/{flat_name}"

    parts = ensemble_dir.parts
    for anchor in ("ENSEMBLES", "TUNING"):
        if anchor in parts:
            idx = parts.index(anchor)
            suffix = "/".join(parts[idx:])
            return f"{root}/{suffix}"

    label = nickname or ensemble_dir.name
    return f"{root}/ENSEMBLES/{label}"
