"""Strategy-configurable ArchiveDriver registry and script rendering."""

from __future__ import annotations

from abc import ABC, abstractmethod
from pathlib import Path
from typing import Any

from ..templates.loader import TemplateLoader
from ..templates.renderer import TemplateRenderer
from .models import ArchivePlan


class ArchiveDriver(ABC):
    """Base contract for pluggable archive transfer strategies."""

    strategy_name: str
    template_name: str

    @abstractmethod
    def build_template_context(
        self,
        plan: ArchivePlan,
        *,
        plan_dir: Path,
        account: str = "m2986",
        time_limit: str = "12:00:00",
        mem: str = "8GB",
        licenses: str = "SCRATCH",
        hsi_hash: bool = False,
        record_to_db: bool = True,
    ) -> dict[str, Any]:
        """Build Jinja template context for the rendered transfer script."""


class _HpssXferDriver(ArchiveDriver):
    template_name = "archive/hpss_xfer.j2"

    def build_template_context(
        self,
        plan: ArchivePlan,
        *,
        plan_dir: Path,
        account: str = "m2986",
        time_limit: str = "12:00:00",
        mem: str = "8GB",
        licenses: str = "SCRATCH",
        hsi_hash: bool = False,
        record_to_db: bool = True,
    ) -> dict[str, Any]:
        unit_rows: list[dict[str, Any]] = []
        for unit in plan.units:
            unit_rows.append(
                {
                    "unit_id": unit.unit_id,
                    "stream": unit.stream,
                    "mode": unit.mode,
                    "artifact_name": unit.artifact_name,
                    "manifest_name": unit.manifest_name,
                    "total_bytes": unit.total_bytes,
                    "file_count": unit.file_count,
                    "config_start": unit.config_start,
                    "config_end": unit.config_end,
                    "filelist_path": str(plan_dir / f"{unit.unit_id}.files.txt"),
                    "source_rel_path": unit.files[0].rel_path if unit.mode == "direct" else "",
                    "hpss_stream_dir": f"{plan.destination_root}/{unit.stream}",
                }
            )

        log_dir = str(Path(plan.ensemble_dir) / "archive" / "logs")
        dest_parts = plan.destination_root.rstrip("/").split("/")
        # Include the immediate parent (e.g. .../ENSEMBLES) and destination root itself
        # so newly created intermediate directories also receive group permissions.
        hpss_parent_dirs: list[str] = []
        if len(dest_parts) >= 2:
            parent_dir = "/".join(dest_parts[:-1])
            if parent_dir:
                hpss_parent_dirs.append(parent_dir)
        hpss_parent_dirs.append(plan.destination_root.rstrip("/"))

        return {
            "plan": plan,
            "plan_id": plan.plan_id,
            "plan_json_path": str(plan_dir / f"{plan.plan_id}.plan.json"),
            "ensemble_id": plan.ensemble_id,
            "ensemble_label": plan.ensemble_label,
            "ensemble_dir": plan.ensemble_dir,
            "destination_root": plan.destination_root,
            "hpss_parent_dirs": hpss_parent_dirs,
            "staging_dir": plan.staging_dir,
            "hpss_group": plan.hpss_group,
            "strategy": plan.strategy,
            "account": account,
            "time_limit": time_limit,
            "mem": mem,
            "licenses": licenses,
            "hsi_hash": hsi_hash,
            "record_to_db": record_to_db and plan.ensemble_id is not None,
            "job_name": f"archive_{plan.ensemble_label}"[:48],
            "log_dir": log_dir,
            "units": unit_rows,
        }


class StagedTarHsiDriver(_HpssXferDriver):
    """Bundles files into ~100 GB-1 TB tar chunks on $PSCRATCH and uploads with hsi cput."""

    strategy_name = "staged_tar_hsi"


class DirectHsiDriver(_HpssXferDriver):
    """Streams large gauge configs directly via hsi cput while tar-chunking smaller streams."""

    strategy_name = "direct_hsi"


class GlobusSyncDriver(ArchiveDriver):
    """Mirrors selected ensemble files to a shared CFS/Globus endpoint via rsync."""

    strategy_name = "globus_sync"
    template_name = "archive/globus_sync.j2"

    def build_template_context(
        self,
        plan: ArchivePlan,
        *,
        plan_dir: Path,
        account: str = "m2986",
        time_limit: str = "12:00:00",
        mem: str = "8GB",
        licenses: str = "SCRATCH",
        hsi_hash: bool = False,
        record_to_db: bool = True,
    ) -> dict[str, Any]:
        unit_rows = [
            {
                "unit_id": unit.unit_id,
                "stream": unit.stream,
                "file_count": unit.file_count,
                "total_bytes": unit.total_bytes,
                "filelist_path": str(plan_dir / f"{unit.unit_id}.files.txt"),
            }
            for unit in plan.units
        ]
        log_dir = str(Path(plan.ensemble_dir) / "archive" / "logs")
        return {
            "plan": plan,
            "plan_id": plan.plan_id,
            "plan_json_path": str(plan_dir / f"{plan.plan_id}.plan.json"),
            "ensemble_id": plan.ensemble_id,
            "ensemble_label": plan.ensemble_label,
            "ensemble_dir": plan.ensemble_dir,
            "destination_root": plan.destination_root,
            "account": account,
            "time_limit": time_limit,
            "mem": mem,
            "licenses": licenses,
            "job_name": f"sync_{plan.ensemble_label}"[:48],
            "log_dir": log_dir,
            "units": unit_rows,
        }


ARCHIVE_DRIVERS: dict[str, type[ArchiveDriver]] = {
    StagedTarHsiDriver.strategy_name: StagedTarHsiDriver,
    DirectHsiDriver.strategy_name: DirectHsiDriver,
    GlobusSyncDriver.strategy_name: GlobusSyncDriver,
}


def get_archive_driver(strategy: str) -> ArchiveDriver:
    """Instantiate the registered ArchiveDriver for strategy."""
    driver_cls = ARCHIVE_DRIVERS.get(strategy)
    if driver_cls is None:
        supported = ", ".join(sorted(ARCHIVE_DRIVERS))
        raise ValueError(f"Unknown archive strategy '{strategy}'. Supported: {supported}")
    return driver_cls()


def render_archive_script(
    plan: ArchivePlan,
    *,
    plan_dir: Path,
    account: str = "m2986",
    time_limit: str = "12:00:00",
    mem: str = "8GB",
    licenses: str = "SCRATCH",
    hsi_hash: bool = False,
    record_to_db: bool = True,
) -> str:
    """Render the executable transfer script for plan using its registered driver."""
    driver = get_archive_driver(plan.strategy)
    context = driver.build_template_context(
        plan,
        plan_dir=plan_dir,
        account=account,
        time_limit=time_limit,
        mem=mem,
        licenses=licenses,
        hsi_hash=hsi_hash,
        record_to_db=record_to_db,
    )
    renderer = TemplateRenderer(TemplateLoader())
    return renderer.render(driver.template_name, context)


def render_scrontab_template(
    *,
    account: str = "m2986",
    schedule: str = "0 3 * * 0",
    ensemble: str | None = None,
    log_file: str = "$HOME/mdwf_archive_cron.log",
    time_limit: str = "00:30:00",
) -> str:
    """Render a Perlmutter scrontab template for periodic archive checks."""
    renderer = TemplateRenderer(TemplateLoader())
    return renderer.render(
        "archive/scrontab.j2",
        {
            "account": account,
            "schedule": schedule,
            "ensemble": ensemble,
            "log_file": log_file,
            "time_limit": time_limit,
        },
    )
