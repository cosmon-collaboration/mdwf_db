"""Lossless transformations between v1 MongoDB documents and Layer 0/1/2 Lakehouse records."""

from __future__ import annotations

import hashlib
import json
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

NAMESPACE_LAKEHOUSE = uuid.UUID("7b8e1c4a-4e2d-4c87-9f2b-3c9f5b621a01")
DEFAULT_WORKSPACE = "cosmon"
DEFAULT_SITE = "perlmutter"
DOMAIN_SCHEME_LATTICE = "lattice@1.0"
PACK_SCHEMA_COSMON_DWF = "lattice.cosmon_dwf@1.0"


def _canonicalize_value(value: Any) -> Any:
    """Normalize numeric types and dict key order for deterministic hashing."""
    if isinstance(value, bool) or value is None:
        return value
    if isinstance(value, float):
        normalized = float(f"{value:.12g}")
        return 0.0 if normalized == 0.0 else normalized
    if isinstance(value, int):
        return value
    if isinstance(value, dict):
        return {str(k): _canonicalize_value(v) for k, v in sorted(value.items())}
    if isinstance(value, (list, tuple)):
        return [_canonicalize_value(v) for v in value]
    return value


def canonical_json(payload: Any) -> str:
    """Serialize payload into sorted-key UTF-8 JSON with normalized floats."""
    return json.dumps(
        _canonicalize_value(payload),
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
    )


def compute_compatibility_fingerprint(domain_metadata: dict[str, Any]) -> str:
    """Compute sha256 compatibility fingerprint over invariant physics/geometry fields."""
    invariant = {
        "geometry": domain_metadata.get("geometry", {}),
        "gauge": domain_metadata.get("gauge", {}),
        "fermions": domain_metadata.get("fermions", {}),
    }
    digest = hashlib.sha256(canonical_json(invariant).encode("utf-8")).hexdigest()
    return f"sha256:{digest}"


def compute_build_fingerprint(compiled_params: dict[str, Any], code_family: str) -> str:
    """Compute deterministic sha256 fingerprint for a software build specification."""
    payload = {"code_family": code_family, "compiled_domain_params": compiled_params}
    digest = hashlib.sha256(canonical_json(payload).encode("utf-8")).hexdigest()
    return f"sha256:{digest}"


def make_dataset_id(workspace: str, local_number: int) -> str:
    """Generate a deterministic Layer 0 dataset ID for idempotent migration."""
    uid = uuid.uuid5(NAMESPACE_LAKEHOUSE, f"dataset:{workspace}:{local_number}")
    return f"ens_{uid.hex[:20]}"


def make_artifact_id(dataset_id: str, artifact_type: str) -> str:
    uid = uuid.uuid5(NAMESPACE_LAKEHOUSE, f"artifact:{dataset_id}:{artifact_type}")
    return f"art_{uid.hex[:20]}"


def make_build_id(workspace: str, site: str, code_family: str, dataset_id: str) -> str:
    uid = uuid.uuid5(NAMESPACE_LAKEHOUSE, f"build:{workspace}:{site}:{code_family}:{dataset_id}")
    return f"bld_{uid.hex[:20]}"


def v1_physics_to_domain_metadata(
    physics: dict[str, Any] | None,
    configurations: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Convert flat v1 DWF physics + configurations dicts into Layer 1 lattice domain_metadata."""
    phys = dict(physics or {})
    cfgs = dict(configurations or {})

    L = phys.get("L")
    T = phys.get("T")
    dims = [L, L, L, T] if (L is not None and T is not None) else []

    known_phys_keys = {"beta", "b", "Ls", "mc", "ms", "ml", "L", "T"}
    extra_phys = {k: v for k, v in phys.items() if k not in known_phys_keys}

    sampling: dict[str, Any] = {}
    if "thermalized" in cfgs:
        sampling["thermalized"] = cfgs["thermalized"]
    if "increment" in cfgs:
        sampling["canonical_step"] = cfgs["increment"]
    if "first" in cfgs:
        sampling["first"] = cfgs["first"]
    if "last" in cfgs:
        sampling["last"] = cfgs["last"]
    if "total" in cfgs:
        sampling["total"] = cfgs["total"]
    if "config_list" in cfgs:
        sampling["canonical_samples"] = list(cfgs["config_list"])
    for key, val in cfgs.items():
        if key not in {"thermalized", "increment", "first", "last", "total", "config_list"}:
            sampling[key] = val

    domain_metadata: dict[str, Any] = {
        "geometry": {
            "dims": dims,
            "boundary_conditions": "periodic_spatial_antiperiodic_temporal",
        },
        "gauge": {
            "group": "SU(3)",
            "action": "tree_level_symanzik",
            "beta": phys.get("beta"),
        },
        "fermions": {
            "formulation": "mobius_dwf_eofa",
            "flavors": "2+1+1",
            "params": {
                "b": phys.get("b"),
                "Ls": phys.get("Ls"),
                "ml": phys.get("ml"),
                "ms": phys.get("ms"),
                "mc": phys.get("mc"),
            },
        },
        "sampling": sampling,
    }
    if extra_phys:
        domain_metadata["extra_physics"] = extra_phys
    return domain_metadata


def domain_metadata_to_v1_physics_and_configs(
    domain_metadata: dict[str, Any] | None,
) -> tuple[dict[str, Any], dict[str, Any]]:
    """Reconstruct v1 flat physics and configurations dicts from Layer 1 domain_metadata."""
    dm = domain_metadata or {}
    geom = dm.get("geometry") or {}
    gauge = dm.get("gauge") or {}
    fermions = dm.get("fermions") or {}
    fparams = fermions.get("params") or {}
    sampling = dm.get("sampling") or {}

    physics: dict[str, Any] = {}
    if gauge.get("beta") is not None:
        physics["beta"] = gauge["beta"]
    for key in ("b", "Ls", "mc", "ms", "ml"):
        if fparams.get(key) is not None:
            physics[key] = fparams[key]
    dims = geom.get("dims") or []
    if len(dims) == 4:
        physics["L"] = dims[0]
        physics["T"] = dims[3]
    for key, val in (dm.get("extra_physics") or {}).items():
        physics[key] = val

    configurations: dict[str, Any] = {}
    mapping = {
        "first": "first",
        "last": "last",
        "canonical_step": "increment",
        "total": "total",
        "thermalized": "thermalized",
        "canonical_samples": "config_list",
    }
    for src, dst in mapping.items():
        if src in sampling:
            configurations[dst] = sampling[src]
    for key, val in sampling.items():
        if key not in mapping:
            configurations[key] = val

    return physics, configurations


def v1_ensemble_to_lakehouse_records(
    doc: dict[str, Any],
    *,
    workspace: str = DEFAULT_WORKSPACE,
    site: str = DEFAULT_SITE,
) -> dict[str, Any]:
    """Convert one v1 ensemble document into normalized Layer 0/1/2 table rows."""
    local_number = int(doc["ensemble_id"])
    dataset_id = make_dataset_id(workspace, local_number)
    directory = str(doc.get("directory") or "")
    nickname = doc.get("nickname")
    is_site_software = nickname == "software"

    domain_metadata = v1_physics_to_domain_metadata(
        doc.get("physics"),
        doc.get("configurations"),
    )
    fingerprint = compute_compatibility_fingerprint(domain_metadata)

    extra_metadata = {
        "description": doc.get("description"),
        "hmc_paths": doc.get("hmc_paths") or {},
        "grid_build": doc.get("grid_build") or {},
        "default_params": doc.get("default_params") or {},
        "tags": doc.get("tags") or [],
        "notes": doc.get("notes"),
        "is_site_software": is_site_software,
    }

    dataset_row = {
        "id": dataset_id,
        "workspace": workspace,
        "local_number": local_number,
        "nickname": nickname,
        "primary_directory": directory or None,
        "visibility": "workspace",
        "status": doc.get("status") or "TUNING",
        "domain_scheme": DOMAIN_SCHEME_LATTICE,
        "pack_schema": PACK_SCHEMA_COSMON_DWF,
        "compatibility_fingerprint": fingerprint,
        "domain_metadata": domain_metadata,
        "extra_metadata": extra_metadata,
        "created_at": doc.get("created_at") or datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
    }

    locations: list[dict[str, Any]] = []
    if directory:
        cfg_list = (doc.get("configurations") or {}).get("config_list") or []
        locations.append(
            {
                "dataset_id": dataset_id,
                "location_key": f"{site}:cfs",
                "site": site,
                "tier": "cfs",
                "root_uri": f"file://{directory}",
                "present_samples": list(cfg_list),
                "rng_samples": [],
                "last_scanned_at": None,
                "metadata": {},
            }
        )

    archives: list[dict[str, Any]] = []
    for rec in doc.get("archives") or []:
        archives.append(
            {
                "dataset_id": dataset_id,
                "unit_id": rec["unit_id"],
                "artifact_name": rec.get("artifact_name") or rec["unit_id"],
                "plan_id": rec.get("plan_id"),
                "strategy": rec.get("strategy"),
                "stream": rec.get("stream"),
                "mode": rec.get("mode"),
                "artifact_size_bytes": rec.get("artifact_size_bytes"),
                "artifact_sha256": rec.get("artifact_sha256"),
                "hpss_path": rec.get("hpss_path"),
                "config_start": rec.get("config_start"),
                "config_end": rec.get("config_end"),
                "file_count": rec.get("file_count"),
                "files": list(rec.get("files") or []),
                "status": rec.get("status", "verified"),
                "recorded_at": rec.get("recorded_at"),
            }
        )

    builds: list[dict[str, Any]] = []
    grid_build = doc.get("grid_build") or {}
    if grid_build:
        code_family = "Grid_HMC_Nf2p1p1"
        hmc_paths = doc.get("hmc_paths") or {}
        exec_path = hmc_paths.get("gpu_exe") or hmc_paths.get("cpu_exe") or ""
        builds.append(
            {
                "id": make_build_id(workspace, site, code_family, dataset_id),
                "workspace": workspace,
                "site": site,
                "code_family": code_family,
                "source_revision": {},
                "target_arch": "gpu_sm80" if hmc_paths.get("gpu_exe") else "cpu",
                "compiled_domain_params": grid_build,
                "build_fingerprint": compute_build_fingerprint(grid_build, code_family),
                "compatible_dataset_fingerprints": [fingerprint],
                "executable": {"kind": "binary", "path": exec_path} if exec_path else {},
                "dataset_id": dataset_id,
            }
        )

    return {
        "dataset": dataset_row,
        "locations": locations,
        "archives": archives,
        "builds": builds,
    }


def lakehouse_row_to_v1_ensemble(
    dataset_row: dict[str, Any],
    *,
    locations: list[dict[str, Any]] | None = None,
    archives: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """Reconstruct a v1-compatible ensemble dictionary from Lakehouse rows."""
    extra = dataset_row.get("extra_metadata") or {}
    physics, configurations = domain_metadata_to_v1_physics_and_configs(
        dataset_row.get("domain_metadata")
    )

    directory = dataset_row.get("primary_directory") or ""
    if not directory and locations:
        for loc in locations:
            uri = str(loc.get("root_uri") or "")
            if uri.startswith("file://"):
                directory = uri.removeprefix("file://")
                break

    archive_list = []
    for rec in archives or []:
        row = dict(rec)
        row.pop("dataset_id", None)
        archive_list.append(row)

    result = {
        "ensemble_id": int(dataset_row["local_number"]),
        "dataset_id": dataset_row["id"],
        "compatibility_fingerprint": dataset_row.get("compatibility_fingerprint"),
        "directory": directory,
        "status": dataset_row.get("status", "TUNING"),
        "description": extra.get("description"),
        "nickname": dataset_row.get("nickname"),
        "physics": physics,
        "configurations": configurations,
        "hmc_paths": extra.get("hmc_paths") or {},
        "grid_build": extra.get("grid_build") or {},
        "default_params": extra.get("default_params") or {},
        "tags": extra.get("tags") or [],
        "notes": extra.get("notes"),
        "archives": archive_list,
        "created_at": dataset_row.get("created_at"),
    }
    if locations is not None:
        result["locations"] = {
            loc["location_key"]: {
                "site": loc["site"],
                "tier": loc["tier"],
                "root_uri": loc["root_uri"],
                "present_samples": loc.get("present_samples") or [],
                "rng_samples": loc.get("rng_samples") or [],
                "last_scanned_at": loc.get("last_scanned_at"),
            }
            for loc in locations
        }
    return result


def transform_v1_snapshot(
    snapshot: dict[str, list[dict[str, Any]]],
    *,
    workspace: str = DEFAULT_WORKSPACE,
    site: str = DEFAULT_SITE,
) -> dict[str, list[dict[str, Any]]]:
    """Transform a complete v1 snapshot into Lakehouse table bundles ready for Postgres."""
    datasets: list[dict[str, Any]] = []
    dataset_locations: list[dict[str, Any]] = []
    builds: list[dict[str, Any]] = []
    archives: list[dict[str, Any]] = []
    dataset_id_by_local: dict[int, str] = {}

    for ens in snapshot.get("ensembles") or []:
        converted = v1_ensemble_to_lakehouse_records(ens, workspace=workspace, site=site)
        ds = converted["dataset"]
        datasets.append(ds)
        dataset_id_by_local[ds["local_number"]] = ds["id"]
        dataset_locations.extend(converted["locations"])
        builds.extend(converted["builds"])
        archives.extend(converted["archives"])

    defaults: list[dict[str, Any]] = []
    for row in snapshot.get("ensemble_defaults") or []:
        local_num = int(row["ensemble_id"])
        dataset_id = dataset_id_by_local.get(local_num)
        if not dataset_id:
            continue
        defaults.append(
            {
                "dataset_id": dataset_id,
                "command": row["command"],
                "variant": row["variant"],
                "input_params": row.get("input_params") or {},
                "job_params": row.get("job_params") or {},
                "updated_at": row.get("updated_at"),
            }
        )

    operations: list[dict[str, Any]] = []
    for op in snapshot.get("operations") or []:
        local_num = int(op["ensemble_id"])
        dataset_id = dataset_id_by_local.get(local_num)
        if not dataset_id:
            continue
        slurm_doc = op.get("slurm") or {}
        operations.append(
            {
                "operation_id": int(op["operation_id"]),
                "dataset_id": dataset_id,
                "local_number": local_num,
                "ensemble_directory": op.get("ensemble_directory"),
                "operation_type": op["operation_type"],
                "status": op["status"],
                "slurm_job_id": slurm_doc.get("job_id"),
                "timing": op.get("timing") or {},
                "slurm": slurm_doc,
                "execution": op.get("execution") or {},
                "chain": op.get("chain") or {},
                "params": op.get("params") or {},
            }
        )

    artifact_samples: list[dict[str, Any]] = []
    covered_by_artifact: dict[tuple[str, str], set[int]] = {}
    for meas in snapshot.get("measurements") or []:
        local_num = int(meas["ensemble_id"])
        dataset_id = dataset_id_by_local.get(local_num)
        if not dataset_id:
            continue
        mtype = str(meas["measurement_type"])
        cfg = int(meas["config_number"])
        sample_uid = uuid.uuid5(NAMESPACE_LAKEHOUSE, f"sample:{dataset_id}:{mtype}:{cfg}")
        artifact_samples.append(
            {
                "dataset_id": dataset_id,
                "artifact_type": mtype,
                "sample_key": cfg,
                "sample_id": f"smp_{sample_uid.hex[:20]}",
                "measured_at": meas.get("measurement_time"),
                "data": meas.get("data") or {},
                "metadata": meas.get("metadata") or {},
            }
        )
        covered_by_artifact.setdefault((dataset_id, mtype), set()).add(cfg)

    artifacts: list[dict[str, Any]] = []
    for (dataset_id, mtype), cfgs in sorted(covered_by_artifact.items()):
        artifacts.append(
            {
                "id": make_artifact_id(dataset_id, mtype),
                "dataset_id": dataset_id,
                "workspace": workspace,
                "artifact_type": mtype,
                "variant": {},
                "schema_ref": f"lattice.{mtype}@1.0",
                "producer_build_id": None,
                "covered_samples": sorted(cfgs),
                "inline_scalars": None,
                "storage_replicas": [],
            }
        )

    return {
        "datasets": datasets,
        "dataset_locations": dataset_locations,
        "builds": builds,
        "archives": archives,
        "ensemble_defaults": defaults,
        "operations": operations,
        "artifacts": artifacts,
        "artifact_samples": artifact_samples,
    }


def normalize_directory_path(path_value: str) -> str:
    """Normalize local POSIX directory string consistently."""
    return str(Path(path_value).expanduser().resolve())
