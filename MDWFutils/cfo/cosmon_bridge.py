"""Read-only bridge projecting v1 CoSMoN ensembles into CFO DatasetRecords."""

from __future__ import annotations

import hashlib
import json
import posixpath
from typing import Any

from ..backends.base import DatabaseBackend
from .catalog import DatasetRecord
from .storage import StorageLocation, StorageTier


def compute_cosmon_fingerprint(physics: dict[str, Any]) -> str:
    """Compute a deterministic compatibility fingerprint from CoSMoN physics parameters."""
    canonical = json.dumps(physics, sort_keys=True, separators=(",", ":"), default=str)
    digest = hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:12]
    L = physics.get("L", "?")
    T = physics.get("T", "?")
    Ls = physics.get("Ls", "?")
    return f"dwf-{L}x{T}-Ls{Ls}-{digest}"


def _derive_relative_path(directory: str, ensemble_id: int) -> str:
    cleaned = posixpath.normpath(directory.strip()) if directory else ""
    if not cleaned or cleaned in ("/", "."):
        return f"ensembles/{ensemble_id}"
    basename = posixpath.basename(cleaned)
    return f"ensembles/{basename or ensemble_id}"


def project_cosmon_ensembles(
    backend: DatabaseBackend,
    *,
    site_id: str = "nersc-perlmutter",
) -> list[DatasetRecord]:
    """Read v1 CoSMoN ensembles read-only and project each into a CFO DatasetRecord."""
    ensembles = backend.list_ensembles()
    projected: list[DatasetRecord] = []

    for doc in ensembles:
        raw_eid = doc.get("ensemble_id")
        if raw_eid is None:
            continue
        eid = int(raw_eid)
        physics = dict(doc.get("physics") or {})
        directory = str(doc.get("directory") or "")
        rel_path = _derive_relative_path(directory, eid)
        nickname = doc.get("nickname")
        name = str(nickname).strip() if nickname else f"cosmon-ensemble-{eid}"

        domain_metadata: dict[str, Any] = {
            "physics": physics,
            "status": doc.get("status"),
            "configurations": dict(doc.get("configurations") or {}),
            "tags": list(doc.get("tags") or []),
            "source_directory": directory,
        }
        if doc.get("description"):
            domain_metadata["description"] = doc["description"]

        location = StorageLocation(
            site_id=site_id,
            tier=StorageTier.PROJECT,
            uri=f"iri://{site_id}/project/{rel_path}",
            root_relative_path=rel_path,
            access_mode="ro",
            is_primary=True,
        )

        projected.append(
            DatasetRecord(
                dataset_id=f"cosmon-ens-{eid}",
                name=name,
                workspace="cosmon",
                visibility="collaboration",
                domain_scheme="lattice.qcd",
                pack_schema="cosmon.mobius_dwf",
                compatibility_fingerprint=compute_cosmon_fingerprint(physics),
                domain_metadata=domain_metadata,
                locations=[location],
                legacy_ensemble_id=eid,
            )
        )

    return projected
