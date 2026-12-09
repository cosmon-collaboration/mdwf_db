"""Portable compressed JSONL snapshot I/O and backend parity verification."""

from __future__ import annotations

import gzip
import json
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from ..backends.base import DatabaseBackend

SNAPSHOT_COLLECTIONS = ("ensembles", "ensemble_defaults", "operations", "measurements")


@dataclass
class VerificationReport:
    """Result of comparing a v1 snapshot against a target DatabaseBackend."""

    ok: bool
    checked: dict[str, int] = field(default_factory=dict)
    mismatches: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return {
            "ok": self.ok,
            "checked": dict(self.checked),
            "mismatch_count": len(self.mismatches),
            "mismatches": list(self.mismatches),
        }


def write_snapshot_jsonl_gz(snapshot: dict[str, list[dict[str, Any]]], output_path: Path) -> dict[str, int]:
    """Write a v1 collection snapshot to a portable gzipped JSONL file."""
    counts = {name: len(snapshot.get(name) or []) for name in SNAPSHOT_COLLECTIONS}
    header = {
        "_type": "header",
        "snapshot_format": "mdwf_v1_jsonl",
        "version": "1.0",
        "exported_at": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
        "counts": counts,
    }
    output_path.parent.mkdir(parents=True, exist_ok=True)
    with gzip.open(output_path, "wt", encoding="utf-8") as handle:
        handle.write(json.dumps(header, separators=(",", ":")) + "\n")
        for coll in SNAPSHOT_COLLECTIONS:
            for doc in snapshot.get(coll) or []:
                line = {"_type": "record", "collection": coll, "doc": doc}
                handle.write(json.dumps(line, separators=(",", ":")) + "\n")
    return counts


def read_snapshot_jsonl_gz(input_path: Path) -> tuple[dict[str, Any], dict[str, list[dict[str, Any]]]]:
    """Read a portable gzipped JSONL snapshot back into (header, collections)."""
    header: dict[str, Any] = {}
    collections: dict[str, list[dict[str, Any]]] = {name: [] for name in SNAPSHOT_COLLECTIONS}

    with gzip.open(input_path, "rt", encoding="utf-8") as handle:
        for lineno, raw_line in enumerate(handle, start=1):
            line = raw_line.strip()
            if not line:
                continue
            item = json.loads(line)
            kind = item.get("_type")
            if kind == "header":
                header = item
            elif kind == "record":
                coll = item.get("collection")
                if coll not in collections:
                    raise ValueError(f"Unknown collection '{coll}' at line {lineno}")
                collections[coll].append(item["doc"])
            else:
                raise ValueError(f"Unexpected snapshot record type '{kind}' at line {lineno}")

    return header, collections


def verify_backend_against_snapshot(
    snapshot: dict[str, list[dict[str, Any]]],
    backend: DatabaseBackend,
) -> VerificationReport:
    """Verify 100% row, ID, physics, default, operation, and measurement parity."""
    mismatches: list[str] = []

    snap_ensembles = {int(e["ensemble_id"]): e for e in (snapshot.get("ensembles") or [])}
    target_ensembles = {int(e["ensemble_id"]): e for e in backend.list_ensembles(detailed=True)}

    if set(snap_ensembles) != set(target_ensembles):
        missing = sorted(set(snap_ensembles) - set(target_ensembles))
        extra = sorted(set(target_ensembles) - set(snap_ensembles))
        if missing:
            mismatches.append(f"Missing ensemble IDs in target: {missing}")
        if extra:
            mismatches.append(f"Unexpected extra ensemble IDs in target: {extra}")

    checked_ensembles = 0
    for eid, expected in sorted(snap_ensembles.items()):
        actual = backend.get_ensemble(eid)
        if actual is None:
            mismatches.append(f"Ensemble {eid}: missing from target")
            continue
        checked_ensembles += 1
        for field_name in ("directory", "nickname", "status"):
            if expected.get(field_name) != actual.get(field_name):
                mismatches.append(
                    f"Ensemble {eid} {field_name} mismatch: expected={expected.get(field_name)!r} actual={actual.get(field_name)!r}"
                )
        if (expected.get("physics") or {}) != (actual.get("physics") or {}):
            mismatches.append(f"Ensemble {eid}: physics mismatch")
        exp_cfgs = expected.get("configurations") or {}
        act_cfgs = actual.get("configurations") or {}
        if exp_cfgs.get("total") != act_cfgs.get("total") or exp_cfgs.get("thermalized") != act_cfgs.get("thermalized"):
            mismatches.append(f"Ensemble {eid}: configurations summary mismatch")
        if len(expected.get("archives") or []) != len(actual.get("archives") or []):
            mismatches.append(f"Ensemble {eid}: archive record count mismatch")

    checked_defaults = 0
    for row in snapshot.get("ensemble_defaults") or []:
        eid = int(row["ensemble_id"])
        if eid not in snap_ensembles:
            continue
        checked_defaults += 1
        actual_def = backend.get_ensemble_defaults(eid, row["command"], row["variant"])
        if actual_def.get("input_params", {}) != (row.get("input_params") or {}) or actual_def.get("job_params", {}) != (row.get("job_params") or {}):
            mismatches.append(f"Defaults mismatch for ensemble {eid} {row['command']}/{row['variant']}")

    ops_by_ens: dict[int, list[dict[str, Any]]] = {}
    for op in snapshot.get("operations") or []:
        eid = int(op["ensemble_id"])
        if eid in snap_ensembles:
            ops_by_ens.setdefault(eid, []).append(op)

    checked_ops = 0
    for eid in sorted(snap_ensembles):
        exp_ops = ops_by_ens.get(eid, [])
        act_ops = backend.list_operations(eid)
        exp_ids = sorted(int(o["operation_id"]) for o in exp_ops)
        act_ids = sorted(int(o["operation_id"]) for o in act_ops)
        checked_ops += len(exp_ids)
        if exp_ids != act_ids:
            mismatches.append(f"Ensemble {eid}: operation IDs mismatch (expected {len(exp_ids)}, got {len(act_ids)})")

    meas_by_ens_type: dict[tuple[int, str], list[int]] = {}
    for meas in snapshot.get("measurements") or []:
        eid = int(meas["ensemble_id"])
        if eid not in snap_ensembles:
            continue
        key = (eid, str(meas["measurement_type"]))
        meas_by_ens_type.setdefault(key, []).append(int(meas["config_number"]))

    checked_measurements = 0
    for eid in sorted(snap_ensembles):
        exp_types = sorted({mtype for (e, mtype) in meas_by_ens_type if e == eid})
        act_types = sorted(backend.list_measurement_types(eid))
        if exp_types != act_types:
            mismatches.append(f"Ensemble {eid}: measurement types mismatch (expected {exp_types}, got {act_types})")
        for mtype in exp_types:
            exp_cfgs = sorted(set(meas_by_ens_type[(eid, mtype)]))
            act_cfgs = sorted(backend.get_measured_configs(eid, mtype))
            checked_measurements += len(exp_cfgs)
            if exp_cfgs != act_cfgs:
                mismatches.append(
                    f"Ensemble {eid} {mtype}: config set mismatch (expected {len(exp_cfgs)}, got {len(act_cfgs)})"
                )

    return VerificationReport(
        ok=len(mismatches) == 0,
        checked={
            "ensembles": checked_ensembles,
            "ensemble_defaults": checked_defaults,
            "operations": checked_ops,
            "measurements": checked_measurements,
        },
        mismatches=mismatches,
    )
