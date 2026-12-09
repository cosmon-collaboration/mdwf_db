"""Unit tests for PostgreSQL + JSONB Lakehouse schema, transforms, and migration CLI."""

from __future__ import annotations

import json
import sys
from pathlib import Path
from unittest.mock import patch

import pytest

from MDWFutils.backends import get_backend
from MDWFutils.backends.postgres import SCHEMA_SQL_PATH
from MDWFutils.cli.main import main
from MDWFutils.exceptions import DatabaseConnectionError
from MDWFutils.migrate import (
    compute_compatibility_fingerprint,
    lakehouse_row_to_v1_ensemble,
    read_snapshot_jsonl_gz,
    transform_v1_snapshot,
    v1_ensemble_to_lakehouse_records,
    v1_physics_to_domain_metadata,
    verify_backend_against_snapshot,
    write_snapshot_jsonl_gz,
)
from tests.conftest import FakeBackend, make_ensemble, make_physics


def _sample_snapshot(tmp_path: Path) -> dict[str, list[dict]]:
    ens1_dir = tmp_path / "ENSEMBLES" / "b4.238" / "L32" / "T64"
    ens2_dir = tmp_path / "software"
    ens1 = make_ensemble(
        ens1_dir,
        ensemble_id=5,
        nickname="a06m343",
        status="PRODUCTION",
        physics=make_physics(beta=4.238, b=1.2, Ls=4, ml=0.007, ms=0.0305, mc=0.3599, L=32, T=64),
        grid_build={"beta_line": "b4238", "light_mass": 0.007, "hasenbusch": [0.05, 0.2], "nlvl1": 2},
        hmc_paths={"gpu_exe": "/global/cfs/cdirs/m2986/cosmon/mdwf/software/bin/Nf2p1p1_b4238"},
        archives=[
            {
                "unit_id": "cnfg_00000-00100",
                "artifact_name": "cnfg_00000-00100.tar",
                "strategy": "staged_tar_hsi",
                "stream": "cnfg",
                "mode": "tar",
                "hpss_path": "/nersc/projects/cosmon/mdwf/ENSEMBLES/b4.238/L32/T64/cnfg/cnfg_00000-00100.tar",
                "files": ["cnfg/ckpoint_EODWF_lat.0", "cnfg/ckpoint_EODWF_lat.4"],
                "status": "verified",
            }
        ],
    )
    ens2 = make_ensemble(
        ens2_dir,
        ensemble_id=99,
        nickname="software",
        status="TUNING",
    )
    return {
        "ensembles": [ens1, ens2],
        "ensemble_defaults": [
            {
                "ensemble_id": 5,
                "command": "smear-script",
                "variant": "default",
                "input_params": {"SMEARTYPE": "STOUT", "SMITERS": "8"},
                "job_params": {"time": "02:00:00"},
            }
        ],
        "operations": [
            {
                "operation_id": 10,
                "ensemble_id": 5,
                "ensemble_directory": str(ens1_dir.resolve()),
                "operation_type": "HMC",
                "status": "COMPLETED",
                "timing": {"runtime_seconds": 3600},
                "slurm": {"job_id": "123456", "user": "smithwya"},
                "execution": {"config_start": 0, "config_end": 100},
                "chain": {"attempt_number": 1, "is_chain_member": False},
                "params": {},
            }
        ],
        "measurements": [
            {
                "ensemble_id": 5,
                "config_number": 20,
                "measurement_type": "gauge_obs",
                "data": {"plaq": 0.612, "t0": 3.45},
                "metadata": {"source": "t0.20.out"},
            },
            {
                "ensemble_id": 5,
                "config_number": 24,
                "measurement_type": "gauge_obs",
                "data": {"plaq": 0.613, "t0": 3.46},
                "metadata": {"source": "t0.24.out"},
            },
        ],
    }


def test_compatibility_fingerprint_normalizes_floats_and_ignores_sampling() -> None:
    dm_a = v1_physics_to_domain_metadata(
        make_physics(ms=0.03050, ml=0.00700),
        {"first": 0, "last": 100, "config_list": [0, 4, 8]},
    )
    dm_b = v1_physics_to_domain_metadata(
        make_physics(ms=0.0305, ml=0.007),
        {"first": 0, "last": 400, "config_list": [0, 4, 8, 400]},
    )
    dm_diff = v1_physics_to_domain_metadata(make_physics(Ls=12, ms=0.0305, ml=0.007), {})

    fp_a = compute_compatibility_fingerprint(dm_a)
    fp_b = compute_compatibility_fingerprint(dm_b)
    fp_diff = compute_compatibility_fingerprint(dm_diff)

    assert fp_a.startswith("sha256:")
    assert fp_a == fp_b
    assert fp_a != fp_diff


def test_v1_ensemble_round_trip_and_build_extraction(tmp_path: Path) -> None:
    snap = _sample_snapshot(tmp_path)
    ens_v1 = snap["ensembles"][0]

    converted = v1_ensemble_to_lakehouse_records(ens_v1)
    reconstructed = lakehouse_row_to_v1_ensemble(
        converted["dataset"],
        locations=converted["locations"],
        archives=converted["archives"],
    )

    assert reconstructed["ensemble_id"] == 5
    assert reconstructed["nickname"] == "a06m343"
    assert reconstructed["status"] == "PRODUCTION"
    assert reconstructed["directory"] == ens_v1["directory"]
    assert reconstructed["physics"] == ens_v1["physics"]
    assert reconstructed["configurations"] == ens_v1["configurations"]
    assert reconstructed["grid_build"] == ens_v1["grid_build"]
    assert reconstructed["hmc_paths"] == ens_v1["hmc_paths"]
    assert len(reconstructed["archives"]) == 1
    assert "perlmutter:cfs" in reconstructed["locations"]

    assert len(converted["builds"]) == 1
    assert converted["builds"][0]["code_family"] == "Grid_HMC_Nf2p1p1"
    assert converted["dataset"]["compatibility_fingerprint"] in converted["builds"][0]["compatible_dataset_fingerprints"]

    # Software sentinel ensemble is flagged cleanly without dropping its local_number
    sw = v1_ensemble_to_lakehouse_records(snap["ensembles"][1])
    assert sw["dataset"]["extra_metadata"]["is_site_software"] is True
    assert sw["dataset"]["local_number"] == 99


def test_snapshot_jsonl_gz_round_trip_and_transform(tmp_path: Path) -> None:
    snap = _sample_snapshot(tmp_path)
    snap_file = tmp_path / "dump.jsonl.gz"

    counts = write_snapshot_jsonl_gz(snap, snap_file)
    assert counts == {"ensembles": 2, "ensemble_defaults": 1, "operations": 1, "measurements": 2}

    header, loaded = read_snapshot_jsonl_gz(snap_file)
    assert header["snapshot_format"] == "mdwf_v1_jsonl"
    assert loaded == snap

    bundle = transform_v1_snapshot(loaded)
    assert len(bundle["datasets"]) == 2
    assert len(bundle["dataset_locations"]) == 2
    assert len(bundle["builds"]) == 1
    assert len(bundle["archives"]) == 1
    assert len(bundle["ensemble_defaults"]) == 1
    assert len(bundle["operations"]) == 1
    assert len(bundle["artifacts"]) == 1
    assert bundle["artifacts"][0]["covered_samples"] == [20, 24]
    assert len(bundle["artifact_samples"]) == 2


def test_verify_backend_against_snapshot_passes_on_parity_and_catches_drift(tmp_path: Path) -> None:
    snap = _sample_snapshot(tmp_path)
    backend = FakeBackend({e["ensemble_id"]: dict(e) for e in snap["ensembles"]})
    for row in snap["ensemble_defaults"]:
        backend.set_ensemble_defaults(
            row["ensemble_id"], row["command"], row["variant"], row["input_params"], row["job_params"]
        )
    backend.operations = [dict(op) for op in snap["operations"]]
    for meas in snap["measurements"]:
        backend.upsert_measurement(
            meas["ensemble_id"],
            meas["config_number"],
            meas["measurement_type"],
            meas["data"],
            meas["metadata"],
        )

    ok_report = verify_backend_against_snapshot(snap, backend)
    assert ok_report.ok, ok_report.mismatches
    assert ok_report.checked == {
        "ensembles": 2,
        "ensemble_defaults": 1,
        "operations": 1,
        "measurements": 2,
    }

    # Introduce drift: drop one measurement config and mutate a default
    backend.delete_measurements(5, "gauge_obs")
    backend.set_ensemble_defaults(5, "smear-script", "default", {"SMEARTYPE": "APE"}, {})
    bad_report = verify_backend_against_snapshot(snap, backend)
    assert not bad_report.ok
    assert any("Defaults mismatch" in m for m in bad_report.mismatches)
    assert any("measurement types mismatch" in m for m in bad_report.mismatches)


def test_lakehouse_sql_schema_defines_all_required_tables_and_constraints() -> None:
    sql_text = SCHEMA_SQL_PATH.read_text(encoding="utf-8")
    for table in (
        "datasets",
        "dataset_locations",
        "ensemble_defaults",
        "builds",
        "operations",
        "artifacts",
        "artifact_samples",
        "archives",
    ):
        assert f"CREATE TABLE IF NOT EXISTS {table}" in sql_text

    assert "GENERATED BY DEFAULT AS IDENTITY" in sql_text
    assert "USING GIN (domain_metadata)" in sql_text
    assert "ON DELETE CASCADE" in sql_text


def test_backend_factory_routes_postgres_and_rejects_sqlite() -> None:
    with pytest.raises(DatabaseConnectionError, match="Unsupported database URL"):
        get_backend("sqlite:///tmp/test.db")

    with patch("MDWFutils.backends.postgres._import_psycopg", side_effect=DatabaseConnectionError("psycopg missing")):
        with pytest.raises(DatabaseConnectionError, match="psycopg missing"):
            get_backend("postgresql://mdwf:secret@127.0.0.1:5432/mdwf_lakehouse")


def test_cli_migrate_inspect_and_dry_run_work_offline(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    snap_file = tmp_path / "snapshot.jsonl.gz"
    write_snapshot_jsonl_gz(_sample_snapshot(tmp_path), snap_file)
    monkeypatch.delenv("MDWF_DB_URL", raising=False)

    monkeypatch.setattr(sys, "argv", ["mdwf_db", "migrate", "inspect-snapshot", str(snap_file), "--json"])
    assert main() == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["v1_counts"]["ensembles"] == 2
    assert payload["lakehouse_counts"]["datasets"] == 2
    assert payload["lakehouse_counts"]["builds"] == 1
    assert payload["lakehouse_counts"]["artifact_samples"] == 2

    monkeypatch.setattr(
        sys, "argv", ["mdwf_db", "migrate", "load-postgres", "--snapshot", str(snap_file), "--dry-run"]
    )
    assert main() == 0
    out = capsys.readouterr().out
    assert "DRY RUN:" in out
    assert "artifact_samples" in out
