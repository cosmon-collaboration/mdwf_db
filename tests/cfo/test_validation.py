"""Unit tests for CFO ValidationEngine gates."""

from __future__ import annotations

import json
from datetime import datetime, timezone

from MDWFutils.cfo.catalog import BuildRecord, DatasetRecord, OperationRecord
from MDWFutils.cfo.jobs import CanonicalJobSpec, JobPlan, JobState, ResourceRequest
from MDWFutils.cfo.storage import StageItem, StagingPlan, StorageLocation, StorageTier
from MDWFutils.cfo.validation import ValidationEngine
from tests.cfo.fakes import FakeCatalogRepository


def _make_operation(
    op_id: str = "op-val-1",
    *,
    site_id: str = "nersc-perlmutter",
    dataset_id: str = "ds-1",
    build_id: str = "bld-1",
    checksum_override: str | None = None,
) -> OperationRecord:
    now = datetime(2026, 12, 18, 12, 0, 0, tzinfo=timezone.utc)
    item = StageItem.from_bytes("run.sh", b"#!/bin/bash\necho ok\n", mode="0755", kind="script")
    if checksum_override is not None:
        item = item.model_copy(update={"sha256": checksum_override})

    spec = CanonicalJobSpec(
        job_kind="benchmark",
        pack_name="usqcd-benchmark",
        site_id=site_id,
        resource_id="perlmutter",
        dataset_id=dataset_id,
        build_id=build_id,
        executable="/bin/bash",
        arguments=["/pscratch/sd/cosmon/run/run.sh"],
        working_dir="/pscratch/sd/cosmon/run",
        resources=ResourceRequest(
            nodes=2,
            gpus_per_node=4,
            walltime_minutes=30,
            queue_or_qos="regular",
            account="m2986",
        ),
        stdout_path="/pscratch/sd/cosmon/run/stdout.log",
        stderr_path="/pscratch/sd/cosmon/run/stderr.log",
        spool_dir="/pscratch/sd/cosmon/run/.cfo_spool",
    )
    plan = JobPlan(
        plan_id=f"plan-{op_id}",
        operation_id=op_id,
        site_id=site_id,
        pack_name="usqcd-benchmark",
        spec=spec,
        staging_plan=StagingPlan(
            site_id=site_id,
            target_location=StorageLocation(
                site_id=site_id,
                tier=StorageTier.SCRATCH,
                uri=f"iri://{site_id}/scratch/run",
                root_relative_path="run",
            ),
            small_files=[item],
        ),
        idempotency_key=f"idem-{op_id}",
        created_at=now,
    )
    return OperationRecord(
        operation_id=op_id,
        site_id=site_id,
        resource_id="perlmutter",
        pack_name="usqcd-benchmark",
        state=JobState.COMPLETED,
        idempotency_key=f"idem-{op_id}",
        dataset_id=dataset_id,
        build_id=build_id,
        plan=plan,
        created_at=now,
        updated_at=now,
    )


def _dataset(fp: str = "dwf-24x64-Ls16") -> DatasetRecord:
    return DatasetRecord(
        dataset_id="ds-1",
        name="ens-1",
        workspace="cosmon",
        pack_schema="cosmon.mobius_dwf",
        compatibility_fingerprint=fp,
    )


def _build(fp: str = "dwf-24x64-Ls16", site_id: str = "nersc-perlmutter") -> BuildRecord:
    return BuildRecord(
        build_id="bld-1",
        site_id=site_id,
        software_name="grid",
        compatibility_fingerprint=fp,
        gpu_arch="sm_80",
        binary_path="/opt/grid/bench",
    )


def test_validation_passes_and_persists_report_on_operation() -> None:
    repo = FakeCatalogRepository()
    op = repo.upsert_operation(_make_operation())
    engine = ValidationEngine(repo)

    report = engine.validate_operation(
        op,
        dataset=_dataset("fp-match"),
        build=_build("fp-match"),
        metrics={
            "plaquette": 0.58412,
            "topological_charge": -0.0021,
            "acceptance_rate": 0.82,
            "max_abs_dh": 0.45,
            "throughput_gflops": 3870.4,
        },
    )

    assert report.passed is True
    assert report.operation_id == op.operation_id
    assert report.dataset_id == "ds-1"
    assert len(report.checks) == 4
    assert all(c.passed for c in report.checks)

    persisted = repo.get_operation(op.operation_id)
    assert persisted is not None
    assert persisted.validation is not None
    assert persisted.validation.validation_id == report.validation_id
    assert persisted.validation.passed is True


def test_validation_fails_on_fingerprint_mismatch() -> None:
    repo = FakeCatalogRepository()
    op = repo.upsert_operation(_make_operation())
    engine = ValidationEngine(repo)

    report = engine.validate_operation(
        op,
        dataset=_dataset("fp-alpha"),
        build=_build("fp-beta"),
        metrics={"throughput_gflops": 1800.0},
    )

    assert report.passed is False
    by_name = {c.name: c for c in report.checks}
    assert by_name["compatibility_fingerprint"].passed is False
    assert by_name["artifact_checksums"].passed is True
    assert by_name["numeric_stability"].passed is True


def test_validation_fails_on_nan_plaquette_and_remains_json_serializable() -> None:
    repo = FakeCatalogRepository()
    op = repo.upsert_operation(_make_operation())
    engine = ValidationEngine(repo)

    report = engine.validate_operation(
        op,
        metrics={
            "plaquette": float("nan"),
            "topological_charge": float("inf"),
            "throughput_gflops": 1500.0,
        },
    )

    assert report.passed is False
    by_name = {c.name: c for c in report.checks}
    assert by_name["numeric_stability"].passed is False
    assert "plaquette" in by_name["numeric_stability"].observed
    assert "topological_charge" in by_name["numeric_stability"].observed
    # Must serialize cleanly without ValueError on NaN/Inf
    encoded = json.dumps(report.model_dump(mode="json"))
    assert "numeric_stability" in encoded


def test_validation_fails_on_bad_hmc_acceptance_and_dh_and_bad_checksum() -> None:
    repo = FakeCatalogRepository()
    op = repo.upsert_operation(_make_operation(checksum_override="not-a-sha256"))
    engine = ValidationEngine(repo)

    report = engine.validate_operation(
        op,
        metrics={
            "acceptance_rate": 0.42,
            "max_abs_dh": 8.75,
        },
    )

    assert report.passed is False
    by_name = {c.name: c for c in report.checks}
    assert by_name["artifact_checksums"].passed is False
    assert by_name["hmc_acceptance_and_dh"].passed is False

    # Passing HMC with custom threshold override and valid checksums
    op_ok = repo.upsert_operation(_make_operation(op_id="op-val-2"))
    report_ok = engine.validate_operation(
        op_ok,
        metrics={"acceptance_rate": 0.55, "max_abs_dh": 6.0},
        thresholds={"min_acceptance": 0.50, "max_dh": 7.0},
    )
    assert report_ok.passed is True
