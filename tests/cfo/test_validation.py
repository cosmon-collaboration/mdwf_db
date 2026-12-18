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

    # Passing HMC with custom threshold override, valid checksums, and matching dataset/build
    repo.upsert_dataset(_dataset())
    repo.upsert_build(_build())
    op_ok = repo.upsert_operation(_make_operation(op_id="op-val-2"))
    report_ok = engine.validate_operation(
        op_ok,
        metrics={"acceptance_rate": 0.55, "max_abs_dh": 6.0},
        thresholds={"min_acceptance": 0.50, "max_dh": 7.0},
    )
    assert report_ok.passed is True


def test_validation_rejects_empty_results_unverified_bindings_bad_strings_and_nan_thresholds() -> None:
    repo = FakeCatalogRepository()
    engine = ValidationEngine(repo)

    # 1. Empty metrics cannot pass validation vacuously
    op_empty = repo.upsert_operation(_make_operation(op_id="op-empty", dataset_id=None, build_id=None))
    empty_report = engine.validate_operation(op_empty, metrics={})
    assert empty_report.passed is False
    assert {c.name: c.passed for c in empty_report.checks}["numeric_stability"] is False

    # 2. Missing or mismatched dataset/build records fail binding verification
    op_bound = repo.upsert_operation(_make_operation(op_id="op-bound"))
    missing_refs = engine.validate_operation(op_bound, metrics={"throughput_gflops": 1800.0})
    assert missing_refs.passed is False
    assert {c.name: c.passed for c in missing_refs.checks}["compatibility_fingerprint"] is False

    wrong_ds = DatasetRecord(
        dataset_id="ds-wrong",
        name="wrong",
        workspace="cosmon",
        pack_schema="cosmon.mobius_dwf",
        compatibility_fingerprint="dwf-24x64-Ls16",
    )
    wrong_ref_report = engine.validate_operation(
        op_bound,
        dataset=wrong_ds,
        build=_build(),
        metrics={"throughput_gflops": 1800.0},
    )
    assert wrong_ref_report.passed is False
    assert wrong_ref_report.dataset_id == "ds-1"
    assert {c.name: c.passed for c in wrong_ref_report.checks}["compatibility_fingerprint"] is False

    # 3. Malformed artifact_checksums declaration type fails
    op_free = repo.upsert_operation(_make_operation(op_id="op-free", dataset_id=None, build_id=None))
    bad_chk = engine.validate_operation(
        op_free,
        metrics={"throughput_gflops": 1800.0, "artifact_checksums": "not-a-checksum"},
    )
    assert bad_chk.passed is False
    assert {c.name: c.passed for c in bad_chk.checks}["artifact_checksums"] is False

    # 4. Overflow numeric string ("1e309") and non-numeric metric string fail
    overflow_report = engine.validate_operation(
        op_free,
        metrics={"plaquette": "1e309", "throughput_gflops": "not-a-number"},
    )
    assert overflow_report.passed is False
    obs = {c.name: c.observed for c in overflow_report.checks}["numeric_stability"]
    assert "plaquette" in obs
    assert "throughput_gflops" in obs

    # 5. NaN HMC thresholds cannot disable bounds
    nan_thresh_report = engine.validate_operation(
        op_free,
        metrics={"acceptance_rate": 0.01, "max_abs_dh": 1000.0},
        thresholds={"min_acceptance": float("nan"), "max_dh": float("nan")},
    )
    assert nan_thresh_report.passed is False
    assert {c.name: c.passed for c in nan_thresh_report.checks}["hmc_acceptance_and_dh"] is False
    assert json.dumps(nan_thresh_report.model_dump(mode="json"))
