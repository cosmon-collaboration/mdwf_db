"""Shared contract tests for FakeCatalogRepository and MongoCatalogRepository."""

from __future__ import annotations

import os
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from typing import Any

import pytest
from pydantic import ValidationError

from MDWFutils.cfo.catalog import (
    BuildRecord,
    CatalogRepository,
    DatasetRecord,
    EventRecord,
    OperationRecord,
)
from MDWFutils.cfo.exceptions import CatalogConflictError
from MDWFutils.cfo.jobs import CanonicalJobSpec, JobPlan, JobState, ResourceRequest
from MDWFutils.cfo.storage import StageItem, StagingPlan, StorageLocation, StorageTier
from tests.cfo.fakes import FakeCatalogRepository


def _make_plan(plan_id: str, op_id: str, site_id: str, idem_key: str) -> JobPlan:
    now = datetime(2026, 12, 18, 12, 0, 0, tzinfo=timezone.utc)
    spec = CanonicalJobSpec(
        job_kind="benchmark",
        pack_name="usqcd-benchmark",
        site_id=site_id,
        resource_id="perlmutter" if "perlmutter" in site_id else "frontier",
        executable="/bin/bash",
        arguments=["/pscratch/sd/cosmon/run/run.sh"],
        working_dir="/pscratch/sd/cosmon/run",
        resources=ResourceRequest(
            nodes=1,
            gpus_per_node=4,
            walltime_minutes=15,
            queue_or_qos="debug",
            account="m2986",
        ),
        stdout_path="/pscratch/sd/cosmon/run/stdout.log",
        stderr_path="/pscratch/sd/cosmon/run/stderr.log",
        spool_dir="/pscratch/sd/cosmon/run/.cfo_spool",
    )
    staging = StagingPlan(
        site_id=site_id,
        target_location=StorageLocation(
            site_id=site_id,
            tier=StorageTier.SCRATCH,
            uri=f"iri://{site_id}/scratch/run",
            root_relative_path="run",
        ),
        small_files=[StageItem.from_bytes("run.sh", b"#!/bin/bash\n", mode="0755", kind="script")],
    )
    return JobPlan(
        plan_id=plan_id,
        operation_id=op_id,
        site_id=site_id,
        pack_name="usqcd-benchmark",
        spec=spec,
        staging_plan=staging,
        idempotency_key=idem_key,
        created_at=now,
    )


def _run_catalog_contract(repo: CatalogRepository) -> None:
    assert repo.ping() is True

    # 1. Multiple PLANNED operations (facility_job_id=None) on the same site_id succeed!
    plan1 = _make_plan("plan-1", "op-1", "nersc-perlmutter", "idem-1")
    plan2 = _make_plan("plan-2", "op-2", "nersc-perlmutter", "idem-2")
    op1 = OperationRecord(
        operation_id="op-1",
        site_id="nersc-perlmutter",
        resource_id="perlmutter",
        pack_name="usqcd-benchmark",
        state=JobState.PLANNED,
        idempotency_key="idem-1",
        facility_job_id=None,
        plan=plan1,
    )
    op2 = OperationRecord(
        operation_id="op-2",
        site_id="nersc-perlmutter",
        resource_id="perlmutter",
        pack_name="usqcd-benchmark",
        state=JobState.PLANNED,
        idempotency_key="idem-2",
        facility_job_id=None,
        plan=plan2,
    )
    repo.upsert_operation(op1)
    repo.upsert_operation(op2)
    assert len(repo.list_operations(site_id="nersc-perlmutter", state=JobState.PLANNED)) >= 2

    # 2. Duplicate idempotency_key across distinct operation_ids raises CatalogConflictError
    dup_idem = OperationRecord(
        operation_id="op-dup-idem",
        site_id="olcf-frontier-sim",
        resource_id="frontier",
        pack_name="usqcd-benchmark",
        state=JobState.PLANNED,
        idempotency_key="idem-1",
        facility_job_id=None,
    )
    with pytest.raises(CatalogConflictError):
        repo.upsert_operation(dup_idem)

    # 3. Atomic claim_planned_operation succeeds once and rejects second claim
    claimed = repo.claim_planned_operation("plan-1")
    assert claimed is not None
    assert claimed.state == JobState.PENDING
    assert repo.claim_planned_operation("plan-1") is None
    assert repo.claim_planned_operation("missing-plan") is None

    # 4. Partial unique (site_id, facility_job_id) blocks duplicate non-null facility_job_id
    assigned1 = claimed.model_copy(update={"facility_job_id": "slurm-1001", "state": JobState.QUEUED})
    repo.upsert_operation(assigned1)
    assert repo.get_operation_by_facility_id("nersc-perlmutter", "slurm-1001") is not None
    assert repo.get_operation_by_idempotency_key("idem-1") is not None

    claimed2 = repo.claim_planned_operation("plan-2")
    assert claimed2 is not None
    duplicate_fac = claimed2.model_copy(
        update={"facility_job_id": "slurm-1001", "state": JobState.QUEUED}
    )
    with pytest.raises(CatalogConflictError):
        repo.upsert_operation(duplicate_fac)

    # 5. Datasets and visibility promotion
    ds = DatasetRecord(
        dataset_id="ds-dwf-1",
        name="32c64-dwf",
        workspace="cosmon",
        visibility="private",
        pack_schema="cosmon.mobius_dwf",
        compatibility_fingerprint="dwf-32x64-Ls10",
        locations=[
            StorageLocation(
                site_id="nersc-perlmutter",
                tier=StorageTier.PROJECT,
                uri="iri://nersc-perlmutter/project/ens1",
                root_relative_path="ens1",
            )
        ],
    )
    repo.upsert_dataset(ds)
    assert repo.get_dataset("ds-dwf-1") is not None
    assert len(repo.list_datasets(workspace="cosmon", site_id="nersc-perlmutter")) >= 1
    promoted = repo.promote_visibility("ds-dwf-1", "public")
    assert promoted.visibility == "public"
    with pytest.raises(CatalogConflictError):
        repo.promote_visibility("does-not-exist", "public")

    # 6. Builds lookup
    ready_build = BuildRecord(
        build_id="bld-pm-grid",
        site_id="nersc-perlmutter",
        software_name="grid",
        compatibility_fingerprint="dwf-32x64-Ls10",
        gpu_arch="sm_80",
        binary_path="/global/common/grid/bin/bench",
        status="ready",
    )
    failed_build = BuildRecord(
        build_id="bld-pm-grid-broken",
        site_id="nersc-perlmutter",
        software_name="grid",
        compatibility_fingerprint="dwf-32x64-Ls10",
        gpu_arch="sm_80",
        binary_path="/global/common/grid/bin/broken",
        status="failed",
    )
    repo.upsert_build(ready_build)
    repo.upsert_build(failed_build)
    found_builds = repo.find_compatible_builds(
        "nersc-perlmutter",
        software_name="grid",
        compatibility_fingerprint="dwf-32x64-Ls10",
    )
    assert [b.build_id for b in found_builds] == ["bld-pm-grid"]

    # 7. Idempotent event ingest
    ev = EventRecord(
        event_id="contract-evt-1",
        source="spool",
        event_type="heartbeat",
        site_id="nersc-perlmutter",
        operation_id="op-1",
    )
    assert repo.ingest_events([ev, ev]) == 1
    assert repo.ingest_events([ev]) == 0


def test_fake_catalog_repository_contract() -> None:
    _run_catalog_contract(FakeCatalogRepository())


def test_concurrent_claim_planned_operation_allows_only_one_winner() -> None:
    repo = FakeCatalogRepository()
    plan = _make_plan("plan-race", "op-race", "nersc-perlmutter", "idem-race")
    repo.upsert_operation(
        OperationRecord(
            operation_id="op-race",
            site_id="nersc-perlmutter",
            resource_id="perlmutter",
            pack_name="usqcd-benchmark",
            state=JobState.PLANNED,
            idempotency_key="idem-race",
            plan=plan,
        )
    )

    with ThreadPoolExecutor(max_workers=8) as pool:
        results = list(pool.map(lambda _: repo.claim_planned_operation("plan-race"), range(8)))

    winners = [res for res in results if res is not None]
    assert len(winners) == 1
    assert winners[0].state == JobState.PENDING


def test_catalog_models_reject_naive_datetimes() -> None:
    naive = datetime(2026, 12, 18, 12, 0, 0)
    with pytest.raises(ValidationError):
        DatasetRecord(
            dataset_id="d1",
            name="d1",
            workspace="cosmon",
            pack_schema="cosmon.mobius_dwf",
            compatibility_fingerprint="fp",
            created_at=naive,
        )
    with pytest.raises(ValidationError):
        BuildRecord(
            build_id="b1",
            site_id="nersc-perlmutter",
            software_name="grid",
            compatibility_fingerprint="fp",
            gpu_arch="sm_80",
            binary_path="/bin/grid",
            created_at=naive,
        )
    with pytest.raises(ValidationError):
        OperationRecord(
            operation_id="o1",
            site_id="nersc-perlmutter",
            resource_id="perlmutter",
            pack_name="usqcd-benchmark",
            idempotency_key="k1",
            submitted_at=naive,
        )


def test_mongo_catalog_ensures_partial_unique_index_and_atomic_claim(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import MDWFutils.backends.mongo_catalog as mongo_mod

    recorded_indexes: dict[str, list[tuple[Any, dict[str, Any]]]] = {}
    find_and_update_calls: list[dict[str, Any]] = []

    class _FakeCollection:
        def __init__(self, name: str) -> None:
            self.name = name

        def create_index(self, keys: Any, **kwargs: Any) -> str:
            recorded_indexes.setdefault(self.name, []).append((keys, kwargs))
            return "idx"

        def find_one_and_update(self, filt: dict[str, Any], update: dict[str, Any], **kwargs: Any) -> dict[str, Any]:
            find_and_update_calls.append({"filter": filt, "update": update, "kwargs": kwargs})
            now = datetime(2026, 12, 18, 12, 0, 0, tzinfo=timezone.utc)
            return {
                "operation_id": "op-mongo-1",
                "site_id": "nersc-perlmutter",
                "resource_id": "perlmutter",
                "pack_name": "usqcd-benchmark",
                "state": "PENDING",
                "idempotency_key": "idem-mongo-1",
                "created_at": now,
                "updated_at": now,
            }

    class _FakeDb:
        cfo_events = _FakeCollection("cfo_events")
        cfo_datasets = _FakeCollection("cfo_datasets")
        cfo_builds = _FakeCollection("cfo_builds")
        cfo_operations = _FakeCollection("cfo_operations")

    class _FakeClient:
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            pass

        def get_database(self) -> _FakeDb:
            return _FakeDb()

        def close(self) -> None:
            return None

    monkeypatch.setattr(mongo_mod, "MongoClient", _FakeClient)
    repo = mongo_mod.MongoCatalogRepository("mongodb://example.invalid/cfo", ensure_indexes=True)

    op_indexes = recorded_indexes["cfo_operations"]
    partial_idx = [
        (keys, kw)
        for keys, kw in op_indexes
        if keys == [("site_id", mongo_mod.ASCENDING), ("facility_job_id", mongo_mod.ASCENDING)]
    ]
    assert len(partial_idx) == 1
    _, partial_kwargs = partial_idx[0]
    assert partial_kwargs["unique"] is True
    assert partial_kwargs["partialFilterExpression"] == {"facility_job_id": {"$type": "string"}}
    assert "sparse" not in partial_kwargs

    claimed = repo.claim_planned_operation("plan-mongo-1")
    assert claimed is not None
    assert claimed.state == JobState.PENDING
    assert find_and_update_calls[0]["filter"] == {"plan.plan_id": "plan-mongo-1", "state": "PLANNED"}
    assert find_and_update_calls[0]["update"]["$set"]["state"] == "PENDING"


@pytest.mark.integration
def test_mongo_catalog_repository_slice1_contract() -> None:
    mongo_url = os.getenv("CFO_TEST_MONGO_URL", "").strip()
    if not mongo_url:
        pytest.skip("Set CFO_TEST_MONGO_URL to run live MongoCatalogRepository integration tests.")

    from MDWFutils.backends.mongo_catalog import MongoCatalogRepository

    db_name = f"cfo_test_s1_{uuid.uuid4().hex[:8]}"
    repo = MongoCatalogRepository(mongo_url, database_name=db_name)
    try:
        _run_catalog_contract(repo)
    finally:
        repo.client.drop_database(db_name)
        repo.close()
