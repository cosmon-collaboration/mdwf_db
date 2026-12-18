"""Unit tests for OptimizationEngine ranking, diffs, and 5 strict promotion invariants."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any

import pytest

from MDWFutils.cfo.catalog import (
    BenchmarkRecord,
    BuildRecord,
    DatasetRecord,
    OperationRecord,
    ValidationCheck,
    ValidationReport,
)
from MDWFutils.cfo.exceptions import CFOError, CatalogConflictError
from MDWFutils.cfo.jobs import JobPlan, JobState
from MDWFutils.cfo.optimizer import OptimizationEngine
from MDWFutils.cfo.orchestrator import JobOrchestrator
from MDWFutils.cfo.packs import USQCDBenchmarkPack
from MDWFutils.cfo.site import SiteRegistry
from MDWFutils.cfo.storage import StorageStagingService
from tests.cfo.fakes import FakeCatalogRepository

_BASE_PARAMS = {
    "code_name": "grid",
    "lattice_volume": "24.24.24.64",
    "ogeom": "1.2.2.4",
    "nodes": 2,
    "gpus_per_node": 4,
    "walltime_minutes": 30,
    "queue_or_qos": "regular",
    "account": "m2986",
    "precision": "mixed",
    "rhs_batch": 8,
}


def _seed_completed_run(
    repo: FakeCatalogRepository,
    orchestrator: JobOrchestrator,
    *,
    site_id: str = "nersc-perlmutter",
    params: dict[str, Any] | None = None,
    throughput_gflops: float = 3000.0,
    validation_passed: bool = True,
    attach_validation: bool = True,
    state: JobState = JobState.COMPLETED,
    recorded_at: datetime | None = None,
) -> tuple[OperationRecord, BenchmarkRecord]:
    p = {**_BASE_PARAMS, **(params or {})}
    if site_id == "olcf-frontier-sim" and "account" not in (params or {}):
        p["account"] = "lgt104"
    plan: JobPlan = orchestrator.plan("usqcd-benchmark", site_id, p)
    op = repo.get_operation(plan.operation_id)
    assert op is not None

    ts = recorded_at or datetime.now(timezone.utc)
    report: ValidationReport | None = None
    if attach_validation:
        report = ValidationReport(
            validation_id=f"val-{op.operation_id}",
            operation_id=op.operation_id,
            passed=validation_passed,
            checks=[
                ValidationCheck(
                    name="numeric_stability",
                    passed=validation_passed,
                    observed="finite" if validation_passed else ["plaquette"],
                    threshold="finite",
                    message="ok" if validation_passed else "NaN detected",
                )
            ],
            created_at=ts,
        )

    op_updated = op.model_copy(
        update={
            "state": state,
            "validation": report,
            "updated_at": ts,
        }
    )
    repo.upsert_operation(op_updated)

    bm = BenchmarkRecord(
        benchmark_id=f"bm-{op.operation_id}",
        operation_id=op.operation_id,
        site_id=site_id,
        code_name=str(p["code_name"]),
        problem_size=str(p["lattice_volume"]),
        node_count=int(p["nodes"]),
        gpu_count=int(p["nodes"]) * int(p["gpus_per_node"]),
        wall_seconds=10.0,
        throughput_gflops=throughput_gflops,
        time_to_solution_s=10.0,
        memory_hwm_gb=24.0,
        solver_iterations=400,
        params_used=p,
        metrics_json={"throughput_gflops": throughput_gflops},
        recorded_at=ts,
    )
    repo.upsert_benchmark(bm)
    return op_updated, bm


def test_compare_benchmarks_speedup_ranking_and_single_baseline() -> None:
    repo = FakeCatalogRepository()
    registry = SiteRegistry.offline_mock()
    orchestrator = JobOrchestrator(repo, registry, StorageStagingService(), [USQCDBenchmarkPack()])
    optimizer = OptimizationEngine(repo, orchestrator)

    t0 = datetime(2026, 12, 18, 12, 0, 0, tzinfo=timezone.utc)
    op_slow, bm_slow = _seed_completed_run(
        repo, orchestrator, site_id="nersc-perlmutter", throughput_gflops=2000.0, recorded_at=t0
    )
    op_fast, bm_fast = _seed_completed_run(
        repo,
        orchestrator,
        site_id="olcf-frontier-sim",
        params={"rhs_batch": 4},
        throughput_gflops=4000.0,
        recorded_at=t0 + timedelta(seconds=5),
    )
    op_quda, bm_quda = _seed_completed_run(
        repo,
        orchestrator,
        site_id="nersc-perlmutter",
        params={"code_name": "quda"},
        throughput_gflops=2500.0,
        recorded_at=t0 + timedelta(seconds=10),
    )

    grid_rows = optimizer.compare_benchmarks(code_name="grid")
    assert [r["benchmark_id"] for r in grid_rows] == [bm_fast.benchmark_id, bm_slow.benchmark_id]
    assert grid_rows[0]["speedup_vs_baseline"] == 2.0
    assert grid_rows[1]["speedup_vs_baseline"] == 1.0
    assert grid_rows[0]["scope_key"] == "usqcd-benchmark:olcf-frontier-sim:grid"
    assert grid_rows[0]["validation_passed"] is True
    assert grid_rows[0]["validation_id"] == f"val-{op_fast.operation_id}"
    assert grid_rows[1]["operation_id"] == op_slow.operation_id

    quda_rows = optimizer.compare_benchmarks(code_name="quda")
    assert [r["benchmark_id"] for r in quda_rows] == [bm_quda.benchmark_id]
    assert quda_rows[0]["speedup_vs_baseline"] == 1.0
    assert quda_rows[0]["operation_id"] == op_quda.operation_id


def test_promote_defaults_enforces_all_five_run_bound_invariants_and_versioning() -> None:
    repo = FakeCatalogRepository()
    registry = SiteRegistry.offline_mock()
    orchestrator = JobOrchestrator(repo, registry, StorageStagingService(), [USQCDBenchmarkPack()])
    optimizer = OptimizationEngine(repo, orchestrator)

    scope_pm = "usqcd-benchmark:nersc-perlmutter:grid"

    # 1. Unknown operation
    with pytest.raises(CatalogConflictError):
        optimizer.promote_defaults(scope_pm, "op-missing", "bm-missing", "bad")

    # 2. Non-COMPLETED operation
    op_failed, bm_failed = _seed_completed_run(repo, orchestrator, state=JobState.FAILED)
    with pytest.raises(CatalogConflictError):
        optimizer.promote_defaults(scope_pm, op_failed.operation_id, bm_failed.benchmark_id, "failed state")

    # 3. Unvalidated or failed validation
    op_unval, bm_unval = _seed_completed_run(repo, orchestrator, attach_validation=False)
    with pytest.raises(CatalogConflictError):
        optimizer.promote_defaults(scope_pm, op_unval.operation_id, bm_unval.benchmark_id, "unvalidated")

    op_badval, bm_badval = _seed_completed_run(repo, orchestrator, validation_passed=False)
    with pytest.raises(CatalogConflictError):
        optimizer.promote_defaults(scope_pm, op_badval.operation_id, bm_badval.benchmark_id, "failed val")

    # 4. Cross-run mismatch (benchmark.operation_id != operation.operation_id)
    op_ok_1, bm_ok_1 = _seed_completed_run(repo, orchestrator, throughput_gflops=3200.0)
    op_ok_2, bm_ok_2 = _seed_completed_run(
        repo,
        orchestrator,
        params={"rhs_batch": 4},
        throughput_gflops=3900.0,
    )
    with pytest.raises(CatalogConflictError):
        optimizer.promote_defaults(scope_pm, op_ok_1.operation_id, bm_ok_2.benchmark_id, "cross-run")

    # 5. Mismatched validation.operation_id
    mismatched_val = op_ok_1.validation.model_copy(update={"operation_id": op_ok_2.operation_id})  # type: ignore[union-attr]
    repo.upsert_operation(op_ok_1.model_copy(update={"validation": mismatched_val}))
    with pytest.raises(CatalogConflictError):
        optimizer.promote_defaults(scope_pm, op_ok_1.operation_id, bm_ok_1.benchmark_id, "mismatched val op")

    # 6. Cross-site or cross-code scope mismatch
    with pytest.raises(CatalogConflictError):
        optimizer.promote_defaults(
            "usqcd-benchmark:olcf-frontier-sim:grid",
            op_ok_2.operation_id,
            bm_ok_2.benchmark_id,
            "cross-site",
        )
    with pytest.raises(CatalogConflictError):
        optimizer.promote_defaults(
            "usqcd-benchmark:nersc-perlmutter:quda",
            op_ok_2.operation_id,
            bm_ok_2.benchmark_id,
            "cross-code",
        )

    # 7. Valid promotion v1 -> v2 strictly copies benchmark.params_used
    v1 = optimizer.promote_defaults(
        scope_pm,
        op_ok_2.operation_id,
        bm_ok_2.benchmark_id,
        "Halved rhs_batch improves throughput",
    )
    assert v1.version == 1
    assert v1.is_active is True
    assert v1.previous_version is None
    assert v1.params == bm_ok_2.params_used
    assert v1.source_operation_id == op_ok_2.operation_id
    assert v1.source_benchmark_id == bm_ok_2.benchmark_id
    assert v1.source_validation_id == f"val-{op_ok_2.operation_id}"

    # Propose optimization diffs against active v1 defaults
    proposal = optimizer.propose_optimization(
        scope_pm,
        "nersc-perlmutter",
        "usqcd-benchmark",
        {**_BASE_PARAMS, "rhs_batch": 2},
        "Try rhs_batch=2",
    )
    assert proposal["rollback_version"] == 1
    assert proposal["diff"] == {"rhs_batch": {"before": 4, "after": 2}}
    assert proposal["operation"].state == JobState.PLANNED

    # Promote a third validated run -> v2 deactivates v1
    op_ok_3, bm_ok_3 = _seed_completed_run(
        repo,
        orchestrator,
        params={"rhs_batch": 2},
        throughput_gflops=4100.0,
    )
    v2 = optimizer.promote_defaults(scope_pm, op_ok_3.operation_id, bm_ok_3.benchmark_id, "v2 faster")
    assert v2.version == 2
    assert v2.previous_version == 1
    assert v2.is_active is True

    active = repo.get_active_defaults(scope_pm)
    assert active is not None and active.version == 2
    all_versions = repo.list_defaults(scope_key=scope_pm)
    assert len(all_versions) == 2
    v1_after = next(d for d in all_versions if d.version == 1)
    assert v1_after.is_active is False


def test_mongo_catalog_promote_defaults_roundtrip(monkeypatch: pytest.MonkeyPatch) -> None:
    import MDWFutils.backends.mongo_catalog as mongo_mod

    stored_defaults: list[dict[str, Any]] = []

    class _FakeCursor(list):
        def sort(self, *args: Any, **kwargs: Any) -> _FakeCursor:
            return self

    class _FakeCollection:
        def __init__(self, name: str) -> None:
            self.name = name

        def create_index(self, keys: Any, **kwargs: Any) -> str:
            return "idx"

        def find_one(self, query: dict[str, Any], projection: Any = None, sort: Any = None) -> Any:
            if self.name != "cfo_defaults":
                return None
            matches = [
                dict(d)
                for d in stored_defaults
                if all(d.get(k) == v for k, v in query.items())
            ]
            if not matches:
                return None
            matches.sort(key=lambda d: d["version"], reverse=True)
            return matches[0]

        def find(self, query: dict[str, Any], projection: Any = None) -> _FakeCursor:
            if self.name != "cfo_defaults":
                return _FakeCursor()
            matches = [
                dict(d)
                for d in stored_defaults
                if all(d.get(k) == v for k, v in query.items())
            ]
            matches.sort(key=lambda d: d["version"], reverse=True)
            return _FakeCursor(matches)

        def update_many(self, filt: dict[str, Any], update: dict[str, Any]) -> None:
            for d in stored_defaults:
                if all(d.get(k) == v for k, v in filt.items()):
                    d.update(update.get("$set", {}))

        def insert_one(self, doc: dict[str, Any]) -> None:
            stored_defaults.append(dict(doc))

    class _FakeDb:
        cfo_events = _FakeCollection("cfo_events")
        cfo_datasets = _FakeCollection("cfo_datasets")
        cfo_builds = _FakeCollection("cfo_builds")
        cfo_operations = _FakeCollection("cfo_operations")
        cfo_benchmarks = _FakeCollection("cfo_benchmarks")
        cfo_log_entries = _FakeCollection("cfo_log_entries")
        cfo_defaults = _FakeCollection("cfo_defaults")

    class _FakeClient:
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            pass

        def get_database(self) -> _FakeDb:
            return _FakeDb()

        def close(self) -> None:
            return None

    monkeypatch.setattr(mongo_mod, "MongoClient", _FakeClient)
    repo = mongo_mod.MongoCatalogRepository("mongodb://example.invalid/cfo", ensure_indexes=True)

    d1 = repo.promote_defaults_record(
        "usqcd-benchmark:nersc-perlmutter:grid",
        {"rhs_batch": 4},
        "bm-1",
        "op-1",
        "val-1",
        "v1",
    )
    assert d1.version == 1
    assert d1.previous_version is None

    d2 = repo.promote_defaults_record(
        "usqcd-benchmark:nersc-perlmutter:grid",
        {"rhs_batch": 2},
        "bm-2",
        "op-2",
        "val-2",
        "v2",
    )
    assert d2.version == 2
    assert d2.previous_version == 1

    active = repo.get_active_defaults("usqcd-benchmark:nersc-perlmutter:grid")
    assert active is not None and active.version == 2
    assert len(repo.list_defaults("usqcd-benchmark:nersc-perlmutter:grid")) == 2


def test_optimizer_enforces_site_limits_preserves_bindings_and_checks_lineage() -> None:
    repo = FakeCatalogRepository()
    registry = SiteRegistry.offline_mock()
    orchestrator = JobOrchestrator(repo, registry, StorageStagingService(), [USQCDBenchmarkPack()])
    optimizer = OptimizationEngine(repo, orchestrator)

    ds = repo.upsert_dataset(
        DatasetRecord(
            dataset_id="ds-opt-1",
            name="opt-ens",
            workspace="cosmon",
            pack_schema="usqcd-benchmark",
            compatibility_fingerprint="fp-opt-1",
        )
    )
    bld = repo.upsert_build(
        BuildRecord(
            build_id="bld-opt-1",
            site_id="nersc-perlmutter",
            software_name="grid",
            compatibility_fingerprint="fp-opt-1",
            gpu_arch="sm_80",
            binary_path="/opt/grid/bench_opt",
        )
    )

    # 1. Proposals exceeding site resource_limits are rejected
    scope_pm = "usqcd-benchmark:nersc-perlmutter:grid"
    with pytest.raises(CFOError, match="max_nodes"):
        optimizer.propose_optimization(
            scope_pm,
            "nersc-perlmutter",
            "usqcd-benchmark",
            {**_BASE_PARAMS, "nodes": 1_000_000},
            "excessive nodes",
        )
    with pytest.raises(CFOError, match="max_walltime_minutes"):
        optimizer.propose_optimization(
            scope_pm,
            "nersc-perlmutter",
            "usqcd-benchmark",
            {**_BASE_PARAMS, "walltime_minutes": 1_000_000},
            "excessive walltime",
        )
    with pytest.raises(CFOError, match="max_gpus_per_node"):
        optimizer.propose_optimization(
            scope_pm,
            "nersc-perlmutter",
            "usqcd-benchmark",
            {**_BASE_PARAMS, "gpus_per_node": 8},
            "too many gpus for Perlmutter",
        )

    # 2. Retries via base_operation_id preserve dataset_id and build_id bindings
    base_plan = orchestrator.plan(
        "usqcd-benchmark",
        "nersc-perlmutter",
        _BASE_PARAMS,
        dataset_id=ds.dataset_id,
        build_id=bld.build_id,
    )
    retry = optimizer.propose_optimization(
        scope_pm,
        "nersc-perlmutter",
        "usqcd-benchmark",
        {**_BASE_PARAMS, "rhs_batch": 4},
        "halve rhs_batch",
        base_operation_id=base_plan.operation_id,
    )
    assert retry["operation"].dataset_id == ds.dataset_id
    assert retry["operation"].build_id == bld.build_id
    assert retry["plan"].spec.dataset_id == ds.dataset_id
    assert retry["plan"].spec.build_id == bld.build_id

    # 3. compare_benchmarks rejects foreign ValidationReport or non-COMPLETED op
    op_ok, bm_ok = _seed_completed_run(repo, orchestrator, throughput_gflops=3100.0)
    assert op_ok.validation is not None
    foreign_val = op_ok.validation.model_copy(update={"operation_id": "op-someone-else"})
    repo.upsert_operation(op_ok.model_copy(update={"validation": foreign_val}))
    rows = optimizer.compare_benchmarks(code_name="grid")
    by_bm = {r["benchmark_id"]: r for r in rows}
    assert by_bm[bm_ok.benchmark_id]["validation_passed"] is False
    assert by_bm[bm_ok.benchmark_id]["validation_id"] is None
