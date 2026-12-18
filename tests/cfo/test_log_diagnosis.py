"""Unit tests for LogDiagnosisEngine, fixtures, keyword ranking, and Mongo text/TTL setup."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import pytest

from MDWFutils.cfo.catalog import LogEntryRecord, OperationRecord
from MDWFutils.cfo.jobs import JobState
from MDWFutils.cfo.log_diagnosis import LogDiagnosisEngine
from tests.cfo.fakes import FakeCatalogRepository

FIXTURES_DIR = Path(__file__).resolve().parent / "fixtures" / "logs"


@pytest.mark.parametrize(
    ("filename", "expected_class", "expected_key", "expected_val"),
    [
        ("gpu_oom.log", "GPU_OOM", "rhs_batch", 4),
        ("walltime_limit.log", "WALLTIME_LIMIT", "walltime_minutes", 60),
        ("solver_nonconvergence.log", "SOLVER_NONCONVERGENCE", "precision", "double"),
        ("mpi_comm_error.log", "MPI_COMM_ERROR", "ogeom", "1.2.2.2"),
    ],
)
def test_log_diagnosis_classifies_all_four_usqcd_fixtures(
    filename: str,
    expected_class: str,
    expected_key: str,
    expected_val: Any,
) -> None:
    raw_log = (FIXTURES_DIR / filename).read_text(encoding="utf-8")
    engine = LogDiagnosisEngine()
    result = engine.classify_error(
        raw_log,
        params={"rhs_batch": 8, "walltime_minutes": 30, "ogeom": "1.2.2.4"},
    )

    assert result["error_class"] == expected_class
    assert result["suggested_patch"][expected_key] == expected_val
    assert result["suggested_patch"]["inject_failure"] is None
    assert result["excerpt"]


def test_log_diagnosis_unknown_fallback_and_patch_bounds_and_secret_scrubbing() -> None:
    engine = LogDiagnosisEngine()

    # Unknown fallback
    unknown = engine.classify_error("Unexpected segmentation fault in unknown library.")
    assert unknown["error_class"] == "UNKNOWN"
    assert unknown["suggested_patch"] == {"inject_failure": None}

    # rhs_batch halves safely and never drops below 1
    oom_floor = engine.classify_error(
        "HIP out of memory (hipErrorOutOfMemory)",
        params={"rhs_batch": 1, "ogeom": "1.2.2.4"},
    )
    assert oom_floor["error_class"] == "GPU_OOM"
    assert oom_floor["suggested_patch"]["rhs_batch"] == 1
    assert oom_floor["suggested_patch"]["ogeom"] == "1.2.2.2"

    # walltime_minutes caps at 720
    wall_cap = engine.classify_error(
        "CANCELLED AT 2026-12-18T12:00:00 DUE TO TIME LIMIT",
        params={"walltime_minutes": 500},
    )
    assert wall_cap["error_class"] == "WALLTIME_LIMIT"
    assert wall_cap["suggested_patch"]["walltime_minutes"] == 720

    # Secrets are scrubbed before storing LogEntryRecord
    repo = FakeCatalogRepository()
    engine_with_repo = LogDiagnosisEngine(repo)
    op = repo.upsert_operation(
        OperationRecord(
            operation_id="op-secret-1",
            site_id="nersc-perlmutter",
            resource_id="perlmutter",
            pack_name="usqcd-benchmark",
            state=JobState.FAILED,
            idempotency_key="idem-secret-1",
        )
    )
    entry = engine_with_repo.diagnose_operation(
        op,
        "Authorization: Bearer super-secret-token-12345\nFATAL: CUDA out of memory",
        persist=True,
    )
    assert "super-secret-token-12345" not in entry.excerpt
    assert "[REDACTED]" in entry.excerpt


def test_fake_search_logs_ranking_and_diagnose_historical_matches() -> None:
    repo = FakeCatalogRepository()
    now = datetime(2026, 12, 18, 12, 0, 0, tzinfo=timezone.utc)

    repo.upsert_log_entry(
        LogEntryRecord(
            log_id="log-hist-oom",
            operation_id="op-old-1",
            site_id="nersc-perlmutter",
            error_class="GPU_OOM",
            severity="fatal",
            summary="CUDA out of memory allocating multi-RHS vectors on A100",
            excerpt="cudaErrorMemoryAllocation: out of memory with rhs_batch=16",
            suggested_fix="Halve rhs_batch to 8 to fit within 40GB HBM.",
            suggested_patch={"rhs_batch": 8, "inject_failure": None},
            created_at=now - timedelta(hours=2),
        )
    )
    repo.upsert_log_entry(
        LogEntryRecord(
            log_id="log-hist-mpi",
            operation_id="op-old-2",
            site_id="olcf-frontier-sim",
            error_class="MPI_COMM_ERROR",
            severity="error",
            summary="libfabric OFI match list overflow on Frontier",
            excerpt="MPICH PMI_Abort called on rank 3",
            suggested_fix="Reduce inter-node MPI collectives.",
            suggested_patch={"ogeom": "1.1.2.4", "inject_failure": None},
            created_at=now - timedelta(hours=1),
        )
    )

    ranked = repo.search_logs(query="CUDA out of memory rhs_batch", limit=5)
    assert [r.log_id for r in ranked] == ["log-hist-oom"]

    op_cur = repo.upsert_operation(
        OperationRecord(
            operation_id="op-cur-oom",
            site_id="nersc-perlmutter",
            resource_id="perlmutter",
            pack_name="usqcd-benchmark",
            state=JobState.FAILED,
            idempotency_key="idem-cur-oom",
            diagnosis_id="log-cur-oom",
        )
    )
    engine = LogDiagnosisEngine(repo)
    engine.diagnose_operation(
        op_cur,
        (FIXTURES_DIR / "gpu_oom.log").read_text(encoding="utf-8"),
        persist=True,
        log_id="log-cur-oom",
    )

    diag = engine.diagnose(operation_id="op-cur-oom", limit=5)
    assert diag["diagnosis"] is not None
    assert diag["diagnosis"].error_class == "GPU_OOM"
    assert [m.log_id for m in diag["historical_matches"]] == ["log-hist-oom"]
    assert diag["suggested_patch"] == {"rhs_batch": 4, "inject_failure": None}


def test_mongo_catalog_creates_slice2_indexes_and_respects_log_ttl(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import MDWFutils.backends.mongo_catalog as mongo_mod

    recorded_indexes: dict[str, list[tuple[Any, dict[str, Any]]]] = {}

    class _FakeCollection:
        def __init__(self, name: str) -> None:
            self.name = name

        def create_index(self, keys: Any, **kwargs: Any) -> str:
            recorded_indexes.setdefault(self.name, []).append((keys, kwargs))
            return "idx"

    class _FakeDb:
        def __init__(self) -> None:
            self.cfo_events = _FakeCollection("cfo_events")
            self.cfo_datasets = _FakeCollection("cfo_datasets")
            self.cfo_builds = _FakeCollection("cfo_builds")
            self.cfo_operations = _FakeCollection("cfo_operations")
            self.cfo_benchmarks = _FakeCollection("cfo_benchmarks")
            self.cfo_log_entries = _FakeCollection("cfo_log_entries")
            self.cfo_defaults = _FakeCollection("cfo_defaults")

    class _FakeClient:
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            pass

        def get_database(self) -> _FakeDb:
            return _FakeDb()

        def close(self) -> None:
            return None

    monkeypatch.setattr(mongo_mod, "MongoClient", _FakeClient)
    monkeypatch.setenv("CFO_LOG_TTL_DAYS", "30")
    mongo_mod.MongoCatalogRepository("mongodb://example.invalid/cfo", ensure_indexes=True)

    log_indexes = recorded_indexes["cfo_log_entries"]
    assert any(
        keys == [("summary", "text"), ("excerpt", "text"), ("suggested_fix", "text")]
        for keys, _ in log_indexes
    )
    ttl_indexes = [kw for keys, kw in log_indexes if keys == "created_at" and "expireAfterSeconds" in kw]
    assert len(ttl_indexes) == 1
    assert ttl_indexes[0]["expireAfterSeconds"] == 30 * 86400

    # CFO_LOG_TTL_DAYS <= 0 skips TTL index
    recorded_indexes.clear()
    monkeypatch.setenv("CFO_LOG_TTL_DAYS", "0")
    mongo_mod.MongoCatalogRepository("mongodb://example.invalid/cfo", ensure_indexes=True)
    assert not any(
        keys == "created_at" and "expireAfterSeconds" in kw
        for keys, kw in recorded_indexes["cfo_log_entries"]
    )


def test_log_diagnosis_avoids_mpi_banner_false_positives_and_preserves_valid_ogeom_divisors() -> None:
    engine = LogDiagnosisEngine()
    banner = "[2026-12-18T14:35:02Z] Initializing Cray MPICH + OFI libfabric GPU-direct RDMA transport"

    # Startup banner alone or with unrelated crash must NOT classify as MPI_COMM_ERROR
    assert engine.classify_error(banner)["error_class"] == "UNKNOWN"
    segfault = engine.classify_error(f"{banner}\nSegmentation fault (core dumped)")
    assert segfault["error_class"] == "UNKNOWN"

    # Broadened residual.*NaN matches even when preceded by MPI startup banner
    nan_solver = engine.classify_error(f"{banner}\nIteration 50: residual norm = NaN")
    assert nan_solver["error_class"] == "SOLVER_NONCONVERGENCE"
    assert nan_solver["suggested_patch"]["precision"] == "double"

    # Geometry patches must always divide lattice_volume extents
    for log_line in ("CUDA out of memory", "PMI_Abort(1)"):
        res = engine.classify_error(
            log_line,
            params={"rhs_batch": 1, "lattice_volume": "24.24.24.15", "ogeom": "1.1.1.5"},
        )
        geom = res["suggested_patch"]["ogeom"]
        assert geom != "1.1.1.2"
        assert all(
            int(v) % int(g) == 0
            for v, g in zip("24.24.24.15".split("."), geom.split("."), strict=True)
        )

    # UNKNOWN diagnosis must NOT auto-adopt an unrelated historical WALLTIME_LIMIT patch
    repo = FakeCatalogRepository()
    repo.upsert_log_entry(
        LogEntryRecord(
            log_id="log-hist-wall",
            operation_id="op-old-wall",
            site_id="nersc-perlmutter",
            error_class="WALLTIME_LIMIT",
            severity="error",
            summary="Job hit walltime limit failure on Perlmutter",
            excerpt="DUE TO TIME LIMIT",
            suggested_fix="Extend walltime_minutes to 120.",
            suggested_patch={"walltime_minutes": 120, "inject_failure": None},
            created_at=datetime(2026, 12, 18, 11, 0, 0, tzinfo=timezone.utc),
        )
    )
    op_unk = repo.upsert_operation(
        OperationRecord(
            operation_id="op-unk-segfault",
            site_id="nersc-perlmutter",
            resource_id="perlmutter",
            pack_name="usqcd-benchmark",
            state=JobState.FAILED,
            idempotency_key="idem-unk-segfault",
        )
    )
    eng_repo = LogDiagnosisEngine(repo)
    eng_repo.diagnose_operation(op_unk, "Segmentation fault in libc", persist=True)
    diag = eng_repo.diagnose(operation_id="op-unk-segfault")
    assert diag["diagnosis"] is not None
    assert diag["diagnosis"].error_class == "UNKNOWN"
    assert diag["suggested_patch"] == {"inject_failure": None}
