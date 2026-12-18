"""End-to-end offline closed-loop AI test for CFO Slice 2."""

from __future__ import annotations

import asyncio
import io
import json
from typing import Any

import pytest
from fastapi.testclient import TestClient

from MDWFutils.cfo.cli import run_cli
from MDWFutils.cfo.jobs import JobState
from MDWFutils.cfo.mcp_server import create_mcp_server
from MDWFutils.cfo.orchestrator import JobOrchestrator
from MDWFutils.cfo.outpost_api import create_workbench_app
from MDWFutils.cfo.packs import USQCDBenchmarkPack
from MDWFutils.cfo.site import SiteRegistry
from MDWFutils.cfo.storage import StorageStagingService
from tests.cfo.fakes import FakeCatalogRepository

_BASE_GRID_PARAMS = {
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


def _extract_mcp_json(result: Any) -> dict[str, Any]:
    structured = getattr(result, "structured_content", None)
    if isinstance(structured, dict):
        return structured
    content = getattr(result, "content", result)
    if isinstance(content, tuple) and len(content) == 2 and isinstance(content[1], dict):
        return content[1]
    if isinstance(content, list) and content:
        first = content[0]
        text = getattr(first, "text", None)
        if isinstance(text, str):
            return json.loads(text)
    raise AssertionError(f"Unable to extract JSON payload from MCP result: {result!r}")


def test_end_to_end_closed_loop_gpu_oom_diagnosis_retry_validation_and_promote() -> None:
    repo = FakeCatalogRepository()
    registry = SiteRegistry.offline_mock()
    orchestrator = JobOrchestrator(
        repo,
        registry,
        StorageStagingService(),
        [USQCDBenchmarkPack()],
    )
    mcp = create_mcp_server(repo, registry, orchestrator=orchestrator)
    api = TestClient(create_workbench_app(repo, registry, orchestrator=orchestrator))

    # 0. Seed a baseline completed run (rhs_batch=8) so we can verify speedup > 1.0 after patch
    baseline_plan = orchestrator.plan("usqcd-benchmark", "nersc-perlmutter", _BASE_GRID_PARAMS)
    baseline_sub = orchestrator.submit(baseline_plan.plan_id, allow_submit=True)
    baseline_done = orchestrator.sync_status(baseline_sub.operation_id)
    assert baseline_done.state == JobState.COMPLETED
    baseline_bm = repo.get_benchmark(f"bm-{baseline_done.operation_id}")
    assert baseline_bm is not None

    # 1. Plan & submit Grid benchmark with inject_failure="GPU_OOM"
    fail_plan = orchestrator.plan(
        "usqcd-benchmark",
        "nersc-perlmutter",
        {**_BASE_GRID_PARAMS, "inject_failure": "GPU_OOM"},
    )
    fail_sub = orchestrator.submit(fail_plan.plan_id, allow_submit=True)

    # 2. sync_status detects FAILED, fetches stderr tail, and stores GPU_OOM LogEntryRecord
    failed_op = orchestrator.sync_status(fail_sub.operation_id)
    assert failed_op.state == JobState.FAILED
    assert failed_op.exit_code != 0
    assert failed_op.diagnosis_id == f"log-{failed_op.operation_id}"
    log_entry = repo.get_log_entry(failed_op.diagnosis_id)
    assert log_entry is not None
    assert log_entry.error_class == "GPU_OOM"
    assert log_entry.suggested_patch["rhs_batch"] == 4
    assert log_entry.suggested_patch["inject_failure"] is None

    # REST diagnose endpoint matches the failed operation
    diag_resp = api.post("/api/v1/logs/diagnose", json={"operation_id": failed_op.operation_id})
    assert diag_resp.status_code == 200
    diag_json = diag_resp.json()
    assert diag_json["diagnosis"]["error_class"] == "GPU_OOM"
    assert diag_json["suggested_patch"]["rhs_batch"] == 4

    # 3. Call MCP cfo_diagnose_and_propose -> creates PLANNED retry with halved rhs_batch & cleared inject_failure
    propose_res = _extract_mcp_json(
        asyncio.run(
            mcp.call_tool(
                "cfo_diagnose_and_propose",
                {
                    "operation_id": failed_op.operation_id,
                    "rationale": "Halve rhs_batch to recover from GPU_OOM",
                },
            )
        )
    )
    assert propose_res["diagnosis"]["error_class"] == "GPU_OOM"
    assert propose_res["diff"]["rhs_batch"] == {"before": 8, "after": 4}
    assert propose_res["operation"]["state"] == "PLANNED"
    retry_plan_id = propose_res["plan"]["plan_id"]
    retry_op_id = propose_res["operation"]["operation_id"]
    assert propose_res["plan"]["spec"]["metadata"]["rhs_batch"] == 4
    assert "inject_failure" not in propose_res["plan"]["spec"]["metadata"]

    # 4. Approve & submit retry via REST API, then sync via REST API
    sub_resp = api.post("/api/v1/jobs/submit", json={"plan_id": retry_plan_id, "confirm": True})
    assert sub_resp.status_code == 200
    assert sub_resp.json()["operation"]["state"] == "QUEUED"

    sync_resp = api.post(f"/api/v1/jobs/{retry_op_id}/sync")
    assert sync_resp.status_code == 200
    retry_done = sync_resp.json()["operation"]
    assert retry_done["state"] == "COMPLETED"
    assert retry_done["validation"]["passed"] is True

    # Repeated sync_status is idempotent (no duplicate BenchmarkRecord or EventRecord)
    orchestrator.sync_status(retry_op_id)
    assert len(repo.list_events(source="spool", operation_id=retry_op_id)) == 1
    retry_bm = repo.get_benchmark(f"bm-{retry_op_id}")
    assert retry_bm is not None
    assert retry_bm.throughput_gflops > baseline_bm.throughput_gflops
    assert retry_bm.params_used["rhs_batch"] == 4

    # 5. REST defaults/promote rejects extra params field (422) and failed operation (409)
    scope_key = "usqcd-benchmark:nersc-perlmutter:grid"
    bad_extra = api.post(
        "/api/v1/defaults/promote",
        json={
            "scope_key": scope_key,
            "operation_id": retry_op_id,
            "benchmark_id": retry_bm.benchmark_id,
            "rationale": "should fail",
            "params": {"rhs_batch": 999},
        },
    )
    assert bad_extra.status_code == 422

    bad_cross = api.post(
        "/api/v1/defaults/promote",
        json={
            "scope_key": scope_key,
            "operation_id": baseline_done.operation_id,
            "benchmark_id": retry_bm.benchmark_id,
            "rationale": "cross-run mismatch",
        },
    )
    assert bad_cross.status_code == 409

    # 6. Call MCP cfo_promote_defaults -> promotes retry run's params_used to v1 with full lineage
    promoted_res = _extract_mcp_json(
        asyncio.run(
            mcp.call_tool(
                "cfo_promote_defaults",
                {
                    "scope_key": scope_key,
                    "operation_id": retry_op_id,
                    "benchmark_id": retry_bm.benchmark_id,
                    "rationale": "Validated GPU_OOM fix achieves higher GFLOP/s",
                },
            )
        )
    )
    defaults = promoted_res["defaults"]
    assert defaults["scope_key"] == scope_key
    assert defaults["version"] == 1
    assert defaults["is_active"] is True
    assert defaults["params"] == retry_bm.params_used
    assert defaults["source_operation_id"] == retry_op_id
    assert defaults["source_benchmark_id"] == retry_bm.benchmark_id
    assert defaults["source_validation_id"] == retry_done["validation"]["validation_id"]

    # 7. REST GET /api/v1/benchmarks, POST /api/v1/optimize/propose, GET /api/v1/events, CLI benchmarks
    bm_list_resp = api.get("/api/v1/benchmarks", params={"code_name": "grid"})
    assert bm_list_resp.status_code == 200
    bm_rows = bm_list_resp.json()["benchmarks"]
    assert len(bm_rows) == 2
    assert bm_rows[0]["benchmark_id"] == retry_bm.benchmark_id
    assert bm_rows[0]["speedup_vs_baseline"] > 1.0
    assert bm_rows[0]["validation_passed"] is True

    opt_resp = api.post(
        "/api/v1/optimize/propose",
        json={
            "scope_key": scope_key,
            "site_id": "nersc-perlmutter",
            "pack_name": "usqcd-benchmark",
            "candidate_params": {**_BASE_GRID_PARAMS, "rhs_batch": 2},
            "rationale": "Explore rhs_batch=2",
        },
    )
    assert opt_resp.status_code == 200
    assert opt_resp.json()["rollback_version"] == 1
    assert opt_resp.json()["diff"] == {"rhs_batch": {"before": 4, "after": 2}}

    mcp_events = api.get("/api/v1/events", params={"source": "mcp"}).json()["events"]
    tools_recorded = {ev["payload"].get("tool") for ev in mcp_events}
    assert {"cfo_diagnose_and_propose", "cfo_promote_defaults"} <= tools_recorded

    cli_out = io.StringIO()
    rc = run_cli(
        ["benchmarks", "--code", "grid", "--json", "--offline-mock"],
        registry=registry,
        repo=repo,
        stdout=cli_out,
    )
    assert rc == 0
    cli_payload = json.loads(cli_out.getvalue())
    assert len(cli_payload["benchmarks"]) == 2


@pytest.mark.parametrize(
    ("failure_mode", "expected_state"),
    [
        ("GPU_OOM", JobState.FAILED),
        ("WALLTIME_LIMIT", JobState.TIMEOUT),
        ("SOLVER_NONCONVERGENCE", JobState.FAILED),
        ("MPI_COMM_ERROR", JobState.FAILED),
    ],
)
def test_mock_iri_failure_injection_modes_diagnose_end_to_end(
    failure_mode: str,
    expected_state: JobState,
) -> None:
    repo = FakeCatalogRepository()
    registry = SiteRegistry.offline_mock()
    orchestrator = JobOrchestrator(repo, registry, StorageStagingService(), [USQCDBenchmarkPack()])

    plan = orchestrator.plan(
        "usqcd-benchmark",
        "nersc-perlmutter",
        {**_BASE_GRID_PARAMS, "inject_failure": failure_mode},
    )
    sub = orchestrator.submit(plan.plan_id, allow_submit=True)
    synced = orchestrator.sync_status(sub.operation_id)

    assert synced.state == expected_state
    assert synced.exit_code is not None and synced.exit_code != 0
    assert synced.diagnosis_id == f"log-{synced.operation_id}"
    log_entry = repo.get_log_entry(synced.diagnosis_id)
    assert log_entry is not None
    assert log_entry.error_class == failure_mode
    assert repo.get_benchmark(f"bm-{synced.operation_id}") is None
