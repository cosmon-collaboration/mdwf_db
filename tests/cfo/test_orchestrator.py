"""Offline orchestration, REST API, MCP cross-process, and CLI tests for Slice 1."""

from __future__ import annotations

import asyncio
import io
import json
from typing import Any

import pytest
from fastapi.testclient import TestClient

from MDWFutils.cfo.catalog import BuildRecord, DatasetRecord
from MDWFutils.cfo.cli import run_cli
from MDWFutils.cfo.exceptions import (
    CompatibilityMismatchError,
    PathTraversalError,
    SubmitGuardrailError,
)
from MDWFutils.cfo.jobs import JobState
from MDWFutils.cfo.mcp_server import create_mcp_server
from MDWFutils.cfo.orchestrator import JobOrchestrator
from MDWFutils.cfo.outpost_api import create_workbench_app
from MDWFutils.cfo.packs import USQCDBenchmarkPack
from MDWFutils.cfo.site import SiteRegistry
from MDWFutils.cfo.storage import StorageStagingService, StorageTier
from tests.cfo.fakes import FakeCatalogRepository

_GRID_PARAMS = {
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


def test_orchestrator_dual_site_plan_submit_sync_and_live_site_counts() -> None:
    repo = FakeCatalogRepository()
    registry = SiteRegistry.offline_mock()
    orchestrator = JobOrchestrator(
        repo,
        registry,
        StorageStagingService(),
        [USQCDBenchmarkPack()],
    )
    app = create_workbench_app(repo, registry, orchestrator=orchestrator)
    api = TestClient(app)

    for site_id, account in (("nersc-perlmutter", "m2986"), ("olcf-frontier-sim", "lgt104")):
        params = {**_GRID_PARAMS, "account": account}
        plan = orchestrator.plan("usqcd-benchmark", site_id, params)
        op_planned = repo.get_operation(plan.operation_id)
        assert op_planned is not None
        assert op_planned.state == JobState.PLANNED
        assert op_planned.facility_job_id is None

        with pytest.raises(SubmitGuardrailError):
            orchestrator.submit(plan.plan_id, allow_submit=False)

        submitted = orchestrator.submit(plan.plan_id, allow_submit=True)
        assert submitted.state == JobState.QUEUED
        assert submitted.facility_job_id is not None

        # Active operations count on GET /api/v1/sites reflects QUEUED job
        sites_resp = api.get("/api/v1/sites").json()["sites"]
        by_site = {s["profile"]["site_id"]: s for s in sites_resp}
        assert by_site[site_id]["active_operations"] == 1

        synced = orchestrator.sync_status(submitted.operation_id)
        assert synced.state == JobState.COMPLETED
        assert synced.exit_code == 0

        # Synthetic .cfo_spool/ event was ingested idempotently
        spool_events = repo.list_events(source="spool", operation_id=submitted.operation_id)
        assert len(spool_events) == 1
        assert spool_events[0].event_type == "benchmark_metrics"

        # Active operations drops back to 0 once COMPLETED
        sites_after = api.get("/api/v1/sites").json()["sites"]
        by_site_after = {s["profile"]["site_id"]: s for s in sites_after}
        assert by_site_after[site_id]["active_operations"] == 0


def test_cross_process_mcp_plan_and_workbench_submit_plus_guardrails(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    repo = FakeCatalogRepository()
    registry = SiteRegistry.offline_mock()
    mcp = create_mcp_server(repo, registry)
    api = TestClient(create_workbench_app(repo, registry))

    # 1. MCP agent plans a job in one process/channel
    plan_res = asyncio.run(
        mcp.call_tool(
            "cfo_plan_job",
            {
                "pack_name": "usqcd-benchmark",
                "site_id": "nersc-perlmutter",
                "params": _GRID_PARAMS,
            },
        )
    )
    planned_payload = _extract_mcp_json(plan_res)
    plan_id = planned_payload["plan"]["plan_id"]
    operation_id = planned_payload["operation"]["operation_id"]
    assert planned_payload["operation"]["state"] == "PLANNED"

    # 2. MCP cfo_submit_job fails when CFO_MCP_ALLOW_SUBMIT is unset or confirm=False
    monkeypatch.delenv("CFO_MCP_ALLOW_SUBMIT", raising=False)
    with pytest.raises(Exception) as exc_unset:
        asyncio.run(mcp.call_tool("cfo_submit_job", {"plan_id": plan_id, "confirm": True}))
    assert isinstance(exc_unset.value, SubmitGuardrailError) or isinstance(
        exc_unset.value.__cause__, SubmitGuardrailError
    )

    monkeypatch.setenv("CFO_MCP_ALLOW_SUBMIT", "1")
    with pytest.raises(Exception) as exc_no_confirm:
        asyncio.run(mcp.call_tool("cfo_submit_job", {"plan_id": plan_id, "confirm": False}))
    assert isinstance(exc_no_confirm.value, SubmitGuardrailError) or isinstance(
        exc_no_confirm.value.__cause__, SubmitGuardrailError
    )

    # 3. Workbench API rejects submit without confirm=true (HTTP 400)
    bad_submit = api.post("/api/v1/jobs/submit", json={"plan_id": plan_id, "confirm": False})
    assert bad_submit.status_code == 400

    # 4. Reviewer approves and submits via Workbench POST /api/v1/jobs/submit (HTTP 200)
    good_submit = api.post("/api/v1/jobs/submit", json={"plan_id": plan_id, "confirm": True})
    assert good_submit.status_code == 200
    submitted_op = good_submit.json()["operation"]
    assert submitted_op["operation_id"] == operation_id
    assert submitted_op["state"] == "QUEUED"
    assert submitted_op["facility_job_id"] is not None

    # 5. Second submit attempt on same plan_id returns HTTP 409 (already claimed)
    second_submit = api.post("/api/v1/jobs/submit", json={"plan_id": plan_id, "confirm": True})
    assert second_submit.status_code == 409

    # 6. Sync via API and via MCP
    sync_resp = api.post(f"/api/v1/jobs/{operation_id}/sync")
    assert sync_resp.status_code == 200
    assert sync_resp.json()["operation"]["state"] == "COMPLETED"

    # Unknown operation_id returns HTTP 404
    missing_sync = api.post("/api/v1/jobs/op-does-not-exist/sync")
    assert missing_sync.status_code == 404

    # Operations filter endpoint + MCP cfo_query_catalog + cfo_sync_operation
    ops_list = api.get("/api/v1/operations", params={"site_id": "nersc-perlmutter"}).json()["operations"]
    assert [o["operation_id"] for o in ops_list] == [operation_id]

    cat_res = _extract_mcp_json(
        asyncio.run(mcp.call_tool("cfo_query_catalog", {"site_id": "nersc-perlmutter"}))
    )
    assert len(cat_res["operations"]) == 1

    mcp_sync_res = _extract_mcp_json(
        asyncio.run(mcp.call_tool("cfo_sync_operation", {"operation_id": operation_id}))
    )
    assert mcp_sync_res["operation"]["state"] == "COMPLETED"

    # Plan another job and test guarded MCP cfo_submit_job when allowed + confirmed
    plan_res_2 = _extract_mcp_json(
        asyncio.run(
            mcp.call_tool(
                "cfo_plan_job",
                {
                    "pack_name": "usqcd-benchmark",
                    "site_id": "olcf-frontier-sim",
                    "params": {**_GRID_PARAMS, "account": "lgt104"},
                },
            )
        )
    )
    mcp_submit_res = _extract_mcp_json(
        asyncio.run(
            mcp.call_tool(
                "cfo_submit_job",
                {"plan_id": plan_res_2["plan"]["plan_id"], "confirm": True},
            )
        )
    )
    assert mcp_submit_res["operation"]["state"] == "QUEUED"


def test_compatibility_mismatch_blocks_planning_in_orchestrator_and_api() -> None:
    repo = FakeCatalogRepository()
    registry = SiteRegistry.offline_mock()
    orchestrator = JobOrchestrator(
        repo,
        registry,
        StorageStagingService(),
        [USQCDBenchmarkPack()],
    )
    api = TestClient(create_workbench_app(repo, registry, orchestrator=orchestrator))

    repo.upsert_dataset(
        DatasetRecord(
            dataset_id="ds-a",
            name="ens-a",
            workspace="cosmon",
            pack_schema="cosmon.mobius_dwf",
            compatibility_fingerprint="fp-alpha",
        )
    )
    repo.upsert_build(
        BuildRecord(
            build_id="bld-b",
            site_id="nersc-perlmutter",
            software_name="grid",
            compatibility_fingerprint="fp-beta",
            gpu_arch="sm_80",
            binary_path="/opt/grid/bench",
        )
    )

    with pytest.raises(CompatibilityMismatchError):
        orchestrator.plan(
            "usqcd-benchmark",
            "nersc-perlmutter",
            _GRID_PARAMS,
            dataset_id="ds-a",
            build_id="bld-b",
        )

    resp = api.post(
        "/api/v1/jobs/plan",
        json={
            "pack_name": "usqcd-benchmark",
            "site_id": "nersc-perlmutter",
            "params": _GRID_PARAMS,
            "dataset_id": "ds-a",
            "build_id": "bld-b",
        },
    )
    assert resp.status_code == 409


def test_cli_plan_submit_sync_offline() -> None:
    repo = FakeCatalogRepository()
    registry = SiteRegistry.offline_mock()

    plan_out = io.StringIO()
    rc_plan = run_cli(
        [
            "plan",
            "--pack",
            "usqcd-benchmark",
            "--site",
            "nersc-perlmutter",
            "--params-json",
            json.dumps(_GRID_PARAMS),
            "--json",
            "--offline-mock",
        ],
        registry=registry,
        repo=repo,
        stdout=plan_out,
    )
    assert rc_plan == 0
    planned = json.loads(plan_out.getvalue())
    plan_id = planned["plan"]["plan_id"]
    op_id = planned["operation"]["operation_id"]

    # Missing --confirm fails cleanly
    rc_no_confirm = run_cli(
        ["submit", "--plan-id", plan_id, "--offline-mock"],
        registry=registry,
        repo=repo,
        stdout=io.StringIO(),
    )
    assert rc_no_confirm == 1

    submit_out = io.StringIO()
    rc_submit = run_cli(
        ["submit", "--plan-id", plan_id, "--confirm", "--json", "--offline-mock"],
        registry=registry,
        repo=repo,
        stdout=submit_out,
    )
    assert rc_submit == 0
    assert json.loads(submit_out.getvalue())["operation"]["state"] == "QUEUED"

    sync_out = io.StringIO()
    rc_sync = run_cli(
        ["sync", op_id, "--json", "--offline-mock"],
        registry=registry,
        repo=repo,
        stdout=sync_out,
    )
    assert rc_sync == 0
    assert json.loads(sync_out.getvalue())["operation"]["state"] == "COMPLETED"


def test_repeated_plans_isolate_run_dirs_and_reject_mismatched_or_unidentified_spool_events() -> None:
    repo = FakeCatalogRepository()
    registry = SiteRegistry.offline_mock()
    staging = StorageStagingService()
    orchestrator = JobOrchestrator(repo, registry, staging, [USQCDBenchmarkPack()])

    plan_a = orchestrator.plan("usqcd-benchmark", "nersc-perlmutter", _GRID_PARAMS)
    plan_b = orchestrator.plan("usqcd-benchmark", "nersc-perlmutter", _GRID_PARAMS)

    assert plan_a.spec.working_dir != plan_b.spec.working_dir
    assert plan_a.spec.working_dir.endswith(f"/{plan_a.operation_id}")
    assert plan_b.spec.working_dir.endswith(f"/{plan_b.operation_id}")
    assert plan_a.spec.environment["CFO_OPERATION_ID"] == plan_a.operation_id
    assert plan_b.spec.environment["CFO_OPERATION_ID"] == plan_b.operation_id

    site = registry.get_profile("nersc-perlmutter")
    staged_script = staging.resolve_remote_path(site, plan_a.staging_plan.target_location, "run_benchmark.sh")
    assert staged_script == plan_a.spec.arguments[0]

    submitted_a = orchestrator.submit(plan_a.plan_id, allow_submit=True)
    client = registry.get_client("nersc-perlmutter")

    # Inject a foreign-operation spool event and an event without event_id
    foreign_event = {
        "event_id": "evt-foreign-run",
        "source": "spool",
        "event_type": "benchmark_metrics",
        "site_id": "nersc-perlmutter",
        "operation_id": plan_b.operation_id,
        "payload": {"throughput_gflops": 9999.0},
    }
    no_id_event = {
        "source": "spool",
        "event_type": "benchmark_metrics",
        "site_id": "nersc-perlmutter",
        "operation_id": plan_a.operation_id,
        "payload": {"throughput_gflops": 1234.0},
    }
    client.stage_file(
        f"{plan_a.spec.spool_dir}/foreign.json",
        json.dumps(foreign_event).encode("utf-8"),
    )
    client.stage_file(
        f"{plan_a.spec.spool_dir}/no_id.json",
        json.dumps(no_id_event).encode("utf-8"),
    )

    synced = orchestrator.sync_status(submitted_a.operation_id)
    assert synced.state == JobState.COMPLETED
    # Sync a second time to verify idempotent ingestion (no duplicate UUIDs minted)
    orchestrator.sync_status(submitted_a.operation_id)

    events_a = repo.list_events(source="spool", operation_id=submitted_a.operation_id)
    assert len(events_a) == 1
    assert events_a[0].event_id == f"spool-{submitted_a.facility_job_id}"
    assert repo.list_events(source="spool", operation_id=plan_b.operation_id) == []


def test_project_root_working_dir_stages_to_project_and_rejects_outside_roots() -> None:
    repo = FakeCatalogRepository()
    registry = SiteRegistry.offline_mock()
    staging = StorageStagingService()
    orchestrator = JobOrchestrator(repo, registry, staging, [USQCDBenchmarkPack()])

    project_params = {**_GRID_PARAMS, "working_dir": "/global/cfs/cdirs/m2986/bench_project"}
    plan = orchestrator.plan("usqcd-benchmark", "nersc-perlmutter", project_params)
    assert plan.staging_plan.target_location.tier == StorageTier.PROJECT
    site = registry.get_profile("nersc-perlmutter")
    staged_script = staging.resolve_remote_path(site, plan.staging_plan.target_location, "run_benchmark.sh")
    assert staged_script == plan.spec.arguments[0]
    assert staged_script.startswith("/global/cfs/cdirs/m2986/bench_project/")

    outside_params = {**_GRID_PARAMS, "working_dir": "/etc/outside_configured_roots"}
    with pytest.raises(PathTraversalError):
        orchestrator.plan("usqcd-benchmark", "nersc-perlmutter", outside_params)
