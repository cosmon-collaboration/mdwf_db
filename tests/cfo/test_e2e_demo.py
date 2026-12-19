"""End-to-end offline verification of the single seeded 4-act CFO Workbench demo app."""

from __future__ import annotations

import json
import re
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from MDWFutils.cfo.catalog import InMemoryCatalogRepository
from MDWFutils.cfo.mcp_server import create_mcp_server
from MDWFutils.cfo.optimizer import OptimizationEngine
from MDWFutils.cfo.orchestrator import JobOrchestrator
from MDWFutils.cfo.packs import USQCDBenchmarkPack
from MDWFutils.cfo.site import SiteRegistry
from MDWFutils.cfo.storage import StorageStagingService
from scripts.demo_cfo_cross_facility import (
    DEMO_DATASET_ID,
    DEMO_SCOPE_KEY,
    build_seeded_demo_app,
    main as demo_cli_main,
    seed_demo_state,
)

REPO_ROOT = Path(__file__).resolve().parents[2]
_ASSET_ATTR_RE = re.compile(r"""(?:src|href)=["'](/assets/[^"']+)["']""")


def _assert_spa_and_assets_served(client: TestClient) -> None:
    root_resp = client.get("/")
    assert root_resp.status_code == 200
    assert "text/html" in root_resp.headers.get("content-type", "")
    html = root_resp.text
    assert '<div id="root">' in html

    assets = sorted(set(_ASSET_ATTR_RE.findall(html)))
    assert assets, "Expected at least one /assets/* asset reference in index.html"
    for asset_path in assets:
        resp = client.get(asset_path)
        assert resp.status_code == 200, f"Asset {asset_path} returned {resp.status_code}"
        assert len(resp.content) > 0


def test_seed_demo_state_is_idempotent() -> None:
    repo = InMemoryCatalogRepository()
    registry = SiteRegistry.offline_mock()
    orchestrator = JobOrchestrator(
        repo,
        registry,
        StorageStagingService(),
        [USQCDBenchmarkPack()],
    )
    optimizer = OptimizationEngine(repo, orchestrator, orchestrator.log_diagnosis)
    mcp_server = create_mcp_server(repo, registry, orchestrator=orchestrator)

    first = seed_demo_state(repo, registry, orchestrator, optimizer, mcp_server)
    assert first["already_seeded"] is False

    counts_after_first = (
        len(repo.list_datasets()),
        len(repo.list_operations(limit=100)),
        len(repo.list_benchmarks(limit=100)),
        len(repo.list_defaults()),
        len(repo.list_events(limit=200)),
    )

    second = seed_demo_state(repo, registry, orchestrator, optimizer, mcp_server)
    assert second["already_seeded"] is True
    assert second["dataset_id"] == first["dataset_id"]

    counts_after_second = (
        len(repo.list_datasets()),
        len(repo.list_operations(limit=100)),
        len(repo.list_benchmarks(limit=100)),
        len(repo.list_defaults()),
        len(repo.list_events(limit=200)),
    )
    assert counts_after_second == counts_after_first


def test_e2e_single_seeded_demo_app_serves_four_acts_and_built_spa() -> None:
    real_web_dist = REPO_ROOT / "web" / "dist"
    assert (real_web_dist / "index.html").is_file(), (
        "Built web workbench missing at web/dist/index.html; run 'npm --prefix web run build' first."
    )

    app = build_seeded_demo_app(static_dir=real_web_dist)
    with TestClient(app) as client:
        _assert_spa_and_assets_served(client)

        health = client.get("/api/v1/health")
        assert health.status_code == 200
        assert health.json()["status"] == "ok"
        assert health.json()["site_count"] == 2

        sites_resp = client.get("/api/v1/sites")
        assert sites_resp.status_code == 200
        sites_by_id = {s["profile"]["site_id"]: s for s in sites_resp.json()["sites"]}
        assert set(sites_by_id.keys()) == {"nersc-perlmutter", "olcf-frontier-sim"}
        assert sites_by_id["nersc-perlmutter"]["status"]["state"] == "up"
        assert sites_by_id["olcf-frontier-sim"]["status"]["state"] == "up"
        assert sites_by_id["nersc-perlmutter"]["allocations"][0]["project_id"] == "m2986"
        assert sites_by_id["olcf-frontier-sim"]["allocations"][0]["project_id"] == "lgt104"

        ds_resp = client.get("/api/v1/datasets")
        assert ds_resp.status_code == 200
        ds_ids = {ds["dataset_id"] for ds in ds_resp.json()["datasets"]}
        assert DEMO_DATASET_ID in ds_ids
        assert "cosmon-ens-101" in ds_ids

        ops_resp = client.get("/api/v1/operations")
        assert ops_resp.status_code == 200
        ops = ops_resp.json()["operations"]
        assert len(ops) == 4
        states = [op["state"] for op in ops]
        assert states.count("COMPLETED") == 3
        assert states.count("FAILED") == 1
        failed_ops = [op for op in ops if op["state"] == "FAILED"]
        assert failed_ops[0]["diagnosis_id"] == f"log-{failed_ops[0]['operation_id']}"

        bm_resp = client.get("/api/v1/benchmarks", params={"code_name": "grid"})
        assert bm_resp.status_code == 200
        bms = bm_resp.json()["benchmarks"]
        assert len(bms) == 3
        pm_retry_bms = [
            bm for bm in bms if bm["site_id"] == "nersc-perlmutter" and bm["params_used"].get("rhs_batch") == 8
        ]
        assert len(pm_retry_bms) == 1
        assert pm_retry_bms[0]["validation_passed"] is True
        assert pm_retry_bms[0]["speedup_vs_baseline"] > 1.0

        # Verify promoted v1 defaults are bound to the validated Perlmutter retry run.
        opt_resp = client.post(
            "/api/v1/optimize/propose",
            json={
                "scope_key": DEMO_SCOPE_KEY,
                "site_id": "nersc-perlmutter",
                "pack_name": "usqcd-benchmark",
                "candidate_params": {**pm_retry_bms[0]["params_used"], "rhs_batch": 4},
                "rationale": "Verify v1 promoted defaults baseline",
            },
        )
        assert opt_resp.status_code == 200
        assert opt_resp.json()["rollback_version"] == 1
        assert opt_resp.json()["diff"] == {"rhs_batch": {"before": 8, "after": 4}}

        events_resp = client.get("/api/v1/events", params={"limit": 50})
        assert events_resp.status_code == 200
        events = events_resp.json()["events"]
        mcp_tools = {ev["payload"].get("tool") for ev in events if ev["source"] == "mcp"}
        assert {
            "cfo_diagnose_and_propose",
            "cfo_promote_defaults",
            "cfo_preview_amsc_publish",
        } <= mcp_tools
        spool_types = {ev["event_type"] for ev in events if ev["source"] == "spool"}
        assert {"benchmark_metrics", "outpost_spool_push"} <= spool_types

        preview_resp = client.get(f"/api/v1/datasets/{DEMO_DATASET_ID}/publish-preview")
        assert preview_resp.status_code == 200
        preview = preview_resp.json()
        assert preview["ready_to_publish"] is True
        serialized_bundle = json.dumps(preview["public_bundle"], sort_keys=True)
        for forbidden in (
            "/global/cfs",
            "/pscratch",
            "/lustre",
            "hpss://",
            "iri://",
            "m2986",
            "lgt104",
            "cosmon_ops",
            "Internal CoSMoN D200 collaboration notes",
        ):
            assert forbidden not in serialized_bundle
        assert "private_notes" not in preview["public_bundle"]["domain_metadata"]
        assert "domain_metadata.private_notes" in preview["redacted_fields"]


@pytest.mark.parametrize(
    "bad_argv",
    [
        ["--offline", "--live-nersc-readonly", "--serve"],
        ["--offline", "--site-config", "config/cfo-sites.example.yaml", "--serve"],
        ["--live-nersc-readonly", "--site-config", "config/cfo-sites.example.yaml", "--serve"],
        ["--seed-only", "--site-config", "config/cfo-sites.example.yaml"],
    ],
)
def test_demo_cli_rejects_conflicting_offline_or_readonly_flags(bad_argv: list[str]) -> None:
    with pytest.raises(SystemExit) as exc_info:
        demo_cli_main(bad_argv)
    assert exc_info.value.code == 2
