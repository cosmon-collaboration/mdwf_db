"""Single seeded 4-act Cross-Facility Orchestrator (CFO) Workbench demo entrypoint."""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import secrets
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any, Optional

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from fastapi import FastAPI  # noqa: E402
from fastapi.testclient import TestClient  # noqa: E402

from MDWFutils.cfo.catalog import (  # noqa: E402
    BuildRecord,
    CatalogRepository,
    DatasetRecord,
    EventRecord,
    InMemoryCatalogRepository,
)
from MDWFutils.cfo.cli import _default_static_dir  # noqa: E402
from MDWFutils.cfo.jobs import JobState  # noqa: E402
from MDWFutils.cfo.mcp_server import create_mcp_server  # noqa: E402
from MDWFutils.cfo.optimizer import OptimizationEngine, canonical_scope_key  # noqa: E402
from MDWFutils.cfo.orchestrator import JobOrchestrator  # noqa: E402
from MDWFutils.cfo.outpost_api import create_workbench_app  # noqa: E402
from MDWFutils.cfo.outpost_ingest import OutpostIngestClient  # noqa: E402
from MDWFutils.cfo.packs import USQCDBenchmarkPack  # noqa: E402
from MDWFutils.cfo.site import IRISiteClient, SiteProfile, SiteRegistry  # noqa: E402
from MDWFutils.cfo.storage import (  # noqa: E402
    StorageLocation,
    StorageStagingService,
    StorageTier,
    collect_registry_storage_roots,
)

DEMO_DATASET_ID = "ds-cosmon-d200"
DEMO_FINGERPRINT = "dwf-24x64-Ls16-d200v1"
DEMO_SCOPE_KEY = canonical_scope_key("usqcd-benchmark", "nersc-perlmutter", "grid")
DEMO_BUILD_IDS = ("bld-perlmutter-grid-d200", "bld-frontier-grid-d200")


class _DemoCoSMoNBridge:
    """Read-only CoSMoN v1 ensemble projection fixture for Act 1 visibility."""

    def list_ensembles(self, detailed: bool = False) -> list[dict[str, Any]]:
        return [
            {
                "ensemble_id": 101,
                "nickname": "cosmon-f48-legacy",
                "directory": "/global/cfs/cdirs/m2986/cosmon/f48_legacy",
                "status": "active",
                "physics": {"L": 48, "T": 96, "Ls": 24, "beta": 6.1},
                "configurations": {"generated": 420, "measured": 380},
                "tags": ["mobius-dwf", "cosmon-v1"],
                "description": "Legacy CoSMoN v1 ensemble projected read-only into CFO.",
            }
        ]


def _run_coro(coro: Any) -> Any:
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        return asyncio.run(coro)
    with ThreadPoolExecutor(max_workers=1) as pool:
        return pool.submit(asyncio.run, coro).result()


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
    raise RuntimeError(f"Unable to decode MCP tool response: {result!r}")


def _call_mcp_tool(mcp_server: Any, name: str, arguments: dict[str, Any]) -> dict[str, Any]:
    raw = _run_coro(mcp_server.call_tool(name, arguments))
    return _extract_mcp_json(raw)


def _push_spool_event_via_ingest(
    repo: CatalogRepository,
    registry: SiteRegistry,
    orchestrator: JobOrchestrator,
    event: EventRecord,
    *,
    ingest_client: Optional[OutpostIngestClient] = None,
) -> dict[str, int]:
    if ingest_client is not None:
        return ingest_client.push_events([event])

    token_env = "CFO_INGEST_TOKEN"
    previous_token = os.environ.get(token_env)
    active_token = (previous_token or "").strip() or secrets.token_urlsafe(24)
    os.environ[token_env] = active_token
    try:
        temp_app = create_workbench_app(
            repo,
            registry,
            orchestrator=orchestrator,
            ingest_token_env=token_env,
        )
        with TestClient(temp_app) as test_client:
            client = OutpostIngestClient(
                "http://testserver",
                token_env=token_env,
                client=test_client,
                retry_backoff_seconds=0.0,
            )
            return client.push_events([event])
    finally:
        if previous_token is None:
            os.environ.pop(token_env, None)
        else:
            os.environ[token_env] = previous_token


def seed_demo_state(
    repo: CatalogRepository,
    registry: SiteRegistry,
    orchestrator: JobOrchestrator,
    optimizer: OptimizationEngine,
    mcp_server: Any,
    *,
    ingest_client: Optional[OutpostIngestClient] = None,
) -> dict[str, Any]:
    """Idempotently seed Acts 1-4 into the provided CFO catalog, orchestrator, and MCP server."""
    del optimizer  # Validated via mcp_server tools (cfo_diagnose_and_propose / cfo_promote_defaults)

    existing_ds = repo.get_dataset(DEMO_DATASET_ID)
    existing_defaults = repo.get_active_defaults(DEMO_SCOPE_KEY)
    if existing_ds is not None and existing_defaults is not None:
        ops = repo.list_operations(dataset_id=DEMO_DATASET_ID, limit=100)
        op_ids = {op.operation_id for op in ops}
        benchmarks = [bm for bm in repo.list_benchmarks(limit=100) if bm.operation_id in op_ids]
        builds = [
            b
            for b in (repo.get_build(bid) for bid in DEMO_BUILD_IDS)
            if b is not None
        ]
        preview = StorageStagingService().build_amsc_publish_preview(
            existing_ds,
            ops,
            benchmarks,
            builds=builds,
            storage_roots=collect_registry_storage_roots(registry),
        )
        return {
            "already_seeded": True,
            "dataset_id": existing_ds.dataset_id,
            "build_ids": [b.build_id for b in builds],
            "operation_ids": [op.operation_id for op in ops],
            "promoted_defaults": existing_defaults.model_dump(mode="json"),
            "publish_preview": preview,
        }

    # Act 1: Seed private collaboration dataset + compatible Grid builds on Perlmutter & Frontier.
    dataset = repo.upsert_dataset(
        DatasetRecord(
            dataset_id=DEMO_DATASET_ID,
            name="CoSMoN D200 Mobius DWF Ensemble",
            workspace="cosmon",
            visibility="collaboration",
            domain_scheme="lattice.qcd",
            pack_schema="usqcd-benchmark",
            compatibility_fingerprint=DEMO_FINGERPRINT,
            domain_metadata={
                "beta": 6.0,
                "lattice": [24, 24, 24, 64],
                "Ls": 16,
                "fermion_action": "mobius_dwf",
                "account": "m2986",
                "owner": "cosmon_ops",
                "cfs_path": "/global/cfs/cdirs/m2986/cosmon/d200_ens",
                "scratch_dir": "/pscratch/sd/cosmon/d200",
                "hpss_archive": "hpss:///home/c/cosmon/d200.tar",
                "private_notes": "Internal CoSMoN D200 collaboration notes for account m2986.",
            },
            locations=[
                StorageLocation(
                    site_id="nersc-perlmutter",
                    tier=StorageTier.PROJECT,
                    uri="/global/cfs/cdirs/m2986/cosmon/d200_ens",
                    root_relative_path="cosmon/d200_ens",
                    access_mode="ro",
                    is_primary=True,
                ),
                StorageLocation(
                    site_id="nersc-perlmutter",
                    tier=StorageTier.SCRATCH,
                    uri="/pscratch/sd/cosmon/d200",
                    root_relative_path="d200",
                    access_mode="rw",
                    is_primary=False,
                ),
                StorageLocation(
                    site_id="nersc-perlmutter",
                    tier=StorageTier.ARCHIVE,
                    uri="hpss:///home/c/cosmon/d200.tar",
                    root_relative_path="d200.tar",
                    access_mode="ro",
                    is_primary=False,
                ),
                StorageLocation(
                    site_id="amsc-public",
                    tier=StorageTier.AMSC_PUBLIC,
                    uri="https://amsc.lbl.gov/ildg/v2/cosmon/d200",
                    root_relative_path="cosmon/d200",
                    access_mode="ro",
                    is_primary=False,
                ),
            ],
        )
    )

    pm_build = repo.upsert_build(
        BuildRecord(
            build_id="bld-perlmutter-grid-d200",
            site_id="nersc-perlmutter",
            software_name="grid",
            compatibility_fingerprint=DEMO_FINGERPRINT,
            git_commit="8f3a1c2d",
            compiler_flags=["-O3", "-march=znver3", "--gpu-arch=sm_80"],
            gpu_arch="sm_80",
            binary_path="/global/cfs/cdirs/m2986/opt/grid/sm_80/bin/grid_benchmark",
            status="ready",
        )
    )
    fr_build = repo.upsert_build(
        BuildRecord(
            build_id="bld-frontier-grid-d200",
            site_id="olcf-frontier-sim",
            software_name="grid",
            compatibility_fingerprint=DEMO_FINGERPRINT,
            git_commit="8f3a1c2d",
            compiler_flags=["-O3", "--offload-arch=gfx90a"],
            gpu_arch="gfx90a",
            binary_path="/lustre/orion/lgt104/proj-shared/opt/grid/gfx90a/bin/grid_benchmark",
            status="ready",
        )
    )

    # Act 2: Plan, submit, demonstrate Idempotency-Key replay, and sync dual-site benchmarks.
    pm_baseline_params = {
        "code_name": "grid",
        "lattice_volume": "24.24.24.64",
        "ogeom": "1.2.2.4",
        "nodes": 2,
        "gpus_per_node": 4,
        "walltime_minutes": 30,
        "queue_or_qos": "regular",
        "account": "m2986",
        "precision": "mixed",
        "rhs_batch": 12,
    }
    pm_plan = orchestrator.plan(
        "usqcd-benchmark",
        "nersc-perlmutter",
        pm_baseline_params,
        dataset_id=dataset.dataset_id,
        build_id=pm_build.build_id,
    )
    pm_submitted = orchestrator.submit(pm_plan.plan_id, allow_submit=True)
    pm_client = registry.get_client("nersc-perlmutter")
    pm_replay = pm_client.submit_job(
        pm_plan.spec,
        pm_plan.idempotency_key,
        operation_id=pm_plan.operation_id,
    )
    if pm_replay.facility_job_id != pm_submitted.facility_job_id:
        raise RuntimeError("Idempotency-Key replay created a duplicate facility job.")
    pm_done = orchestrator.sync_status(pm_submitted.operation_id)
    if pm_done.state != JobState.COMPLETED:
        raise RuntimeError(f"Expected Perlmutter baseline COMPLETED, got {pm_done.state}")

    fr_params = {
        "code_name": "grid",
        "lattice_volume": "24.24.24.64",
        "ogeom": "1.2.2.4",
        "nodes": 2,
        "gpus_per_node": 8,
        "walltime_minutes": 30,
        "queue_or_qos": "batch",
        "account": "lgt104",
        "precision": "mixed",
        "rhs_batch": 8,
    }
    fr_plan = orchestrator.plan(
        "usqcd-benchmark",
        "olcf-frontier-sim",
        fr_params,
        dataset_id=dataset.dataset_id,
        build_id=fr_build.build_id,
    )
    fr_submitted = orchestrator.submit(fr_plan.plan_id, allow_submit=True)
    fr_done = orchestrator.sync_status(fr_submitted.operation_id)
    if fr_done.state != JobState.COMPLETED:
        raise RuntimeError(f"Expected Frontier benchmark COMPLETED, got {fr_done.state}")

    outpost_event = EventRecord(
        event_id=f"spool-outpost-{pm_done.operation_id}",
        source="spool",
        event_type="outpost_spool_push",
        site_id="nersc-perlmutter",
        operation_id=pm_done.operation_id,
        payload={
            "facility_job_id": pm_done.facility_job_id,
            "idempotency_replay_verified": True,
            "transport": "outpost_https",
        },
    )
    _push_spool_event_via_ingest(
        repo,
        registry,
        orchestrator,
        outpost_event,
        ingest_client=ingest_client,
    )

    # Act 3: Failing GPU_OOM run -> MCP diagnose & propose -> retry -> validate -> promote defaults.
    fail_params = {**pm_baseline_params, "rhs_batch": 16, "inject_failure": "GPU_OOM"}
    fail_plan = orchestrator.plan(
        "usqcd-benchmark",
        "nersc-perlmutter",
        fail_params,
        dataset_id=dataset.dataset_id,
        build_id=pm_build.build_id,
    )
    fail_submitted = orchestrator.submit(fail_plan.plan_id, allow_submit=True)
    fail_done = orchestrator.sync_status(fail_submitted.operation_id)
    if fail_done.state != JobState.FAILED:
        raise RuntimeError(f"Expected GPU_OOM run FAILED, got {fail_done.state}")

    diag_res = _call_mcp_tool(
        mcp_server,
        "cfo_diagnose_and_propose",
        {
            "operation_id": fail_done.operation_id,
            "rationale": "Halve rhs_batch from 16 to 8 to recover from GPU_OOM on Perlmutter.",
        },
    )
    retry_plan_id = diag_res["plan"]["plan_id"]
    retry_op_id = diag_res["operation"]["operation_id"]
    orchestrator.submit(retry_plan_id, allow_submit=True)
    retry_done = orchestrator.sync_status(retry_op_id)
    if retry_done.state != JobState.COMPLETED:
        raise RuntimeError(f"Expected patched retry COMPLETED, got {retry_done.state}")
    if retry_done.validation is None or retry_done.validation.passed is not True:
        raise RuntimeError("Expected patched retry to pass ValidationEngine.")

    retry_bm_id = f"bm-{retry_done.operation_id}"
    promoted_res = _call_mcp_tool(
        mcp_server,
        "cfo_promote_defaults",
        {
            "scope_key": DEMO_SCOPE_KEY,
            "operation_id": retry_done.operation_id,
            "benchmark_id": retry_bm_id,
            "rationale": "Validated GPU_OOM recovery (rhs_batch=8) improves Perlmutter Grid throughput.",
        },
    )

    # Act 4: Redacted Private-to-AmSC / ILDG 2.0 publish preview via MCP.
    publish_preview = _call_mcp_tool(
        mcp_server,
        "cfo_preview_amsc_publish",
        {"dataset_id": dataset.dataset_id},
    )
    if not publish_preview.get("ready_to_publish"):
        raise RuntimeError("Expected seeded ds-cosmon-d200 publish preview to pass all pre-flight checks.")

    return {
        "already_seeded": False,
        "dataset_id": dataset.dataset_id,
        "build_ids": [pm_build.build_id, fr_build.build_id],
        "operation_ids": [
            pm_done.operation_id,
            fr_done.operation_id,
            fail_done.operation_id,
            retry_done.operation_id,
        ],
        "idempotency_replay_job_id": pm_replay.facility_job_id,
        "promoted_defaults": promoted_res["defaults"],
        "publish_preview": publish_preview,
    }


def _build_seed_registry(*, frontier_iri_url: Optional[str] = None) -> SiteRegistry:
    """Build the mock-backed registry used for safe automated demo seeding."""
    offline_registry = SiteRegistry.offline_mock()
    if not frontier_iri_url:
        return offline_registry
    pm_profile = offline_registry.get_profile("nersc-perlmutter")
    pm_client = offline_registry.get_client("nersc-perlmutter")
    fr_base = offline_registry.get_profile("olcf-frontier-sim")
    fr_http_profile = fr_base.model_copy(
        update={
            "iri_base_url": frontier_iri_url.rstrip("/"),
            "auth_provider": "none",
            "auth_token_env": None,
        }
    )
    fr_http_client = IRISiteClient(fr_http_profile)
    return SiteRegistry(
        [pm_profile, fr_http_profile],
        clients={
            "nersc-perlmutter": pm_client,
            "olcf-frontier-sim": fr_http_client,
        },
    )


def _build_hybrid_live_nersc_registry(seed_registry: SiteRegistry) -> SiteRegistry:
    live_nersc_profile = SiteProfile(
        site_id="nersc-perlmutter",
        facility_name="NERSC Perlmutter (Live IRI v2 Read-Only)",
        iri_base_url="https://api.iri.nersc.gov",
        default_resource_id="perlmutter",
        auth_provider="globus_env",
        auth_token_env="CFO_GLOBUS_TOKEN_NERSC",
        globus_scope="https://auth.globus.org/scopes/ed3e577d-f7f3-4639-b96e-ff5a8445d699/iri_api",
        storage_roots={
            "project": "/global/cfs/cdirs/m2986",
            "scratch": "/pscratch/sd/cosmon",
        },
        toolchain_defaults={
            "gpu_arch": "sm_80",
            "compiler_wrapper": "CC",
            "mpi_launcher": "srun",
        },
        capabilities=frozenset({"status", "account"}),
    )
    frontier_profile = seed_registry.get_profile("olcf-frontier-sim")
    frontier_client = seed_registry.get_client("olcf-frontier-sim")
    return SiteRegistry(
        [live_nersc_profile, frontier_profile],
        clients={"olcf-frontier-sim": frontier_client},
    )


def _resolve_repo(mongo_url: Optional[str]) -> CatalogRepository:
    if mongo_url:
        from MDWFutils.backends.mongo_catalog import MongoCatalogRepository

        return MongoCatalogRepository(mongo_url)
    return InMemoryCatalogRepository()


def build_seeded_demo_app(
    *,
    mongo_url: Optional[str] = None,
    live_nersc_readonly: bool = False,
    static_dir: Optional[Path] = None,
    site_config: Optional[Path] = None,
    frontier_iri_url: Optional[str] = None,
) -> FastAPI:
    """Create ONE seeded FastAPI Workbench app + optional built SPA static mount.

    Automated seeding always runs strictly against mock IRI clients (in-process or
    `frontier_iri_url`) and never stages or submits against live facility configs.
    """
    if site_config is not None and live_nersc_readonly:
        raise ValueError("--site-config cannot be combined with --live-nersc-readonly.")
    if site_config is not None and frontier_iri_url:
        raise ValueError("--site-config cannot be combined with --frontier-iri-url.")

    repo = _resolve_repo(mongo_url)
    seed_registry = _build_seed_registry(frontier_iri_url=frontier_iri_url)
    if live_nersc_readonly:
        app_registry = _build_hybrid_live_nersc_registry(seed_registry)
    elif site_config is not None:
        app_registry = SiteRegistry.from_yaml(Path(site_config))
    else:
        app_registry = seed_registry

    cosmon_backend = _DemoCoSMoNBridge()
    # Keep demo seeding & mock-backed orchestrator isolated from live read-only Site A credentials.
    seed_orchestrator = JobOrchestrator(
        repo,
        seed_registry,
        StorageStagingService(),
        [USQCDBenchmarkPack()],
    )
    optimizer = OptimizationEngine(repo, seed_orchestrator, seed_orchestrator.log_diagnosis)
    mcp_server = create_mcp_server(
        repo,
        seed_registry,
        orchestrator=seed_orchestrator,
        cosmon_backend=cosmon_backend,  # type: ignore[arg-type]
    )

    resolved_static = static_dir if static_dir is not None else _default_static_dir()
    app = create_workbench_app(
        repo,
        app_registry,
        static_dir=resolved_static,
        orchestrator=seed_orchestrator,
        cosmon_backend=cosmon_backend,  # type: ignore[arg-type]
    )

    token_env = "CFO_INGEST_TOKEN"
    previous_token = os.environ.get(token_env)
    ephemeral_token = (previous_token or "").strip() or secrets.token_urlsafe(24)
    os.environ[token_env] = ephemeral_token
    try:
        with TestClient(app) as test_client:
            ingest_client = OutpostIngestClient(
                "http://testserver",
                token_env=token_env,
                client=test_client,
                retry_backoff_seconds=0.0,
            )
            seed_demo_state(
                repo,
                seed_registry,
                seed_orchestrator,
                optimizer,
                mcp_server,
                ingest_client=ingest_client,
            )
    finally:
        if previous_token is None:
            os.environ.pop(token_env, None)
        else:
            os.environ[token_env] = previous_token

    return app


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Seed and/or serve the single 4-act CFO cross-facility Workbench demo.",
    )
    parser.add_argument("--offline", action="store_true", help="Use in-memory catalog and mock IRI sites")
    parser.add_argument("--mongo-url", default=None, help="MongoDB connection URL (overrides CFO_MONGO_URL)")
    parser.add_argument("--seed-only", action="store_true", help="Idempotently seed all 4 acts and exit")
    parser.add_argument("--serve", action="store_true", help="Serve the single seeded Workbench FastAPI app")
    parser.add_argument(
        "--live-nersc-readonly",
        action="store_true",
        help="Use live api.iri.nersc.gov read-only status/allocations for Site A (requires CFO_GLOBUS_TOKEN_NERSC)",
    )
    parser.add_argument(
        "--frontier-iri-url",
        default=None,
        help="Optional HTTP URL for the Compose frontier-mock-iri service (e.g. http://frontier-mock-iri:8101)",
    )
    parser.add_argument(
        "--site-config",
        default=None,
        help="Optional YAML site configuration path for read-only display (never used for seeding)",
    )
    parser.add_argument("--static-dir", default=None, help="Optional path to built web/dist directory")
    parser.add_argument("--host", default="127.0.0.1", help="Bind host for --serve")
    parser.add_argument("--port", type=int, default=8000, help="Bind port for --serve")
    return parser


def main(argv: Optional[list[str]] = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)
    if not args.seed_only and not args.serve:
        parser.error("Specify --seed-only or --serve.")
    if args.offline and args.live_nersc_readonly:
        parser.error("--offline cannot be combined with --live-nersc-readonly.")
    if args.offline and args.site_config:
        parser.error("--offline cannot be combined with --site-config.")
    if args.offline and args.mongo_url:
        parser.error("--offline cannot be combined with --mongo-url.")
    if args.offline and args.frontier_iri_url:
        parser.error("--offline cannot be combined with --frontier-iri-url.")
    if args.live_nersc_readonly and args.site_config:
        parser.error("--live-nersc-readonly cannot be combined with --site-config.")
    if args.seed_only and args.site_config:
        parser.error("--seed-only always uses mock IRI sites and cannot be combined with --site-config.")

    mongo_url = None if args.offline else (args.mongo_url or os.getenv("CFO_MONGO_URL", "").strip() or None)
    frontier_iri_url = (
        None
        if args.offline
        else (args.frontier_iri_url or os.getenv("CFO_DEMO_FRONTIER_IRI_URL", "").strip() or None)
    )
    site_cfg = Path(args.site_config) if args.site_config else None
    static_dir = Path(args.static_dir) if args.static_dir else None

    if args.seed_only:
        repo = _resolve_repo(mongo_url)
        registry = _build_seed_registry(frontier_iri_url=frontier_iri_url)
        orchestrator = JobOrchestrator(
            repo,
            registry,
            StorageStagingService(),
            [USQCDBenchmarkPack()],
        )
        optimizer = OptimizationEngine(repo, orchestrator, orchestrator.log_diagnosis)
        mcp_server = create_mcp_server(
            repo,
            registry,
            orchestrator=orchestrator,
            cosmon_backend=_DemoCoSMoNBridge(),  # type: ignore[arg-type]
        )
        summary = seed_demo_state(repo, registry, orchestrator, optimizer, mcp_server)
        print(
            json.dumps(
                {
                    "already_seeded": summary["already_seeded"],
                    "dataset_id": summary["dataset_id"],
                    "build_ids": summary["build_ids"],
                    "operation_ids": summary["operation_ids"],
                    "defaults_version": summary["promoted_defaults"]["version"],
                    "ready_to_publish": summary["publish_preview"]["ready_to_publish"],
                },
                indent=2,
            )
        )
        return 0

    import uvicorn

    app = build_seeded_demo_app(
        mongo_url=mongo_url,
        live_nersc_readonly=args.live_nersc_readonly,
        static_dir=static_dir,
        site_config=site_cfg,
        frontier_iri_url=frontier_iri_url,
    )
    uvicorn.run(app, host=args.host, port=args.port)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
