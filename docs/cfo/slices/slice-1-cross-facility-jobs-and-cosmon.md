# Slice 1: Cross-Facility Job Lifecycle, Outpost Ingest, and CoSMoN Bridge

Status: implemented, Codex-audited, and offline-verified in open stacked PR #32 (not yet merged to `main`).

## Objective and Reviewer Outcome

Extend the Slice 0 Walking Skeleton with the complete **cross-facility job lifecycle**: IRI v2 `compute`, `filesystem`, and `task` support, dry-run planning (persisted cross-process in `cfo_operations`), human-in-the-loop approval from either the Spin Web Workbench or guarded MCP, small-file staging via IRI v2 `filesystem`, job submission via IRI v2 `compute` with `Idempotency-Key`, vendor-neutral HTTPS ingestion of `.cfo_spool/` events, and read-only visibility into active CoSMoN Perlmutter ensembles.

When Slice 1 passes its gate:
- An AI agent calls MCP `cfo_plan_job` -> a `PLANNED` USQCD Grid/QUDA benchmark job appears immediately in View 2 (`Jobs.tsx`) under **Pending Approval** -> a reviewer inspects the rendered `CanonicalJobSpec` and `StagingPlan` and clicks **Approve & Submit** (or calls guarded `cfo_submit_job`).
- Jobs execute across two distinct sites (`nersc-perlmutter` and `olcf-frontier-sim`) via exact IRI v2 routes with zero `sbatch` or `mdwf_db update` calls.
- Multiple `PLANNED` operations on the same site coexist cleanly under a MongoDB **partial unique index** covering only operations with an assigned string `facility_job_id`.
- Remote Outposts push `.cfo_spool/` JSON batches to `POST /api/v1/ingest/events` via authenticated HTTPS (`OutpostIngestClient`).
- Existing CoSMoN Perlmutter ensembles from `MDWFutils` appear read-only in the Workbench without modifying any v1 MongoDB collection.

## Prerequisites and Read-First Files

- **Prerequisites:** [Slice 0](slice-0-walking-skeleton.md) complete and verified.
- **Read first:**
  - [Agent Playbook](../agent-playbook.md)
  - [Architecture Spec](../architecture-spec.md)
  - [DOE IRI Facility API Dossier](../iri-api-dossier.md)

## File Ownership

| Action | Exact Paths |
| :--- | :--- |
| **Create (Python)** | `MDWFutils/cfo/jobs.py`, `MDWFutils/cfo/storage.py`, `MDWFutils/cfo/orchestrator.py`, `MDWFutils/cfo/outpost_ingest.py`, `MDWFutils/cfo/cosmon_bridge.py`, `MDWFutils/cfo/packs/__init__.py`, `MDWFutils/cfo/packs/usqcd_benchmark.py` |
| **Create (Frontend)** | `web/src/views/Jobs.tsx`, `web/src/views/Jobs.test.tsx` |
| **Create (Tests)** | `tests/cfo/test_iri_compute_and_fs.py`, `tests/cfo/test_storage_staging.py`, `tests/cfo/test_catalog_contract.py`, `tests/cfo/test_orchestrator.py`, `tests/cfo/test_outpost_ingest.py`, `tests/cfo/test_usqcd_packs.py`, `tests/cfo/test_cosmon_bridge.py` |
| **Modify** | `MDWFutils/cfo/site.py`, `MDWFutils/cfo/iri_mapping.py`, `MDWFutils/cfo/mock_iri.py`, `MDWFutils/cfo/catalog.py`, `MDWFutils/backends/mongo_catalog.py`, `tests/cfo/fakes.py`, `MDWFutils/cfo/outpost_api.py`, `MDWFutils/cfo/mcp_server.py`, `MDWFutils/cfo/cli.py`, `web/src/api/types.ts`, `web/src/api/client.ts`, `web/src/plugins/index.ts` |
| **Forbidden (Do Not Touch)** | `MDWFutils/backends/mongodb.py`, `MDWFutils/templates/`, `MDWFutils/jobs/`, `MDWFutils/cli/` |

---

## Tasks and Atomic Subtasks

### S1.T1 Job, Storage/Staging, IRI v2 Compute/Filesystem, and Catalog Expansion

- **S1.T1.1 (`MDWFutils/cfo/jobs.py`):**
  - Implement `JobState` enum (`PLANNED`, `PENDING`, `QUEUED`, `RUNNING`, `COMPLETING`, `COMPLETED`, `FAILED`, `CANCELLED`, `TIMEOUT`, `UNKNOWN`), `ResourceRequest`, `CanonicalJobSpec`, `JobHandle`, `JobStatusSnapshot`, `JobPlan`, and `WorkflowPack(Protocol)`.
  - Implement pure `compute_idempotency_key(spec: CanonicalJobSpec, logical_nonce: str) -> str` using canonical JSON SHA-256 so retries of the identical spec yield the identical key while parameter changes yield a fresh key.
- **S1.T1.2 (`MDWFutils/cfo/storage.py`):**
  - Implement `StorageTier`, `StorageLocation`, `StageItem` (with `from_bytes(relative_path, data, mode, kind)`), `StagingPlan`, and `StorageStagingService`.
  - Enforce `MAX_IRI_STAGE_BYTES = 4 * 1024 * 1024` (`StagingLimitError` when exceeded).
  - Enforce `resolve_remote_path(site, location, relative_path)` rejecting absolute paths, `..` components, or normalized escape outside the storage root (`PathTraversalError`).
- **S1.T1.3 (`MDWFutils/cfo/catalog.py`, `MDWFutils/backends/mongo_catalog.py`, `tests/cfo/fakes.py`):**
  - Add `DatasetRecord`, `BuildRecord`, `OperationRecord` (with `plan: Optional[JobPlan] = None` and `validation: Optional[dict[str, Any]] = None` typed fully in Slice 2).
  - Extend `CatalogRepository`, `MongoCatalogRepository`, and `FakeCatalogRepository` with:
    - `cfo_datasets`: unique `dataset_id`, index `(workspace, visibility)`.
    - `cfo_builds`: unique `build_id`, index `(site_id, software_name, compatibility_fingerprint)`.
    - `cfo_operations`: unique `operation_id`, unique `idempotency_key`, and a **partial unique index** on `[("site_id", ASCENDING), ("facility_job_id", ASCENDING)]` with `partialFilterExpression={"facility_job_id": {"$type": "string"}}` so ONLY operations with an assigned non-null string `facility_job_id` are indexed (allowing multiple `PLANNED` operations with `facility_job_id=None` on the same site without `DuplicateKeyError`!). Mirror this exact predicate in `FakeCatalogRepository`.
    - **Atomic cross-process claim:** `claim_planned_operation(plan_id: str) -> Optional[OperationRecord]` performs an atomic `find_one_and_update({"plan.plan_id": plan_id, "state": "PLANNED"}, {"$set": {"state": "PENDING", ...}})` in MongoDB (and lock-guarded atomic transition in `FakeCatalogRepository`) so concurrent approvals cannot double-submit.
- **S1.T1.4 (`MDWFutils/cfo/site.py`, `MDWFutils/cfo/iri_mapping.py`, `MDWFutils/cfo/mock_iri.py`):**
  - Extend `SiteClient`, `IRISiteClient`, and `iri_mapping.py` with exact **IRI v2** compute, filesystem, and task methods (no IRI v1 fallback):
    - `submit_job(spec, idempotency_key) -> JobHandle` -> `POST /api/v2/compute/job/{resource_id}` with `Idempotency-Key` header (`IdempotencyConflictError` on HTTP `422`)
    - `get_job_status(handle) -> JobStatusSnapshot` -> `GET /api/v2/compute/status/{resource_id}/{job_id}`
    - `cancel_job(handle) -> JobStatusSnapshot` -> `DELETE /api/v2/compute/cancel/{resource_id}/{job_id}`
    - `stage_file(remote_path, content, mode="0644") -> str` -> `POST /api/v2/filesystem/upload/{resource_id}` (polls `GET /api/v2/task/{task_id}` when response is an async IRI task)
    - `read_file_tail(remote_path, max_bytes=65536) -> str` -> `POST /api/v2/filesystem/tail/{resource_id}` (polls task if async)
    - `list_dir(remote_path) -> list[dict[str, Any]]` -> `POST /api/v2/filesystem/ls/{resource_id}` (polls task if async)
    - `poll_task(task_id) -> dict[str, Any]` -> `GET /api/v2/task/{task_id}`
  - Extend `create_mock_iri_app(..., root_dir: Optional[Path] = None)` in `MDWFutils/cfo/mock_iri.py` with those exact IRI v2 endpoints, full `Idempotency-Key` miss/hit/422 enforcement, and virtual per-site filesystem storage.

### S1.T2 Orchestrator, USQCD Benchmark Pack, Outpost Ingest, and CoSMoN Bridge

- **S1.T2.1 (`MDWFutils/cfo/orchestrator.py`):**
  - Implement `JobOrchestrator(repo, registry, staging_service, packs)`:
    - `plan(pack_name, site_id, params, dataset_id=None, build_id=None) -> JobPlan`: checks `CompatibilityFingerprint` when both `dataset` and `build` are provided (`CompatibilityMismatchError` on mismatch), renders `CanonicalJobSpec` + `StagingPlan`, persists `OperationRecord(state=JobState.PLANNED, plan=job_plan)` in `repo`, and returns `JobPlan`.
    - `submit(plan_id: str, *, allow_submit: bool = False) -> OperationRecord`: raises `SubmitGuardrailError` unless `allow_submit=True`; calls `repo.claim_planned_operation(plan_id)` (`CatalogConflictError` if missing or already claimed); runs `staging_service.execute_small_stage(...)`; calls `site_client.submit_job(spec, idempotency_key)`; persists `facility_job_id` and state. If staging or submission fails, updates operation state to `FAILED` with redacted error summary.
    - `sync_status(operation_id: str) -> OperationRecord`: polls `site_client.get_job_status(handle)`, reads `.cfo_spool/` JSON files via `site_client.list_dir` / `read_file_tail` when present, ingests events idempotently into `repo`, and updates `OperationRecord`.
    - *(Note: `submit_chain` for multi-trajectory HMC chaining is deferred to Slice 4.)*
- **S1.T2.2 (`MDWFutils/cfo/packs/__init__.py`, `MDWFutils/cfo/packs/usqcd_benchmark.py`):**
  - Implement `USQCDBenchmarkPack` implementing `WorkflowPack` (`pack_name = "usqcd-benchmark"`).
  - Parameters: `code_name: Literal["grid", "quda", "wit"]`, `lattice_volume: str` (e.g. `"24.24.24.64"`), `ogeom: str` (e.g. `"1.2.2.4"`), `nodes: int`, `gpus_per_node: int`, `walltime_minutes: int`, `queue_or_qos: str`, `account: str`, `precision: Literal["double", "mixed"] = "mixed"`, `rhs_batch: int = 8`.
  - Emits scheduler-agnostic `CanonicalJobSpec` and a staged runner script writing atomic JSON metrics to `$CFO_SPOOL_DIR/<event_id>.json`. **Hard assertion:** generated payload contains zero `#SBATCH`, `sbatch`, or `mdwf_db update` strings.
- **S1.T2.3 (`MDWFutils/cfo/outpost_ingest.py`):**
  - Implement narrow `OutpostIngestClient(workbench_base_url, *, token_env="CFO_INGEST_TOKEN", client=None, transport=None)`:
    - `push_events(events: list[EventRecord]) -> dict[str, int]` posting to `POST /api/v1/ingest/events` with `Authorization: Bearer <token>` and bounded retries on 5xx/429 (supports injectable `TestClient` or `httpx.MockTransport` for offline tests).
- **S1.T2.4 (`MDWFutils/cfo/cosmon_bridge.py`):**
  - Implement `project_cosmon_ensembles(backend: DatabaseBackend, *, site_id: str = "nersc-perlmutter") -> list[DatasetRecord]`: reads `backend.list_ensembles()` read-only and maps each v1 ensemble dict into a `DatasetRecord(domain_scheme="lattice.qcd", pack_schema="cosmon.mobius_dwf", legacy_ensemble_id=...)` with `StorageLocation(site_id=site_id, tier=StorageTier.PROJECT, ...)`. Never writes to v1 collections.

### S1.T3 Workbench API Routes, MCP Tools, CLI, and View 2 (`Jobs.tsx`)

- **S1.T3.1 (`MDWFutils/cfo/outpost_api.py`):**
  - Add endpoints (all returning `snake_case` JSON):
    - `GET /api/v1/datasets` (merges CFO datasets + optional read-only CoSMoN bridge projections)
    - `GET /api/v1/operations` (query filters: `site_id`, `state`, `dataset_id`)
    - `POST /api/v1/jobs/plan`
    - `POST /api/v1/jobs/submit` (requires `confirm: true` + valid unclaimed `plan_id`)
    - `POST /api/v1/jobs/{operation_id}/sync`
    - `POST /api/v1/ingest/events` (requires valid `Authorization: Bearer <CFO_INGEST_TOKEN>`, returning HTTP `401` when missing or invalid)
- **S1.T3.2 (`MDWFutils/cfo/mcp_server.py`, `MDWFutils/cfo/cli.py`):**
  - Add MCP tools (each recording an `EventRecord(source="mcp")`):
    - `cfo_query_catalog(workspace=None, site_id=None, include_cosmon=True)`
    - `cfo_plan_job(pack_name, site_id, params, dataset_id=None, build_id=None)`
    - `cfo_submit_job(plan_id, confirm=False)` -> raises `SubmitGuardrailError` unless `os.getenv("CFO_MCP_ALLOW_SUBMIT") == "1"` AND `confirm is True`.
    - `cfo_sync_operation(operation_id)`
  - Add CLI subcommands: `cfo plan`, `cfo submit --plan-id ... --confirm`, `cfo sync <operation_id>`.
- **S1.T3.3 (`web/src/views/Jobs.tsx`, `web/src/plugins/index.ts`, `web/src/api/`):**
  - Register `jobs` tab plugin in `web/src/plugins/index.ts`.
  - Build View 2 (`Jobs.tsx`):
    - Filter bar by site (`all`, `nersc-perlmutter`, `olcf-frontier-sim`) and `state`.
    - Operations table showing `operation_id`, `site_id`, `pack_name`, status badge, monospace `facility_job_id`, truncated `idempotency_key`, and Sync button.
    - **Pending Approval Drawer:** highlights `PLANNED` jobs (including those created by MCP agents), shows full `CanonicalJobSpec` and `StagingPlan` file list, and provides a guarded **Approve & Submit** button with confirmation modal.
    - **CoSMoN Perlmutter Ensembles** read-only summary card.

### S1.T4 Unattended Mock-First Unit, Cross-Process, and UI Tests

All tests run 100% offline using `FakeCatalogRepository`, `TestClient(create_mock_iri_app(...))`, and `httpx.MockTransport`:

1. `tests/cfo/test_iri_compute_and_fs.py`: tests exact IRI v2 routes (`POST /api/v2/compute/job/{resource_id}`, `GET /api/v2/compute/status/{resource_id}/{job_id}`, `DELETE /api/v2/compute/cancel/{resource_id}/{job_id}`, `POST /api/v2/filesystem/{upload,tail,ls}/{resource_id}`, `GET /api/v2/task/{task_id}`), `Idempotency-Key` replay (`hit`) and payload conflict (HTTP `422` -> `IdempotencyConflictError`).
2. `tests/cfo/test_storage_staging.py`: verifies <=4 MiB upload succeeds, 4 MiB + 1 byte raises `StagingLimitError`, `../etc/passwd` and absolute path raise `PathTraversalError`.
3. `tests/cfo/test_catalog_contract.py`: shared contract suite testing `FakeCatalogRepository` (and optional `@pytest.mark.integration` `MongoCatalogRepository` when `CFO_TEST_MONGO_URL` is set) verifying:
   - Multiple `PLANNED` operations (`facility_job_id=None`) on the **same `site_id`** succeed without duplicate-key collision.
   - Two operations with the **same assigned `(site_id, facility_job_id)`** fail with `CatalogConflictError`.
   - Atomic `claim_planned_operation` succeeds once and rejects a second claim.
   - Idempotent `ingest_events` deduplicates on `event_id`.
4. `tests/cfo/test_orchestrator.py`:
   - Full dual-site workflow (`nersc-perlmutter` mock + `olcf-frontier-sim` mock) covering `plan -> submit -> sync_status`.
   - **Cross-process approval test:** MCP server calls `cfo_plan_job` writing to shared `repo`; FastAPI `POST /api/v1/jobs/submit` approves and submits that exact `plan_id`; second submit attempt fails cleanly.
   - Verifies `cfo_submit_job` raises `SubmitGuardrailError` when `CFO_MCP_ALLOW_SUBMIT` is unset or `confirm=False`.
   - Verifies `CompatibilityMismatchError` blocks incompatible `(dataset, build)` planning.
5. `tests/cfo/test_usqcd_packs.py`: verifies Grid/QUDA/WIT parameter rendering for Perlmutter CUDA and Frontier HIP and asserts `"sbatch"` and `"mdwf_db update"` never appear in rendered job args, env, or staged scripts.
6. `tests/cfo/test_outpost_ingest.py`: verifies `OutpostIngestClient` against FastAPI `TestClient` (`200` with valid bearer token + deduplicated counts on replay, `401` with bad/missing token).
7. `tests/cfo/test_cosmon_bridge.py`: uses existing repo `FakeBackend` (`tests/conftest.py`) to confirm read-only CoSMoN ensembles project into `DatasetRecord` without mutating `FakeBackend`.
8. `web/src/views/Jobs.test.tsx` + `tests/cfo/test_built_workbench.py`: verifies View 2 unit behavior and built `web/dist` serving via FastAPI.

---

## Verification Gate

```bash
.venv/bin/ruff check MDWFutils tests
npm --prefix web run typecheck
npm --prefix web test -- --run
npm --prefix web run build
PYTHONPYCACHEPREFIX=/tmp/mdwf_pyc .venv/bin/pytest -q
PYTHONPYCACHEPREFIX=/tmp/mdwf_pyc .venv/bin/pytest tests/test_architecture_boundaries.py tests/cfo/test_built_workbench.py -q
```

## Live Facility Handoff (Wyatt Interactive Check: Optional, Never Blocks Agents)

When Wyatt wants to point the Workbench at NERSC MongoDB Community Edition (read-only CoSMoN bridge + additive `cfo_*` collections):
- Set `CFO_MONGO_URL` (pointing to a non-production/test NERSC MongoDB database first), confirm target database name, and run `PYTHONPYCACHEPREFIX=/tmp/mdwf_pyc .venv/bin/pytest -m integration tests/cfo/test_catalog_contract.py -q`.
- Existing CoSMoN collections (`ensembles`, `operations`, `measurements`, `ensemble_defaults`) are read-only and never mutated by `MongoCatalogRepository`.
