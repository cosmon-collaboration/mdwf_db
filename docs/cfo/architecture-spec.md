# Cross-Facility Orchestrator (CFO) Architecture Specification

Status: active prototype specification (Slices 0–3 implemented in `MDWFutils/cfo/` and `web/` across open stacked PRs #31–#34, not yet merged to `main`; Slice 4 extensions remain *(designed, not yet implemented)*).

This document defines the exact interfaces, data models, storage collections, HTTP endpoints, MCP tool contracts, and Spin Web Workbench structure for CFO. Fleet agents implementing Slices 0 through 4 must match these contracts verbatim so independently built components integrate without field-name or schema drift.

## 1. System Topology and Hard Boundaries

```text
+-------------------------------------------------------------------------+
|               Portable CFO Workbench (NERSC Spin / Self-Hosted)         |
|                                                                         |
|  [Spin Web Workbench SPA (web/)]   [FastMCP Server (cfo mcp-serve)]     |
|                 \                             /                         |
|                  v                           v                          |
|         [FastAPI Workbench & Outpost Ingest API (outpost_api.py)]       |
|         [JobOrchestrator | Validation | LogDiagnosis | Optimizer]       |
|                     |                                |                  |
|                     v                                v                  |
|          [CatalogRepository]                    [SiteClient]            |
|        /          |          \                 (IRISiteClient)          |
|       v           v           v                      |                  |
|  MongoDB      FakeCatalog   (Future SQL)             | HTTPS + Globus   |
|  Community    (Offline CI)                           | Bearer + IdemKey |
+------------------------------------------------------|------------------+
                                                       v
                  +------------------------------------+------------------------------------+
                  |                                                                         |
                  v                                                                         v
   +-----------------------------------+                                     +-----------------------------------+
   | Site A: NERSC Perlmutter          |                                     | Site B: OLCF Frontier (Demo/Mock) |
   |  - IRI Facility API v2            |                                     |  - IRI Facility API v2 (mock_iri) |
   |  - CFS / Scratch / HPSS           |                                     |  - Scratch / Kronos               |
   |  - .cfo_spool/ -> OutpostIngest   |                                     |  - .cfo_spool/ -> OutpostIngest   |
   +-----------------------------------+                                     +-----------------------------------+
```

### Non-Negotiable Architectural Invariants

1. **Zero database driver leaks:** Concrete DB driver imports (`pymongo`, `bson`, `psycopg`, `psycopg2`, `sqlite3`) are allowed **only** in direct child files of `MDWFutils/backends/` (such as `MDWFutils/backends/mongo_catalog.py`), never in `MDWFutils/backends/base.py`, never in a subdirectory of `backends/`, and never in `MDWFutils/cfo/`. Enforced by [test_architecture_boundaries.py](../../tests/test_architecture_boundaries.py).
2. **Zero unsafe subprocesses:** Never use `shell=True`, `os.system()`, or `os.popen()` anywhere under `MDWFutils/`.
3. **Zero direct SLURM or compute-node DB coupling in CFO:** CFO packs never emit `#SBATCH`, raw `sbatch`, or `mdwf_db update` calls. Compute jobs emit atomic JSON files into `.cfo_spool/`, ingested through authenticated HTTPS (`POST /api/v1/ingest/events`).
4. **Backward compatibility with live CoSMoN `mdwf_db`:** Existing `MDWFutils/cli/`, `MDWFutils/backends/mongodb.py`, `MDWFutils/templates/`, and the four v1 MongoDB collections (`ensembles`, `operations`, `measurements`, `ensemble_defaults`) remain intact and all existing unit tests stay green.
5. **Single serialization convention:** All Pydantic models, MongoDB documents, FastAPI JSON responses, MCP tool payloads, and TypeScript frontend interfaces use **`snake_case`** keys and UTC ISO-8601 timestamps (`datetime` serialized via Pydantic `model_dump(mode="json")`).
6. **Cross-process plan persistence:** Planned jobs are persisted in `cfo_operations` with `state="PLANNED"` and transitioned atomically (`PLANNED -> PENDING`) so an MCP agent can plan a job in one process and a human can inspect and approve it in the Spin Web Workbench browser.

---

## 2. Four Core Abstractions

Every abstraction hides facility, scheduler, storage-mount, or database-engine specifics from callers.

### 2.1 Site Abstraction (`MDWFutils/cfo/site.py`, `MDWFutils/cfo/iri_mapping.py`)

**What it hides from callers:** DOE IRI Facility API v2 URL shapes and HAL `_links` discovery, Globus Auth bearer token resolution and log redaction, retry backoff on transient HTTP errors, and whether the backing IRI server is live (`api.iri.nersc.gov`) or the in-repo mock (`mock_iri.py`).

**Pydantic v2 models (all `model_config = ConfigDict(frozen=True, extra="forbid")`):**

- `SiteProfile`:
  - `site_id: str` (e.g. `"nersc-perlmutter"`, `"olcf-frontier-sim"`)
  - `facility_name: str`
  - `iri_base_url: str`
  - `default_resource_id: str`
  - `auth_provider: Literal["globus_env", "bearer_env", "none"] = "globus_env"`
  - `auth_token_env: Optional[str] = None` (env var name only, never a literal token)
  - `globus_scope: Optional[str] = None`
  - `storage_roots: dict[str, str]` (tier name to facility prefix, e.g. `{"project": "/global/cfs/cdirs/m2986", "scratch": "/pscratch/sd/user"}`)
  - `toolchain_defaults: dict[str, Any]` (`gpu_arch`, `compiler_wrapper`, `mpi_launcher`)
  - `capabilities: frozenset[str]` (subset of `{"status", "account", "compute", "filesystem", "task"}`)
- `ResourceStatus`: `site_id: str`, `resource_id: str`, `state: Literal["up", "degraded", "down", "unknown"]`, `incidents: list[str]`, `observed_at: datetime`.
- `AllocationSnapshot`: `site_id: str`, `project_id: str`, `balance_hours: Optional[float]`, `allocated_hours: Optional[float]`, `used_hours: Optional[float]`, `unit: str = "gpu_node_hours"`, `observed_at: datetime`.

**Protocol (`SiteClient`, grown cleanly across Slice 0 and Slice 1):**

```python
# Slice 0 Walking Skeleton (status + account only)
class SiteClient(Protocol):
    def get_profile(self) -> SiteProfile: ...
    def get_resource_status(self, resource_id: Optional[str] = None) -> ResourceStatus: ...
    def get_allocations(self, project_id: Optional[str] = None) -> list[AllocationSnapshot]: ...

# Slice 1 extends SiteClient once jobs.py and storage.py exist:
    def submit_job(self, spec: CanonicalJobSpec, idempotency_key: str) -> JobHandle: ...
    def get_job_status(self, handle: JobHandle) -> JobStatusSnapshot: ...
    def cancel_job(self, handle: JobHandle) -> JobStatusSnapshot: ...
    def stage_file(self, remote_path: str, content: bytes, mode: str = "0644") -> str: ...
    def read_file_tail(self, remote_path: str, max_bytes: int = 65536) -> str: ...
    def list_dir(self, remote_path: str) -> list[dict[str, Any]]: ...
    def poll_task(self, task_id: str) -> dict[str, Any]: ...
```

- `IRISiteClient` accepts `*, client: Optional[httpx.Client] = None, transport: Optional[httpx.BaseTransport] = None`. Offline tests inject `client=fastapi.testclient.TestClient(create_mock_iri_app(...))` (synchronous `httpx.Client` driving ASGI in-process with zero ports) or `transport=httpx.MockTransport(...)` for deterministic retry tests. Never pass async-only `httpx.ASGITransport` to synchronous `httpx.Client`.
- `MDWFutils/cfo/iri_mapping.py` isolates all pure IRI v2 dict-to-model and `CanonicalJobSpec`-to-IRI-`JobSpec` translation functions so live NERSC API field variations require edits in one file only.
- `SiteRegistry` loads YAML/JSON profiles from `CFO_SITE_CONFIG` (or explicit path) and constructs `IRISiteClient` instances per `site_id`.

### 2.2 Job Abstraction (`MDWFutils/cfo/jobs.py`, `MDWFutils/cfo/orchestrator.py`, Slice 1+)

**What it hides from callers:** SLURM vs. Flux vs. PBS directives, site GPU/MPI binding syntax, IRI v2 `JobSpec` payload serialization, idempotency key derivation, and scheduler-specific state strings.

**Pydantic v2 models:**

- `JobState(str, Enum)`: `PLANNED`, `PENDING`, `QUEUED`, `RUNNING`, `COMPLETING`, `COMPLETED`, `FAILED`, `CANCELLED`, `TIMEOUT`, `UNKNOWN`.
- `ResourceRequest`: `nodes: int`, `gpus_per_node: int = 0`, `cpus_per_task: int = 1`, `walltime_minutes: int`, `queue_or_qos: str`, `account: str`, `constraint: Optional[str] = None`.
- `CanonicalJobSpec`: `job_kind: Literal["hmc", "measurement", "benchmark", "build", "validate", "archive", "custom"]`, `pack_name: str`, `site_id: str`, `resource_id: Optional[str] = None`, `dataset_id: Optional[str] = None`, `build_id: Optional[str] = None`, `executable: str`, `arguments: list[str]`, `working_dir: str`, `environment: dict[str, str]`, `resources: ResourceRequest`, `stdout_path: str`, `stderr_path: str`, `spool_dir: str`, `metadata: dict[str, Any] = {}`.
- `JobHandle`: `operation_id: str`, `site_id: str`, `resource_id: str`, `facility_job_id: str`, `idempotency_key: str`, `submitted_at: datetime`.
- `JobStatusSnapshot`: `handle: JobHandle`, `state: JobState`, `exit_code: Optional[int] = None`, `native_state: str`, `started_at: Optional[datetime] = None`, `ended_at: Optional[datetime] = None`, `raw_payload: dict[str, Any] = {}`.
- `JobPlan`: `plan_id: str`, `operation_id: str`, `site_id: str`, `pack_name: str`, `spec: CanonicalJobSpec`, `staging_plan: StagingPlan`, `idempotency_key: str`, `compatibility_ok: bool`, `compatibility_notes: list[str]`, `created_at: datetime`.

**Interfaces:**

- `WorkflowPack(Protocol)`:
  - `pack_name: str`
  - `parameter_schema() -> dict[str, Any]`
  - `render_job(site: SiteProfile, params: dict[str, Any], dataset: Optional[DatasetRecord] = None, build: Optional[BuildRecord] = None) -> tuple[CanonicalJobSpec, list[StageItem]]`
- `JobOrchestrator`:
  - `plan(pack_name, site_id, params, dataset_id=None, build_id=None) -> JobPlan` (pure dry-run + persists `OperationRecord(state=JobState.PLANNED)` in `CatalogRepository`)
  - `submit(plan_id: str, *, allow_submit: bool = False) -> OperationRecord` (atomically claims `PLANNED` operation, stages small files via `StorageStagingService`, calls `SiteClient.submit_job`, updates operation with `facility_job_id`)
  - `sync_status(operation_id: str) -> OperationRecord` (polls IRI v2 `GET /api/v2/compute/status/{resource_id}/{job_id}`, ingests `.cfo_spool/` JSON events, runs `ValidationEngine` on `COMPLETED` and `LogDiagnosisEngine` on `FAILED`/`TIMEOUT` in Slice 2)
  - *(Deferred to Slice 4)* `submit_chain(...)` for HMC trajectory chaining.

### 2.3 Storage and Staging Abstraction (`MDWFutils/cfo/storage.py`, Slice 1 & Slice 3)

**What it hides from callers:** Raw facility filesystem roots (`/global/cfs/...` vs. `/lustre/orion/...`), IRI v2 `filesystem` upload API limits, and private path redaction during AmSC export.

**Pydantic v2 models:**

- `StorageTier(str, Enum)`: `SCRATCH`, `PROJECT`, `ARCHIVE`, `OBJECT`, `AMSC_PUBLIC`.
- `StorageLocation`: `site_id: str`, `tier: StorageTier`, `uri: str` (e.g. `iri://nersc-perlmutter/project/m2986/cosmon/...`), `root_relative_path: str`, `access_mode: Literal["rw", "ro"] = "rw"`, `is_primary: bool = False`.
- `StageItem`: `relative_path: str`, `content_base64: str` (helper `from_bytes()` computes `sha256` and `byte_size`), `sha256: str`, `byte_size: int`, `mode: str = "0644"`, `kind: Literal["input", "script", "manifest", "source"]`.
- `StagingPlan`: `site_id: str`, `target_location: StorageLocation`, `small_files: list[StageItem]`.

**Service (`StorageStagingService`):**

- `MAX_IRI_STAGE_BYTES = 4 * 1024 * 1024` (4 MiB hard cap per staged file; larger payloads raise `StagingLimitError`).
- `resolve_remote_path(site: SiteProfile, location: StorageLocation, relative_path: str) -> str`: resolves against `site.storage_roots[location.tier.value.lower()]`, rejects absolute paths, `..` components, or normalized escape outside the root with `PathTraversalError`.
- `execute_small_stage(client: SiteClient, plan: StagingPlan) -> list[str]`: validates sizes and paths, uploads each `StageItem` via `client.stage_file`.
- `export_amsc_bundle(dataset: DatasetRecord, operations: list[OperationRecord], benchmarks: list[BenchmarkRecord]) -> dict[str, Any]` (Slice 3): emits an AmSC/ILDG 2.0-aligned public JSON bundle stripping all internal facility filesystem paths, allocation/account IDs, usernames, and non-public locations, plus a `redacted_fields` audit list.

### 2.4 Metadata Contract (`MDWFutils/cfo/catalog.py`, `MDWFutils/backends/mongo_catalog.py`)

**What it hides from callers:** MongoDB Community vs. future PostgreSQL vs. offline in-memory test storage, collection/index details, atomic `PLANNED -> PENDING` concurrency rules, legacy `ensemble_id` mapping, and spool deduplication.

**Seven Additive MongoDB Community Collections (leaving v1 `MDWFutils` collections untouched):**

| Collection | Record Model | Key Indexes & Invariants |
| :--- | :--- | :--- |
| `cfo_datasets` | `DatasetRecord` | Unique `dataset_id`; index `(workspace, visibility)`; stores `domain_scheme`, `pack_schema`, `compatibility_fingerprint`, `domain_metadata`, `locations: list[StorageLocation]`, `legacy_ensemble_id: Optional[int]` |
| `cfo_builds` | `BuildRecord` | Unique `build_id`; index `(site_id, software_name, compatibility_fingerprint)`; stores `git_commit`, `compiler_flags`, `gpu_arch`, `binary_path`, `status` |
| `cfo_operations` | `OperationRecord` | Unique `operation_id`; unique `idempotency_key`; **partial unique index on `(site_id, facility_job_id)` with `partialFilterExpression={"facility_job_id": {"$type": "string"}}`** (indexes ONLY operations that actually have an assigned string `facility_job_id`, allowing unlimited `PLANNED` operations with `facility_job_id=None` on the same site); embeds `plan: Optional[JobPlan]`, `validation: Optional[ValidationReport]`, `diagnosis_id: Optional[str]` |
| `cfo_benchmarks` | `BenchmarkRecord` | Unique `benchmark_id`; index `(code_name, site_id, recorded_at)`; stores `operation_id`, `build_id`, `problem_size`, `node_count`, `gpu_count`, `wall_seconds`, `throughput_gflops`, `time_to_solution_s`, `memory_hwm_gb`, `solver_iterations`, `params_used`, `metrics_json` |
| `cfo_log_entries` | `LogEntryRecord` | Unique `log_id`; index `(operation_id, error_class)`; MongoDB `$text` index on `(summary, excerpt, suggested_fix)`; optional TTL index on `created_at` (`CFO_LOG_TTL_DAYS`, default 90) |
| `cfo_events` | `EventRecord` | Unique `event_id` (UUIDv4 idempotency key); index `(source, created_at)`; unifies `source="spool"` (`.cfo_spool/` compute events) and `source="mcp"` (live MCP activity feed) |
| `cfo_defaults` | `DefaultsRecord` | Compound unique `(scope_key, version)` + index `(scope_key, is_active)`; stores `params` (sourced strictly from the validated benchmark run), `source_benchmark_id`, `source_operation_id`, `source_validation_id`, `previous_version`, `rationale`, `promoted_at` |

**Protocol (`CatalogRepository`):**

- Slice 0: `ping`, `ingest_events(events: list[EventRecord]) -> int`, `list_events(source=None, operation_id=None, limit=50)`
- Slice 1: `upsert_dataset`, `get_dataset`, `list_datasets`, `promote_visibility`, `upsert_build`, `get_build`, `find_compatible_builds`, `upsert_operation`, `get_operation`, `get_operation_by_facility_id`, `get_operation_by_idempotency_key`, `list_operations`, `claim_planned_operation(plan_id) -> Optional[OperationRecord]`
- Slice 2: `record_benchmark`, `get_benchmark`, `list_benchmarks`, `ingest_log_entries`, `search_logs(query=None, error_class=None, site_id=None, limit=20)`, `get_active_defaults(scope_key)`, `promote_defaults(record: DefaultsRecord)`

**Vendor-Neutral HTTPS Event Ingestion (`MDWFutils/cfo/outpost_ingest.py`):**

Remote site Outposts never open direct MongoDB sockets. A compact `OutpostIngestClient` (~60 lines) pushes batches of `EventRecord(source="spool")` to `POST /api/v1/ingest/events` with `Authorization: Bearer <CFO_INGEST_TOKEN>` and bounded retries.

---

## 3. FastAPI Workbench API Contract (`MDWFutils/cfo/outpost_api.py`)

Single FastAPI application (`create_workbench_app(...)`) serving both the REST API (`/api/v1/...`, `/openapi.json`) and the compiled static React SPA (`web/dist/` mounted at `/`) on one port for NERSC Spin deployment. Local demo endpoints stay simple and avoid redundant token ceremony; `POST /api/v1/ingest/events` enforces bearer auth (`CFO_INGEST_TOKEN`), and job submission requires explicit `confirm=true` on a persisted `PLANNED` operation.

| Method & Path | Guard / Auth | Purpose | Slice |
| :--- | :--- | :--- | :--- |
| `GET /api/v1/health` | Open | Liveness + catalog backend type + registered site count | Slice 0 |
| `GET /api/v1/sites` | Open | Registered `SiteProfile`s with live/cached `ResourceStatus` and `AllocationSnapshot` | Slice 0 |
| `GET /api/v1/datasets` | Open | CFO datasets plus read-only CoSMoN bridge projections | Slice 1 |
| `GET /api/v1/operations` | Open | Cross-facility operations filterable by `site_id`, `state`, `dataset_id` | Slice 1 |
| `POST /api/v1/jobs/plan` | Dry-run | Renders and persists a `PLANNED` `OperationRecord` + `JobPlan` | Slice 1 |
| `POST /api/v1/jobs/submit` | `confirm: true` + atomic claim | Approves and submits a persisted `plan_id` via IRI v2 | Slice 1 |
| `POST /api/v1/jobs/{operation_id}/sync` | Open | Polls IRI v2, ingests spool events, triggers validation/diagnosis | Slice 1 |
| `POST /api/v1/ingest/events` | Bearer Token (`CFO_INGEST_TOKEN`) | Vendor-neutral Outpost HTTPS batch ingestion for `.cfo_spool/` events (HTTP `401` if missing/invalid) | Slice 1 |
| `GET /api/v1/benchmarks` | Open | Structured Perlmutter vs. Frontier benchmark records with bound `operation_id` and `validation_passed` status | Slice 2 |
| `POST /api/v1/logs/diagnose` | Open | Classifies operation logs and returns historical `$text` matches + retry patch | Slice 2 |
| `POST /api/v1/optimize/propose` | Dry-run | Generates diff vs. active defaults + persisted `PLANNED` retry `JobPlan` | Slice 2 |
| `POST /api/v1/defaults/promote` | Validated run gate | Promotes `benchmark.params_used` into versioned `cfo_defaults` only when `(operation_id, benchmark_id, scope_key)` is verified against the specific passing `ValidationReport` | Slice 2 |
| `GET /api/v1/events` | Open | Unified MCP + spool activity feed for live Workbench timeline | Slice 2 |
| `GET /api/v1/datasets/{dataset_id}/publish-preview` | Open | Side-by-side private summary vs. redacted AmSC / ILDG 2.0 public bundle | Slice 3 |

---

## 4. First-Class MCP Server Contract (`MDWFutils/cfo/mcp_server.py`)

Exposed via `cfo mcp-serve` using the official Python `mcp` SDK (`FastMCP`). Every tool invocation records an `EventRecord(source="mcp")` so the Web Workbench displays AI activity live.

| MCP Tool | Mode | Slice | Guardrail / Contract |
| :--- | :--- | :--- | :--- |
| `cfo_list_sites` | Read | Slice 0 | Returns site profiles, IRI v2 status, and allocations |
| `cfo_query_catalog` | Read | Slice 1 | Queries datasets (including CoSMoN read-only bridge), compatible builds, and operations |
| `cfo_plan_job` | Dry-run | Slice 1 | Persists `OperationRecord(state="PLANNED")` with `plan_id`, `CanonicalJobSpec`, `StagingPlan`, and `idempotency_key` |
| `cfo_submit_job` | Mutating | Slice 1 | **Hard guardrail:** raises `SubmitGuardrailError` unless `CFO_MCP_ALLOW_SUBMIT=1`, `confirm=True`, and `plan_id` matches an unclaimed `PLANNED` operation |
| `cfo_sync_operation` | Sync | Slice 1 | Polls IRI v2 status, ingests `.cfo_spool/` events, auto-validates completed runs, auto-diagnoses failed runs |
| `cfo_diagnose_and_propose` | Read/Plan | Slice 2 | Classifies failure trace (`GPU_OOM`, etc.), searches MongoDB `$text` history, compares benchmarks, emits patched `PLANNED` retry `JobPlan` |
| `cfo_promote_defaults` | Mutating | Slice 2 | Binds promotion strictly to the specific validated `(operation_id, benchmark_id, scope_key)` run and copies `benchmark.params_used` into versioned `cfo_defaults` |
| `cfo_preview_amsc_publish` | Dry-run | Slice 3 | Returns redacted AmSC / ILDG 2.0 public bundle + redaction audit checklist |

---

## 5. Spin Web Workbench Architecture (`web/`)

- **Stack:** Vite + React 18 + TypeScript (strict mode) + Tailwind CSS + Recharts, compiled into static assets (`web/dist/`) mounted at `/` by `outpost_api.py` inside a single multi-stage container (`deploy/Dockerfile.workbench`) ready for NERSC Spin or self-hosted Docker.
- **Built-bundle verification:** Every slice verifies not only Vitest component tests and `npm run build`, but also `tests/cfo/test_built_workbench.py` confirming FastAPI actually serves `web/dist/index.html` and every referenced `/assets/*` JS/CSS file with HTTP `200` and valid MIME types.
- **Modular tab plugin seam (`web/src/plugins/index.ts`):** Static typed registry (`WorkbenchTabPlugin[]`) declaring `{ id, label, subtitle, badge?, component }`.
- **Five Reviewer Views:**
  1. `Overview.tsx` (Slice 0): Dual-site health cards (Perlmutter IRI v2 + Frontier IRI v2), allocation gauges, active job summary.
  2. `Jobs.tsx` (Slice 1): Multi-site operations table, IRI `facility_job_id` + `Idempotency-Key` badges, cross-process "Pending Approval" drawer showing MCP-planned jobs, guarded Approve & Submit button, CoSMoN ensemble list.
  3. `Benchmarks.tsx` (Slice 2): Interactive Recharts `GFLOP/s`, `time_to_solution_s`, and `memory_hwm_gb` comparison charts across Perlmutter vs. Frontier, parameter diff card, run-bound "Promote to Versioned Defaults" action.
  4. `AIDiagnosis.tsx` (Slice 2): Live MCP activity feed (`cfo_events`), `GPU_OOM`/solver Log Diagnosis card with highlighted stderr excerpt and retry patch diff, Validation Gate scorecard.
  5. `PublishPreview.tsx` (Slice 3): Side-by-side Private Collaboration Record vs. Redacted AmSC / ILDG 2.0 Public JSON Bundle with redaction highlights.

---

## 6. Current `MDWFutils` Violation Audit

Existing `mdwf_db` workflows continue working untouched for CoSMoN production. The table below maps current violations isolated or superseded by CFO:

| Violation Area | Current Files and Symbols | CFO Resolution |
| :--- | :--- | :--- |
| Direct SLURM headers and Perlmutter paths | `MDWFutils/templates/common/sbatch_header.j2`, `MDWFutils/templates/slurm/*.j2`, `MDWFutils/jobs/schema.py`, `MDWFutils/build/site.py` | CFO packs produce scheduler-agnostic `CanonicalJobSpec` compiled to IRI v2 `JobSpec` by `iri_mapping.py`. |
| Compute-node `sbatch` chaining | `MDWFutils/templates/common/hmc_resubmit.j2` | Workbench manages submission via IRI `compute` + `Idempotency-Key` (HMC chaining migrates in Slice 4). |
| Direct local POSIX write coupling | `MDWFutils/cli/command.py` | `StorageStagingService` stages <=4 MiB inputs via IRI v2 `filesystem`. |
| Compute-node direct DB mutations | `MDWFutils/templates/common/exit_trap.j2`, `update_status.j2`, `slurm/hmc_gpu.j2`, `slurm/wflow.j2`, `archive/hpss_xfer.j2`, `build/build_*.j2` | CFO jobs emit `.cfo_spool/*.json` pushed via HTTPS `POST /api/v1/ingest/events`. |
| Single-site and SLURM-only MongoDB/SQL indexes | `MDWFutils/backends/mongodb.py`, `MDWFutils/backends/base.py`, `MDWFutils/backends/sql/lakehouse_schema.sql`, `MDWFutils/cli/commands/update.py` | Additive `cfo_*` collections index multi-site `locations` and partial unique `(site_id, facility_job_id)` where `facility_job_id` is a string. |
| Single-site POSIX and DWF-only validators | `MDWFutils/schemas/validators.py`, `MDWFutils/backends/lakehouse.py` | `DatasetRecord` stores `domain_scheme`, `pack_schema`, `domain_metadata`, and multi-site `locations`. |
| Local `rsync` in `GlobusSyncDriver` | `MDWFutils/archive/drivers.py` | Bulk transfer manifests deferred cleanly to Slice 4; CFO never shells out to `rsync`. |
| Stale Superfacility API reference | [core-design.md](../core-design.md) | Superseded by [ADR 0004](../adr/0004-doe-iri-facility-api.md). |
