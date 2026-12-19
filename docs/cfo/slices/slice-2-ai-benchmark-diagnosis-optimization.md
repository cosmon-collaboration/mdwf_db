# Slice 2: AI Benchmarking, Validation Gates, Log Diagnosis, and Optimization Studio

Status: implemented, Codex-audited, and offline-verified in open stacked PR #33 (not yet merged to `main`).

## Objective and Reviewer Outcome

Deliver the headline AI differentiator for LBL/NERSC LDRD reviewers: a **closed-loop continuous improvement workflow for Perlmutter USQCD code** combining structured cross-facility benchmark comparisons, physics/integrity validation gates, deterministic HPC log diagnosis (using a focused 4-class USQCD error taxonomy + MongoDB Community `$text` search, with embeddings explicitly deferred), bounded optimization patch proposals, run-bound default promotion, and two interactive Web Workbench views (`Benchmarks.tsx` and `AIDiagnosis.tsx`).

When Slice 2 passes its gate:
- View 3 (`Benchmarks.tsx`) renders interactive Recharts plots comparing `GFLOP/s`, `time_to_solution_s`, and `memory_hwm_gb` across Perlmutter and Frontier Grid/QUDA runs, with each row explicitly bound to its `(operation_id, benchmark_id, validation_passed)` lineage.
- Triggering a simulated `GPU_OOM` failure (via `mock_iri.py` failure injection) causes `cfo_sync_operation` and `cfo_diagnose_and_propose` to classify `GPU_OOM`, match remediation history via `$text`/keyword search, and emit a `PLANNED` retry `JobPlan` with memory-safe `ogeom`/`rhs_batch` parameters.
- Approving the patched retry succeeds via IRI v2, passes `ValidationEngine`, achieves higher `GFLOP/s`, updates View 4 (`AIDiagnosis.tsx`) live, and allows **run-bound promotion** into versioned `cfo_defaults` strictly tied to that validated `(operation_id, benchmark_id, scope_key)` run.

## Prerequisites and Read-First Files

- **Prerequisites:** [Slice 1](slice-1-cross-facility-jobs-and-cosmon.md) complete and verified.
- **Read first:**
  - [Agent Playbook](../agent-playbook.md)
  - [Architecture Spec](../architecture-spec.md)
  - [Competitive Positioning](../competitive-positioning.md)

## File Ownership

| Action | Exact Paths |
| :--- | :--- |
| **Create (Python)** | `MDWFutils/cfo/validation.py`, `MDWFutils/cfo/log_diagnosis.py`, `MDWFutils/cfo/optimizer.py` |
| **Create (Frontend)** | `web/src/views/Benchmarks.tsx`, `web/src/views/Benchmarks.test.tsx`, `web/src/views/AIDiagnosis.tsx`, `web/src/views/AIDiagnosis.test.tsx` |
| **Create (Tests & Fixtures)** | `tests/cfo/fixtures/logs/`, `tests/cfo/test_validation.py`, `tests/cfo/test_log_diagnosis.py`, `tests/cfo/test_optimizer.py`, `tests/cfo/test_closed_loop_ai.py` |
| **Modify** | `MDWFutils/cfo/catalog.py`, `MDWFutils/backends/mongo_catalog.py`, `tests/cfo/fakes.py`, `MDWFutils/cfo/mock_iri.py`, `MDWFutils/cfo/packs/usqcd_benchmark.py`, `MDWFutils/cfo/orchestrator.py`, `MDWFutils/cfo/outpost_api.py`, `MDWFutils/cfo/mcp_server.py`, `MDWFutils/cfo/cli.py`, `web/src/api/types.ts`, `web/src/api/client.ts`, `web/src/plugins/index.ts` |
| **Forbidden (Do Not Touch)** | `MDWFutils/backends/mongodb.py`, `MDWFutils/templates/`, `web/src/views/Overview.tsx`, `web/src/views/Jobs.tsx` |

---

## Tasks and Atomic Subtasks

### S2.T1 Catalog Expansion and AI Engines (Validation, Log Diagnosis, Optimization)

- **S2.T1.1 (`MDWFutils/cfo/catalog.py`, `MDWFutils/backends/mongo_catalog.py`, `tests/cfo/fakes.py`):**
  - Add frozen Pydantic v2 models:
    - `ValidationCheck`: `name: str`, `passed: bool`, `observed: Any`, `threshold: Any`, `message: str`
    - `ValidationReport`: `validation_id: str`, `operation_id: str`, `dataset_id: Optional[str]`, `passed: bool`, `checks: list[ValidationCheck]`, `created_at: datetime` (embedded directly on `OperationRecord.validation`)
    - `BenchmarkRecord`: `benchmark_id`, `operation_id`, `site_id`, `build_id`, `code_name`, `problem_size`, `node_count`, `gpu_count`, `wall_seconds`, `throughput_gflops`, `time_to_solution_s`, `memory_hwm_gb`, `solver_iterations`, `params_used: dict[str, Any]`, `metrics_json`, `recorded_at`
    - `LogEntryRecord`: `log_id`, `operation_id`, `site_id`, `stream: Literal["stdout", "stderr", "solver"]`, `error_class: str`, `severity: Literal["info", "warn", "error", "fatal"]`, `summary`, `excerpt`, `suggested_fix`, `suggested_patch: dict[str, Any]`, `created_at`
    - `DefaultsRecord`: `scope_key: str` (canonical `f"{pack_name}:{site_id}:{code_name}"`), `version: int`, `is_active: bool`, `params: dict[str, Any]`, `source_benchmark_id: str`, `source_operation_id: str`, `source_validation_id: str`, `previous_version: Optional[int]`, `rationale: str`, `promoted_at: datetime`
  - Add indexes in `MongoCatalogRepository`:
    - `cfo_benchmarks`: unique `benchmark_id`, index `(code_name, site_id, recorded_at)`
    - `cfo_log_entries`: unique `log_id`, index `(operation_id, error_class)`, MongoDB `$text` index on `[(summary, "text"), (excerpt, "text"), (suggested_fix, "text")]`, optional TTL index on `created_at` controlled by `CFO_LOG_TTL_DAYS` (default `90`).
    - `cfo_defaults`: unique `(scope_key, version)`, index `(scope_key, is_active)`.
  - Add `get_benchmark(benchmark_id: str) -> Optional[BenchmarkRecord]` and mirror keyword search (`search_logs`) and versioned defaults promotion cleanly in `FakeCatalogRepository`.
- **S2.T1.2 (`MDWFutils/cfo/validation.py`):**
  - Implement `ValidationEngine.validate_operation(operation, *, dataset=None, build=None, metrics=None, thresholds=None) -> ValidationReport`:
    1. `compatibility_fingerprint`: passes if dataset & build fingerprints match (or skipped with explicit note when no dataset/build attached).
    2. `artifact_checksums`: passes if all declared artifact SHA-256 digests are non-empty 64-hex strings.
    3. `hmc_acceptance_and_dh`: when HMC metrics present, verifies `acceptance_rate >= min_acceptance` (default `0.60`) and `max_abs_dh <= max_dh` (default `5.0`).
    4. `numeric_stability`: scans plaquette, topological charge, and benchmark numeric fields for `NaN`/`Inf` values and fails immediately if any exist.
  - Persist `ValidationReport` onto `OperationRecord.validation` via `repo.upsert_operation`.
- **S2.T1.3 (`MDWFutils/cfo/log_diagnosis.py`, `MDWFutils/cfo/mock_iri.py`, `MDWFutils/cfo/packs/usqcd_benchmark.py`):**
  - Implement deterministic 4-class Perlmutter/USQCD failure classifier (+ `UNKNOWN` fallback; zero embedding model or vector DB dependency):
    1. `GPU_OOM`: matches `CUDA out of memory`, `HIP out of memory`, `hipErrorOutOfMemory`, `cudaErrorMemoryAllocation` -> suggests reducing `rhs_batch` by half (min 1) or adjusting `ogeom`.
    2. `WALLTIME_LIMIT`: matches `DUE TO TIME LIMIT`, `CANCELLED AT .* DUE TO TIME LIMIT` -> suggests increasing `walltime_minutes` (bounded) or checkpoint cadence.
    3. `SOLVER_NONCONVERGENCE`: matches `CG failed to converge`, `did not converge`, `residual.*NaN` -> suggests switching `precision` to `"double"`.
    4. `MPI_COMM_ERROR`: matches `PMI_Abort`, `NCCL error`, `OFI`, `libfabric`, `MPICH`.
  - Combine classification with `repo.search_logs(query=..., error_class=...)` to return top matched historical fixes alongside a concrete `suggested_patch: dict[str, Any]`.
  - Add deterministic `inject_failure` hook (`"GPU_OOM" | "WALLTIME_LIMIT" | "SOLVER_NONCONVERGENCE" | "MPI_COMM_ERROR"`) to `mock_iri.py` and `USQCDBenchmarkPack` metadata so offline tests drive realistic failures end-to-end.
- **S2.T1.4 (`MDWFutils/cfo/optimizer.py`):**
  - Implement `OptimizationEngine(repo, orchestrator, log_diagnosis)`:
    - `compare_benchmarks(code_name=None, site_ids=None, limit=20) -> list[dict[str, Any]]`: ranks runs by `throughput_gflops` descending, computes `speedup_vs_baseline`, and attaches each row's `operation_id`, `validation_passed: bool`, `validation_id: Optional[str]`, and `scope_key`.
    - `propose_optimization(scope_key, site_id, pack_name, candidate_params, rationale, *, base_operation_id=None) -> dict[str, Any]`: computes diff against active `cfo_defaults`, calls `orchestrator.plan(...)` to persist a `PLANNED` benchmark retry, and returns `{diff, plan, rollback_version}`.
    - `promote_defaults(scope_key: str, operation_id: str, benchmark_id: str, rationale: str) -> DefaultsRecord`: **strict run-bound promotion invariants (ALL 5 MUST hold or raise `CFOError`):**
      1. `operation` exists and `operation.state == JobState.COMPLETED`.
      2. `operation.validation` exists, `operation.validation.passed is True`, and `operation.validation.operation_id == operation.operation_id`.
      3. `benchmark` exists and `benchmark.operation_id == operation.operation_id` (cannot promote a benchmark using a different operation's validation!).
      4. `scope_key` equals `f"{operation.plan.pack_name}:{operation.site_id}:{benchmark.code_name}"` (cannot promote one site/code's validated run onto another scope!).
      5. `DefaultsRecord.params` is copied strictly from `benchmark.params_used` (never from arbitrary unvalidated caller-supplied parameters) and records `source_operation_id`, `source_benchmark_id`, `source_validation_id`, and `previous_version`.
- **S2.T1.5 (`MDWFutils/cfo/orchestrator.py`):**
  - Hook `sync_status(operation_id)` so completed benchmark spool events automatically persist `BenchmarkRecord` (recording `params_used` from the operation's `JobPlan`) and run `ValidationEngine`, while `FAILED`/`TIMEOUT` runs automatically fetch remote stderr tail via `site_client.read_file_tail`, run `LogDiagnosisEngine`, and store `LogEntryRecord`.

### S2.T2 API Routes, MCP Tools, and Views 3 & 4 (`Benchmarks.tsx`, `AIDiagnosis.tsx`)

- **S2.T2.1 (`MDWFutils/cfo/outpost_api.py`):**
  - Add endpoints:
    - `GET /api/v1/benchmarks` (query params: `code_name`, `site_id`, `limit`; each item includes `operation_id`, `scope_key`, `validation_passed`, `validation_id`)
    - `POST /api/v1/logs/diagnose` (`operation_id` or raw `query` / `error_class`)
    - `POST /api/v1/optimize/propose` (returns diff + persisted `PLANNED` retry `JobPlan`)
    - `POST /api/v1/defaults/promote` (accepts `{scope_key, operation_id, benchmark_id, rationale}` with no free-form `params` override; enforces all 5 run-bound promotion invariants, returning HTTP `400`/`409` on mismatch or failed validation)
    - `GET /api/v1/events` (query params: `source`, `operation_id`, `limit`)
- **S2.T2.2 (`MDWFutils/cfo/mcp_server.py`, `MDWFutils/cfo/cli.py`):**
  - Add MCP tools:
    - `cfo_diagnose_and_propose(operation_id, rationale="")` -> classifies failure log, fetches historical `$text` matches, compares existing benchmarks, and returns diagnosis + persisted `PLANNED` retry `JobPlan` + parameter diff.
    - `cfo_promote_defaults(scope_key, operation_id, benchmark_id, rationale)` -> calls `OptimizationEngine.promote_defaults` enforcing all 5 run-bound invariants.
  - Add `cfo benchmarks [--code grid]` CLI command.
- **S2.T2.3 (`web/src/views/Benchmarks.tsx`, `web/src/views/AIDiagnosis.tsx`, `web/src/plugins/index.ts`):**
  - Register `benchmarks` and `ai-diagnosis` plugins in `web/src/plugins/index.ts`.
  - Build **View 3 (`Benchmarks.tsx`):**
    - Interactive Recharts bar/line charts comparing `throughput_gflops` and `time_to_solution_s` across Perlmutter vs. Frontier runs and parameter configs (`ogeom`, `rhs_batch`, `precision`).
    - Baseline vs. Candidate diff card showing speedup percentage, memory HWM delta, validation status badge tied to `operation_id`, and a **Promote to Versioned Defaults** button bound specifically to that row's `(scope_key, operation_id, benchmark_id)` (disabled with clear reason unless `validation_passed === true`).
  - Build **View 4 (`AIDiagnosis.tsx`):**
    - Live **MCP & Spool Activity Feed** (`GET /api/v1/events`).
    - **Log Diagnosis Card:** displays classified error badge (e.g. `GPU_OOM`), highlighted stderr excerpt, matched historical fixes, proposed parameter patch JSON diff, and a one-click **Create Patched Retry Plan** button.
    - **Validation Gate Scorecard:** pass/fail checklist per check (`compatibility_fingerprint`, `artifact_checksums`, `hmc_acceptance_and_dh`, `numeric_stability`).

### S2.T3 Unattended Offline Closed-Loop and UI Test Suite

1. `tests/cfo/fixtures/logs/`: synthetic Perlmutter/Frontier stderr snippets for `gpu_oom.log`, `walltime_limit.log`, `solver_nonconvergence.log`, and `mpi_comm_error.log`.
2. `tests/cfo/test_validation.py`: tests passing run, fingerprint mismatch failure, NaN plaquette failure, bad HMC acceptance/dH failure.
3. `tests/cfo/test_log_diagnosis.py`: tests all 4 USQCD error classes + `UNKNOWN` fallback against fixtures, verifies MongoDB `$text`/fake search ranking returns relevant prior fixes, verifies retry patch bounds (`rhs_batch` halves safely and stays `>= 1`).
4. `tests/cfo/test_optimizer.py`: verifies speedup ranking, verifies `promote_defaults` rejects:
   - unvalidated or failed operation,
   - `benchmark.operation_id != operation.operation_id` (cross-run mismatch),
   - mismatched `scope_key` (cross-site or cross-code promotion),
   - non-`COMPLETED` operation state,
   and verifies promoted `DefaultsRecord.params == benchmark.params_used` with version increment + `source_validation_id` + `previous_version`.
5. `tests/cfo/test_closed_loop_ai.py`: **End-to-end offline closed-loop test** running purely against `TestClient(create_mock_iri_app(...))` + `FakeCatalogRepository`:
   - Submit Grid benchmark with `inject_failure="GPU_OOM"` -> `sync_status` records `FAILED` + `GPU_OOM` `LogEntryRecord`.
   - Call MCP `cfo_diagnose_and_propose` -> produces `PLANNED` retry with halved `rhs_batch` and cleared failure hook.
   - Approve & submit retry via IRI v2 -> `sync_status` ingests `.cfo_spool/` benchmark metrics + passes `ValidationEngine`.
   - Call MCP `cfo_promote_defaults` -> promotes that exact validated run's `params_used` to `cfo_defaults` version 1 with full lineage.
6. `web/src/views/Benchmarks.test.tsx`, `AIDiagnosis.test.tsx`, and `tests/cfo/test_built_workbench.py`: Vitest tests verifying charts/tables, run-bound Promote button state, diagnosis diff card, and Validation Scorecard, plus built `web/dist` FastAPI serving verification.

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

When Wyatt has real Perlmutter Grid/QUDA/WIT error logs from past CoSMoN runs, drop scrubbed excerpts (removing usernames/paths) into `tests/cfo/fixtures/logs/` to validate `LogDiagnosisEngine` precision against real NERSC output.
