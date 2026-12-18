# USQCD Cross-Facility MCP Agent Playbooks

Authoritative copy-paste **Model Context Protocol (MCP)** tool call sequences for AI agents operating the Cross-Facility Orchestrator (`cfo mcp-serve`). Every argument block below matches the live Pydantic contracts in `MDWFutils/cfo/mcp_server.py`, `MDWFutils/cfo/packs/usqcd_benchmark.py`, `MDWFutils/cfo/validation.py`, and `MDWFutils/cfo/optimizer.py` (exported as JSON schemas in `docs/ai/tool-schemas.json`).

For domain terminology (`Dataset`, `Ensemble`, `Location`, `Run Directory`, `Artifact`, `Build`, `Operation`, `Spool Event`, `Workflow Pack`), see [GLOSSARY.md](../../GLOSSARY.md). For architectural invariants and REST routes, see [llms.txt](llms.txt) and [Architecture Spec](../cfo/architecture-spec.md).

## Simulation vs. Live Facility Boundaries

- **Site A (`nersc-perlmutter`):** Runs against the in-repo mock DOE IRI v2 server (`--offline-mock`) or live `https://api.iri.nersc.gov` read-only status/allocations (`--live-nersc-readonly` with `CFO_GLOBUS_TOKEN_NERSC`).
- **Site B (`olcf-frontier-sim`):** Runs against the in-repo FastAPI mock IRI v2 server (`MDWFutils/cfo/mock_iri.py`) over real `IRISiteClient` HTTP calls.
- **AmSC / ILDG 2.0 Export (`amsc-ildg-2.0-preview`):** Offline-verifiable redacted JSON bundle preview; multi-TB `BulkTransferSpec` execution is deferred to Slice 4 *(designed, not yet implemented)*.

---

## Playbook 1: Perlmutter vs. Frontier Grid/QUDA Benchmark Sweep

Compare compiled USQCD benchmark throughput (`GFLOP/s`), time-to-solution, and GPU memory high-water mark across NERSC Perlmutter (`sm_80`, CUDA) and simulated OLCF Frontier (`gfx90a`, HIP) using the `usqcd-benchmark` **Workflow Pack** over DOE IRI v2.

### Step 1.1 — Inspect Registered Sites & Allocations (`cfo_list_sites`)

```json
{
  "include_status": true
}
```

- **Expected output & guardrail:** Returns `sites` containing `SiteProfile`, `ResourceStatus` (`up`/`degraded`/`down`/`unknown`), `AllocationSnapshot` (`m2986` on Perlmutter, `lgt104` on `olcf-frontier-sim`), and active operation counts. Records an `EventRecord(source="mcp")`.

### Step 1.2 — Discover Datasets, CoSMoN Ensembles & Compatible Builds (`cfo_query_catalog`)

```json
{
  "workspace": "cosmon",
  "site_id": null,
  "include_cosmon": true
}
```

- **Expected output & guardrail:** Returns `datasets` (including read-only CoSMoN **Ensemble** projections with `legacy_ensemble_id` and `compatibility_fingerprint`), ready `builds` matched by `site_id`, and existing `operations`.

### Step 1.3 — Plan Dual-Site Dry-Run Jobs (`cfo_plan_job`)

Plan a `quda` benchmark on `nersc-perlmutter` (and repeat with `site_id: "olcf-frontier-sim"`, `account: "lgt104"`, `queue_or_qos: "batch"` for Frontier):

```json
{
  "pack_name": "usqcd-benchmark",
  "site_id": "nersc-perlmutter",
  "params": {
    "code_name": "quda",
    "lattice_volume": "24.24.24.64",
    "ogeom": "1.2.2.4",
    "nodes": 2,
    "gpus_per_node": 4,
    "walltime_minutes": 30,
    "queue_or_qos": "regular",
    "account": "m2986",
    "precision": "mixed",
    "rhs_batch": 8
  },
  "dataset_id": null,
  "build_id": null
}
```

- **Expected output & guardrail:** Pure dry-run. Translates parameters into a scheduler-agnostic `CanonicalJobSpec` (zero `#SBATCH` or `sbatch`), isolates an ephemeral **Run Directory** (`working_dir`), constructs a `StagingPlan` (`benchmark_input.json`, `run_benchmark.sh` — each enforced `<= 4 MiB` and path-contained), derives a SHA-256 `idempotency_key`, and persists `OperationRecord(state="PLANNED")` with `plan_id` and `operation_id`. If `dataset_id` and `build_id` are both provided, `CompatibilityMismatchError` is raised if `compatibility_fingerprint` or `site_id` does not match.

### Step 1.4 — Human Review & Guarded Submission (`cfo_submit_job`)

An operator inspects `plan_id` in the Spin Web Workbench (**Jobs & IRI** -> **Pending Approval** -> **Approve & Submit**) or explicitly authorizes agent submission with `CFO_MCP_ALLOW_SUBMIT=1`:

```json
{
  "plan_id": "<plan_id_from_step_1_3>",
  "confirm": true
}
```

- **Hard guardrails:**
  - Raises `SubmitGuardrailError` if `CFO_MCP_ALLOW_SUBMIT != "1"` or `confirm` is not strictly `true`.
  - Atomically claims `PLANNED -> PENDING` (`CatalogConflictError` if already claimed), uploads `small_files` via IRI v2 `filesystem`, submits via IRI v2 `compute` with `Idempotency-Key`, and transitions to `QUEUED` with `facility_job_id`.

### Step 1.5 — Poll IRI v2 & Ingest `.cfo_spool/` Telemetry (`cfo_sync_operation`)

```json
{
  "operation_id": "<operation_id_from_step_1_3>"
}
```

- **Expected output & guardrail:** Polls IRI v2 `compute` status, pulls atomic JSON **Spool Events** from `.cfo_spool/`, records `BenchmarkRecord` in `cfo_benchmarks` when `COMPLETED`, and triggers `ValidationEngine.validate_operation()` (or `LogDiagnosisEngine` on `FAILED`/`TIMEOUT`).

---

## Playbook 2: `GPU_OOM` Failure Diagnosis & Bounded Retry

Recover deterministically from an out-of-memory GPU failure (`GPU_OOM`) without manual batch script editing.

### Step 2.1 — Sync Failed Operation (`cfo_sync_operation`)

```json
{
  "operation_id": "<failed_operation_id>"
}
```

- **Expected output & guardrail:** Transitions `state` to `"FAILED"`, fetches `stderr_path` tail via IRI v2 `filesystem`, scrubs any secrets, and persists a `LogEntryRecord` (`error_class="GPU_OOM"`, `severity="fatal"`) linked via `operation.diagnosis_id`.

### Step 2.2 — Classify Failure, Search `$text` History & Stage Bounded Retry (`cfo_diagnose_and_propose`)

```json
{
  "operation_id": "<failed_operation_id>",
  "rationale": "Halve rhs_batch to eliminate CUDA/HIP GPU_OOM while preserving lattice_volume"
}
```

- **Expected output & guardrail:**
  - `LogDiagnosisEngine` matches `CUDA/HIP out of memory` patterns (`GPU_OOM`), queries historical `cfo_log_entries` via MongoDB `$text` search (or in-memory lexical fallback), and emits a bounded `suggested_patch` halving `rhs_batch` (`max(1, prev_rhs // 2)`, or halving the largest 4D `ogeom` extent if `rhs_batch <= 1`) and clearing `inject_failure: null`.
  - `OptimizationEngine.propose_optimization()` computes a `diff` against active defaults (or the failed operation), persists a new **unsubmitted** `OperationRecord(state="PLANNED")` with a fresh `plan_id` and `rollback_version`, and returns `diagnosis`, `historical_matches`, `benchmark_comparison`, `diff`, `plan`, and `operation`.
  - **Guardrail:** Never auto-submits the retry; a human or guarded `cfo_submit_job` must approve `plan.plan_id`.

### Step 2.3 — Approve Retry & Re-Sync (`cfo_submit_job` -> `cfo_sync_operation`)

After reviewing `diff` (for example, `rhs_batch: {"before": 16, "after": 8}`), submit the retry `plan_id` via Workbench UI or guarded MCP (`CFO_MCP_ALLOW_SUBMIT=1`), then sync:

```json
{
  "plan_id": "<retry_plan_id_from_step_2_2>",
  "confirm": true
}
```

```json
{
  "operation_id": "<retry_operation_id_from_step_2_2>"
}
```

- **Expected output:** Retry finishes `COMPLETED`, ingests improved `BenchmarkRecord` telemetry, and attaches a passing `ValidationReport`.

---

## Playbook 3: Physics/Integrity Validation & Run-Bound Default Promotion

Ensure only verified, reproducible benchmark configurations become active defaults (`cfo_defaults`).

### Four `ValidationEngine` Gates (`MDWFutils/cfo/validation.py`)

When an operation reaches `COMPLETED`, `ValidationEngine.validate_operation()` evaluates four gates and persists `ValidationReport` on `OperationRecord.validation`:

1. **`compatibility_fingerprint`:** When both `dataset` and `build` are attached, requires `build.site_id == operation.site_id` and `dataset.compatibility_fingerprint == build.compatibility_fingerprint` (skipped when either is unattached).
2. **`artifact_checksums`:** Validates 64-hex SHA-256 digests for all staged `StagingPlan.small_files` and any declared `artifact_checksums` entries in operation metrics.
3. **`hmc_acceptance_and_dh`:** When HMC observables are present, checks `acceptance_rate >= 0.60` (`min_acceptance`) and `|max_abs_dh| <= 5.0` (`max_dh`) (skipped for non-HMC benchmarks lacking those metrics).
4. **`numeric_stability`:** Recursively verifies every numeric metric and observable is finite (rejects `NaN`, `Inf`, `-Inf`, or non-finite strings).

### Five Run-Bound Default Promotion Invariants (`OptimizationEngine.promote_defaults`)

`cfo_promote_defaults` accepts **no free-form `params` dictionary**—it binds exclusively to `(scope_key, operation_id, benchmark_id)` and copies `benchmark.params_used` verbatim into a monotonically versioned `DefaultsRecord`. `CatalogConflictError` (HTTP `409`) is raised if any of the five invariants fail:

1. `operation_id` exists and `operation.state == "COMPLETED"`.
2. `operation.validation` exists and `operation.validation.passed is True`.
3. `operation.validation.operation_id == operation.operation_id`.
4. `benchmark_id` exists and `benchmark.operation_id == operation.operation_id`.
5. `operation.plan` exists and `scope_key == f"{operation.plan.pack_name}:{operation.site_id}:{benchmark.code_name}"`.

### Step 3.1 — Promote Validated Benchmark Parameters (`cfo_promote_defaults`)

```json
{
  "scope_key": "usqcd-benchmark:nersc-perlmutter:grid",
  "operation_id": "<validated_completed_operation_id>",
  "benchmark_id": "<benchmark_id_from_that_operation>",
  "rationale": "Validated retry eliminates GPU_OOM and improves throughput with all 4 gates passing"
}
```

- **Why free-form `params` overrides are rejected:** `cfo_promote_defaults` has no `params` argument in its tool signature (`MDWFutils/cfo/mcp_server.py`) or REST schema (`PromoteDefaultsRequest` in `MDWFutils/cfo/outpost_api.py`). Any attempt to promote unexecuted parameters, a failed/unvalidated run, or a mismatched `(operation_id, benchmark_id, scope_key)` tuple is blocked at the API/MCP boundary.

---

## Playbook 4: Private-to-AmSC / ILDG 2.0 Redacted Publish Preview *(Slice 3)*

Generate and audit an `amsc-ildg-2.0-preview` public bundle from a private collaboration **Dataset** / **Ensemble** without leaking facility mount paths, Unix usernames, or allocation IDs.

### Step 4.1 — Generate Redacted Bundle & Audit Checklist (`cfo_preview_amsc_publish`)

```json
{
  "dataset_id": "<dataset_id>"
}
```

- **Expected output & redaction guarantees (per [Slice 3 Spec](../cfo/slices/slice-3-amsc-publish-and-ai-docs.md)):**
  - Returns `private_summary`, `public_bundle`, `redacted_fields`, and `ready_to_publish` (`true` when pre-flight checks find at least one passing `ValidationReport`).
  - `public_bundle` emits `schema_standard: "amsc-ildg-2.0-preview"`, `dataset_id`, `domain_scheme`, `pack_schema`, `compatibility_fingerprint`, `domain_metadata`, sanitized `validated_benchmarks`, `provenance_summary` (versions/fingerprints without site paths), and `pre_flight_checks`.
  - **Zero-leakage assertion:** All facility paths (`/global/cfs/...`, `/pscratch/...`, `/lustre/...`), Unix usernames, SLURM/IRI `account` IDs (`m2986`, `lgt104`), and non-public `StorageLocation` entries are stripped from `public_bundle` and enumerated in `redacted_fields`.
  - Equivalent CLI and REST entrypoints: `cfo publish-preview <dataset_id> [--json]` and `GET /api/v1/datasets/{dataset_id}/publish-preview`.
