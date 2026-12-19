# Slice 3: Private-to-AmSC Publish Preview, AI-Friendly Docs, and Single Seeded 4-Act Demo App

Status: implemented, Codex-audited, and verified (offline and Spin-parity Docker Compose) in open stacked PR #34 (not yet merged to `main`).

## Objective and Reviewer Outcome

Complete the LBL/NERSC reviewer demo package by adding the **Private-to-AmSC / ILDG 2.0 Publish Preview** (proving CFO protects private collaboration data and strips internal facility details on public release), shipping **CI-verified AI-friendly documentation (`docs/ai/`)**, and packaging a **single seeded 4-act demo Workbench app** + Spin-parity Compose stack.

Slice 3 is strictly serialized after [Slice 2](slice-2-ai-benchmark-diagnosis-optimization.md) because it extends the same 6 shared integration files (`outpost_api.py`, `mcp_server.py`, `cli.py`, `web/src/api/types.ts`, `web/src/api/client.ts`, `web/src/plugins/index.ts`) and consumes Slice 2's `BenchmarkRecord` and `ValidationReport`.

When Slice 3 passes its gate:
- View 5 (`PublishPreview.tsx`) and MCP `cfo_preview_amsc_publish` display a side-by-side comparison of a private collaboration dataset record (internal Perlmutter CFS/HPSS paths, usernames, allocation IDs) against its redacted **AmSC / ILDG 2.0 Public Bundle**, with automated leak assertions guaranteeing zero private strings survive redaction.
- `docs/ai/llms.txt`, `docs/ai/tool-schemas.json`, and `docs/ai/usqcd-playbooks.md` are generated and verified fresh in CI.
- **One single seeded Workbench app** serves both the API (`/api/v1/*`) and the built Spin Web Workbench SPA (`web/dist/` at `/`) populated with the complete 4-act demo state, testable offline in under 15 seconds (`tests/cfo/test_e2e_demo.py`) and runnable locally or in Docker Compose (`http://localhost:8000`) with optional `--live-nersc-readonly` Site A status/allocations.

## Prerequisites and Read-First Files

- **Prerequisites:** [Slice 0](slice-0-walking-skeleton.md), [Slice 1](slice-1-cross-facility-jobs-and-cosmon.md), and [Slice 2](slice-2-ai-benchmark-diagnosis-optimization.md) all complete and merged. (No parallel overlap with Slice 2 on shared files.)
- **Read first:**
  - [Agent Playbook](../agent-playbook.md)
  - [Architecture Spec](../architecture-spec.md)
  - [Competitive Positioning](../competitive-positioning.md)
  - Local pitch draft (if present): `docs/proposals/cfo-nersc-pitch.tex`

## File Ownership

| Action | Exact Paths |
| :--- | :--- |
| **Create (Python & Scripts)** | `MDWFutils/cfo/schema_export.py`, `scripts/demo_cfo_cross_facility.py` |
| **Create (Frontend)** | `web/src/views/PublishPreview.tsx`, `web/src/views/PublishPreview.test.tsx` |
| **Create (AI Docs & Deploy)** | `docs/ai/llms.txt`, `docs/ai/tool-schemas.json`, `docs/ai/usqcd-playbooks.md`, `docs/cfo-demo-runbook.md`, `deploy/docker-compose.cfo-demo.yml` |
| **Create (Tests)** | `tests/cfo/test_amsc_publish.py`, `tests/cfo/test_ai_docs_freshness.py`, `tests/cfo/test_e2e_demo.py` |
| **Modify** | `MDWFutils/cfo/storage.py`, `MDWFutils/cfo/outpost_api.py`, `MDWFutils/cfo/mcp_server.py`, `MDWFutils/cfo/cli.py`, `web/src/api/types.ts`, `web/src/api/client.ts`, `web/src/plugins/index.ts` |
| **Forbidden (Do Not Touch)** | `MDWFutils/backends/mongodb.py`, `MDWFutils/templates/`, `docs/proposals/cfo-nersc-pitch.tex` |

---

## Tasks and Atomic Subtasks

### S3.T1 Redacted AmSC / ILDG 2.0 Export, View 5, and MCP Tool

- **S3.T1.1 (`MDWFutils/cfo/storage.py`):**
  - Implement `StorageStagingService.export_amsc_bundle(dataset, operations, benchmarks) -> dict[str, Any]`:
    - Emits `schema_standard: "amsc-ildg-2.0-preview"`, `dataset_id`, `domain_scheme`, `pack_schema`, `compatibility_fingerprint`, `domain_metadata`, `validated_benchmarks` (sanitized), `provenance_summary` (code versions and build fingerprints without site paths), `pre_flight_checks` (verifies at least one passing `ValidationReport` exists), and `redacted_fields: list[str]`.
    - Strips ALL facility filesystem paths (`/global/cfs/...`, `/pscratch/...`, `/lustre/...`), Unix usernames, SLURM/IRI `account` IDs (e.g. `m2986`), and non-public `StorageLocation` entries.
  - *(Note: `BulkTransferSpec` / bulk transfer manifest generation is deferred to Slice 4.)*
- **S3.T1.2 (`MDWFutils/cfo/outpost_api.py`, `MDWFutils/cfo/mcp_server.py`, `MDWFutils/cfo/cli.py`):**
  - Add `GET /api/v1/datasets/{dataset_id}/publish-preview` returning `{"private_summary": ..., "public_bundle": ..., "redacted_fields": ..., "ready_to_publish": bool}`.
  - Add MCP tool `cfo_preview_amsc_publish(dataset_id: str)` logging `EventRecord(source="mcp")`.
  - Add CLI `cfo publish-preview <dataset_id> [--json]`.
- **S3.T1.3 (`web/src/views/PublishPreview.tsx`, `web/src/plugins/index.ts`, `web/src/api/`):**
  - Register `publish` tab plugin in `web/src/plugins/index.ts`.
  - Build View 5 (`PublishPreview.tsx`): dataset selector, pre-flight readiness banner, side-by-side **Private Collaboration Record** (highlighting internal CFS/HPSS paths and allocation codes in amber) vs. **Redacted AmSC / ILDG 2.0 Public Bundle** (highlighting stripped fields and validation badges in green), plus Copy JSON button.

### S3.T2 AI-Friendly Documentation and CI Freshness Gate

- **S3.T2.1 (`MDWFutils/cfo/schema_export.py`):**
  - Export deterministic, sorted JSON combining:
    1. All 8 CFO MCP tool definitions and parameter schemas from `mcp_server.py`.
    2. Registered `WorkflowPack` schemas (`usqcd-benchmark`).
    3. Existing `mdwf_db` CLI command introspection from `MDWFutils/cli/introspect.py`.
  - Provide `cfo schema-export [--out docs/ai/tool-schemas.json]`.
- **S3.T2.2 (`docs/ai/llms.txt`, `docs/ai/tool-schemas.json`, `docs/ai/usqcd-playbooks.md`):**
  - Write concise `docs/ai/llms.txt` indexing CFO abstractions, invariants, CLI/MCP entrypoints, and USQCD workflow packs for external AI agents.
  - Generate `docs/ai/tool-schemas.json` via `schema_export.py`.
  - Write `docs/ai/usqcd-playbooks.md` with exact copy-paste MCP tool call sequences for: (1) Perlmutter vs. Frontier Grid/QUDA benchmark sweep, (2) `GPU_OOM` failure diagnosis and retry, (3) physics validation and run-bound default promotion, and (4) redacted AmSC publish preview.

### S3.T3 Single Seeded 4-Act Demo App, Spin Compose Stack, and Runbook

- **S3.T3.1 (`scripts/demo_cfo_cross_facility.py`, One Seeded Workbench App):**
  - Implement reusable `seed_demo_state(repo, registry, orchestrator, optimizer, mcp_server)` and `build_seeded_demo_app(*, mongo_url=None, live_nersc_readonly=False, static_dir=...) -> FastAPI` so **every mode (CLI `--serve`, Docker Compose, and `test_e2e_demo.py`) serves the exact same single seeded Workbench FastAPI + built `web/dist` app**, never disconnected instances.
  - Seed idempotently across all 4 demo acts:
    - **Act 1 (Cross-Facility Visibility):** Perlmutter + Frontier status, allocations, and read-only CoSMoN ensemble projection (live `api.iri.nersc.gov/api/v2/` status/account when `--live-nersc-readonly` + `CFO_GLOBUS_TOKEN_NERSC` are set).
    - **Act 2 (IRI v2 Orchestration):** Dual-site USQCD Grid/QUDA benchmarks via IRI v2 (`Idempotency-Key` replay demonstrated, zero `sbatch`), ingesting `.cfo_spool/` metrics over HTTPS `POST /api/v1/ingest/events`.
    - **Act 3 (AI Self-Correction & Optimization):** `GPU_OOM` failing benchmark -> MCP `cfo_diagnose_and_propose` diagnoses trace + emits patched retry -> retry succeeds, passes `ValidationEngine`, improves `GFLOP/s`, and promotes that exact validated run's parameters to versioned defaults.
    - **Act 4 (Private-to-AmSC Publish Preview):** Generates redacted AmSC/ILDG 2.0 public bundle proving zero internal path/account leakage.
  - CLI modes: `--offline --serve` (runs single seeded app in-memory on `http://localhost:8000`), `--mongo-url <url> --seed-only` (idempotently seeds MongoDB once for Compose), and `--live-nersc-readonly --serve`.
- **S3.T3.2 (`deploy/docker-compose.cfo-demo.yml`, `docs/cfo-demo-runbook.md`):**
  - Compose services: `mongo` (`mongo:7` Community Edition), `frontier-mock-iri` (runs `mock_iri.py` via `uvicorn`), and **one** `workbench` service (built from `deploy/Dockerfile.workbench`) that runs `scripts/demo_cfo_cross_facility.py --mongo-url ... --seed-only` idempotently on startup and serves that single seeded FastAPI + built `web/dist` app on `http://localhost:8000`.
  - Write `docs/cfo-demo-runbook.md`: 5-minute click-by-click walkthrough for LBL/NERSC LDRD reviewers plus talking points grounded in [competitive-positioning.md](../competitive-positioning.md).

### S3.T4 Unattended Offline Integration, Redaction, Freshness, and Built-App Gate

1. `tests/cfo/test_amsc_publish.py`: seeds dataset with synthetic private paths (`/global/cfs/cdirs/m2986/cosmon/secret_user`), allocation `m2986`, and private notes; asserts `export_amsc_bundle` JSON contains **zero** occurrences of `/global/cfs`, `m2986`, or `secret_user`, and lists all redacted paths in `redacted_fields`.
2. `tests/cfo/test_ai_docs_freshness.py`: runs `schema_export.build_schema_bundle()` and asserts byte-for-byte equality with `docs/ai/tool-schemas.json`.
3. `tests/cfo/test_e2e_demo.py`: calls `build_seeded_demo_app(static_dir=REPO_ROOT / "web" / "dist")` once in-process (<15 seconds), mounts `TestClient` against that **single seeded app**, and verifies:
   - `GET /` returns HTTP `200` built `web/dist/index.html` and every referenced `/assets/*` JS/CSS bundle returns HTTP `200`.
   - All seeded endpoints (`/api/v1/sites`, `/api/v1/datasets`, `/api/v1/operations`, `/api/v1/benchmarks`, `/api/v1/events`, `/api/v1/datasets/{id}/publish-preview`) return rich, coherent cross-act data from that exact single app (including promoted defaults tied to the validated retry run and zero leaked private paths).
4. `web/src/views/PublishPreview.test.tsx`: Vitest test verifying side-by-side private vs. redacted bundle cards and pre-flight badges render cleanly.

---

## Verification Gate (Complete Early-January Prototype Readiness)

```bash
.venv/bin/ruff check MDWFutils tests
npm --prefix web run typecheck
npm --prefix web test -- --run
npm --prefix web run build
PYTHONPYCACHEPREFIX=/tmp/mdwf_pyc .venv/bin/pytest -q
PYTHONPYCACHEPREFIX=/tmp/mdwf_pyc .venv/bin/pytest tests/test_architecture_boundaries.py tests/cfo/test_built_workbench.py tests/cfo/test_e2e_demo.py -q
```

## Live Facility Handoff (Wyatt Interactive Check: Optional, Never Blocks Agents)

```bash
# Single seeded hybrid demo with live NERSC IRI v2 status/allocations:
export CFO_GLOBUS_TOKEN_NERSC="<live-token>"
.venv/bin/python scripts/demo_cfo_cross_facility.py --live-nersc-readonly --serve

# Spin-parity Compose verification:
docker compose -f deploy/docker-compose.cfo-demo.yml up --build
```
