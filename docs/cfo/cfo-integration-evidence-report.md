# CFO Prototype (Slices 0–3) Integration Evidence Report

**Status:** Slices 0, 1, 2, and 3 are implemented, Codex `xhigh` audited (every slice audited once, single fix pass each), offline-verified, Spin-parity Docker Compose verified (`127.0.0.1:8137`, live `mongo:7` + `frontier-mock-iri`), and stacked in open PRs (`#30` through `#34`).
**No PRs have been merged.**
**Slice 4** (post-review hardening, multi-TB transfer, codegen, and JS bundle splitting) is explicitly **held** pending Wyatt's read of this prototype.

---

## 1. Stacked PR Merge Order (Zero Merges Performed)

Merge strictly bottom-up into `main` (re-targeting each child PR's base branch to `main` after its parent merges):

| Order | PR | Branch -> Base | Scope |
| :---: | :--- | :--- | :--- |
| 1 | [#30](https://github.com/cosmon-collaboration/mdwf_db/pull/30) | `docs/cfo-vertical-slice-specs` -> `main` | CFO architecture spec, IRI v2 dossier, ADR 0004, FireWorks/alternatives comparison, Slices 0–4 specs, additive `AGENTS.md` / `GLOSSARY.md` updates |
| 2 | [#31](https://github.com/cosmon-collaboration/mdwf_db/pull/31) | `feat/cfo-slice-0-walking-skeleton` -> `docs/cfo-vertical-slice-specs` | Slice 0 Walking Skeleton: IRI v2 status/account client, `MongoCatalogRepository` (+ exact `created_at_us` BSON ordering fix), `cfo` CLI, MCP `cfo_list_sites`, View 1 (`Overview.tsx`), Spin Dockerfile |
| 3 | [#32](https://github.com/cosmon-collaboration/mdwf_db/pull/32) | `feat/cfo-slice-1-cross-facility-jobs` -> `feat/cfo-slice-0-walking-skeleton` | Slice 1: IRI v2 compute/filesystem/task lifecycle, `JobOrchestrator`, 4 MiB root-contained staging, Outpost HTTPS ingest, CoSMoN read-only bridge, `USQCDBenchmarkPack`, View 2 (`Jobs.tsx` + 3 split modules), + all 7 Codex fixes |
| 4 | [#33](https://github.com/cosmon-collaboration/mdwf_db/pull/33) | `feat/cfo-slice-2-ai-diagnosis` -> `feat/cfo-slice-1-cross-facility-jobs` | Slice 2: `ValidationEngine`, deterministic 4-class `LogDiagnosisEngine` + 4 USQCD log fixtures, `OptimizationEngine` with site `ResourceLimits` + strict 5-invariant run-bound promotion, MCP diagnosis/promotion tools, modular Views 3–4 (`Benchmarks.tsx`, `AIDiagnosis.tsx`, all <= 315L), + all 13 Codex audit fixes |
| 5 | [#34](https://github.com/cosmon-collaboration/mdwf_db/pull/34) | `feat/cfo-slice-3-amsc-publish-and-docs` -> `feat/cfo-slice-2-ai-diagnosis` | Slice 3: Redacted AmSC / ILDG 2.0 publish preview split into `amsc_publish.py` (`storage.py` back to 278L), deterministic `schema_export.py` + `docs/ai/`, single seeded 4-act demo app + Spin Compose stack, modular View 5 (`PublishPreview.tsx`, all <= 276L), + all 10 Codex audit fixes + Compose/timing evidence, runbook recovery note, and freeze-time slice status headers |

---

## 2. Exact Verification Commands & Observed Counts (Final Tip of PR #34)

Every command below ran cleanly against the final rebased tip of `feat/cfo-slice-3-amsc-publish-and-docs` with **zero live network calls** and **zero live MongoDB dependency**:

| Command | Observed Output / Exact Counts | Exit Code |
| :--- | :--- | :---: |
| `.venv/bin/ruff check MDWFutils tests scripts/demo_cfo_cross_facility.py` | `All checks passed!` (`0` errors) | `0` |
| `npm --prefix web run typecheck` | `tsc --noEmit` (`0` errors) | `0` |
| `npm --prefix web test -- --run` | `5 passed (5)` test files, **`30 passed (30)`** tests (`Overview`: 7, `Jobs`: 11, `Benchmarks`: 5, `AIDiagnosis`: 3, `PublishPreview`: 4) in 1.45s | `0` |
| `npm --prefix web run build` | **`461` modules transformed** -> `web/dist/index.html` (0.68 kB), `index-mpCAG7m4.css` (32.39 kB), `index-BreZjLJX.js` (707.25 kB / 191.24 kB gzip) in 1.71s | `0` |
| `PYTHONPYCACHEPREFIX=/tmp/mdwf_pyc .venv/bin/pytest -q` | **`383 passed, 2 skipped`**, 1 legacy warning (`update.py:179`) in 6.03s. Skipped strictly the 2 live `CFO_TEST_MONGO_URL` integration tests (`test_catalog_contract.py:330`, `test_walking_skeleton.py:344`). | `0` |
| `PYTHONPYCACHEPREFIX=/tmp/mdwf_pyc .venv/bin/pytest tests/test_architecture_boundaries.py tests/cfo/test_built_workbench.py tests/cfo/test_e2e_demo.py -q` | **`22 passed`** in 1.64s (14 architecture boundary & doc-link checks + 2 built `web/dist` serving checks + 6 single-seeded 4-act demo & flag guardrail tests) | `0` |
| `.venv/bin/cfo doctor --site nersc-perlmutter --offline-mock` | `[PASS]` on `site_config`, `auth_env`, `iri_status`, `iri_account`; `catalog_ping` skipped (`CFO_MONGO_URL` unset) | `0` |
| `.venv/bin/python scripts/demo_cfo_cross_facility.py --offline --seed-only` | `already_seeded: false`, `dataset_id: "ds-cosmon-d200"`, `defaults_version: 1`, `ready_to_publish: true` | `0` |

---

## 3. Spin-Parity Docker Compose Verification & 4-Act Demo Rehearsal Timings

### Spin & Compose Build Evidence (`deploy/docker-compose.cfo-demo.yml`)

Built and exercised the full 3-service Compose stack (`mongo:7`, `frontier-mock-iri`, and `workbench`) offline on this host with **zero changes to `deploy/docker-compose.cfo-demo.yml`**, **zero `sudo`**, **`CFO_GLOBUS_TOKEN_NERSC` unset/empty**, and **`CFO_TEST_MONGO_URL` unset**:

- **Port isolation:** Mapped `workbench` strictly to **`127.0.0.1:8137:8000`** using a temporary untracked Compose override (`ports: !override ["127.0.0.1:8137:8000"]`) under project `-p cfo-demo-verify`. Host port `127.0.0.1:8000` (live Qwen endpoint for Slurm job 3396) remained completely untouched before, during, and after the run.
- **Build & readiness (`up -d --build --wait`, Docker 29.6.2 / Compose v5.2.0):**
  - `mongo:7` pulled in `6.7s` -> `cfo-demo-verify-mongo-1` **healthy (`6.4s`)**.
  - Multi-stage `deploy/Dockerfile.workbench` (`node:20-slim` Vite build + `python:3.12-slim` runtime) built both `workbench` and `frontier-mock-iri` images in **`14.4s`**.
  - `cfo-demo-verify-frontier-mock-iri-1` **healthy (`6.4s`, internal `8101/tcp`)**; `cfo-demo-verify-workbench-1` seeded live `mongo:7` and became **healthy (`11.3s`, `127.0.0.1:8137->8000/tcp`)**.
  - Total cold pull + multi-stage image build + live MongoDB seed + health readiness: **`33s`**.
- **Non-root Spin runtime verified:** `docker compose ... exec -T workbench id` returned `uid=10001(cfo) gid=10001(cfo) groups=10001(cfo)`.
- **Clean teardown verified:** `docker compose -p cfo-demo-verify ... down -v` removed all 3 containers, volume `cfo-demo-verify_cfo_demo_mongo_data`, and network `cfo-demo-verify_default` (`ps -a` empty); `ss -tln` confirmed `127.0.0.1:8000` undisturbed and `8137` released.

### 4-Act Demo Rehearsal Wall-Clock Timings (vs. 5-Minute / `300s` Target)

Measured end-to-end across all four acts against **both** the live Compose stack (`http://127.0.0.1:8137`, real `mongo:7` + cross-container HTTP `frontier-mock-iri:8101`) and the standalone cold offline single-app (`build_seeded_demo_app(static_dir=Path("web/dist"))` + `TestClient`, `InMemoryCatalogRepository`):

| Rehearsal Stage | Live Compose (`127.0.0.1:8137`, `mongo:7`) | Standalone Offline (`TestClient`, `memory`) | Verified Assertions |
| :--- | :---: | :---: | :--- |
| **Cold Boot / Seed** | `33.0s` *(pull+build+seed+healthy)* | `0.1821s` | Container startup + 4-act seed (`ds-cosmon-d200`, 4 seeded ops, `cfo_defaults` v1) |
| **Built SPA Serving (`GET /` + `/assets/*`)** | `0.0152s` | `0.0078s` | `GET /` HTTP 200 (`<div id="root">`), `index-BreZjLJX.js` (707,246 B) & `index-mpCAG7m4.css` (32,385 B) HTTP 200 |
| **Act 1 — Cross-Facility Visibility & CoSMoN Bridge** | `0.0281s` | `0.0154s` | `GET /api/v1/health` (`backend: "mongodb"` in Compose), dual-site `nersc-perlmutter` + `olcf-frontier-sim` both `up`, datasets `cosmon-ens-101` + `ds-cosmon-d200` |
| **Act 2 — IRI v2 Orchestration, HITL Guardrail & Frontier Sync** | `0.0313s` | `0.0271s` | Plan on `olcf-frontier-sim`, `confirm=false` rejected HTTP 400, `confirm=true` submitted `frontier-00002` over HTTP to `frontier-mock-iri:8101`, synced `COMPLETED` + `validation.passed=true` |
| **Act 3 — Live `GPU_OOM` -> `$text` Diagnose -> Retry -> Validate -> Compare -> Promote v2** | `0.0946s` *(slowest act)* | `0.0499s` *(slowest act)* | Injected `GPU_OOM` -> `FAILED`, diagnosed `GPU_OOM` + 1 historical `$text` match in live `mongo:7`, inherited `dataset_id`/`build_id`, retried & validated `COMPLETED`, 5 benchmark rows, promoted `cfo_defaults` v2 |
| **Act 4 — Private-to-AmSC / ILDG 2.0 Redacted Publish Preview** | `0.0091s` | `0.0030s` | `ready_to_publish: true`, 26 redacted field entries, 5 validated benchmarks included, 0 private paths/accounts/usernames leaked |
| **Total 4-Act Rehearsal (SPA + Acts 1–4)** | **`0.2493s`** | **`0.1044s`** | **PASS vs. 5-minute (`300s`) target** (`~33.25s` including cold Docker build/seed; `0.2865s` offline incl. cold seed) |

**Timing verdict against 5-minute (`300s`) target:** Both modes pass with >99.9% margin on live SPA/API execution (`0.25s` Compose / `0.10s` offline), leaving virtually the entire 5-minute demo budget for live narration and UI clicks (and ~267s of headroom even from a cold Docker image build). **Act 3** (`0.0946s` Compose / `0.0499s` offline) is the slowest act because it executes two IRI staging/submit/sync cycles (`GPU_OOM` failure + patched retry), a live MongoDB `$text` search, benchmark comparison, and versioned `cfo_defaults` promotion.

---

## 4. Mocked vs. Real Boundary Matrix

| Component | Real Implemented Code Path | Mocked / Offline Fixture in Verification | Not Yet Exercised Against Live Infrastructure |
| :--- | :--- | :--- | :--- |
| **DOE IRI v2 Client (`IRISiteClient`, `iri_mapping.py`)** | Real `httpx` client, HAL `_links` origin validation, Bearer auth headers, `Idempotency-Key`, exact IRI v2 compute/filesystem/task routes, retries, secret scrubbing, site `ResourceLimits`. | Tested via in-process ASGI `TestClient(create_mock_iri_app(...))`, `httpx.MockTransport`, and real cross-container HTTP to `frontier-mock-iri:8101` in Compose. | Live `https://api.iri.nersc.gov/api/v2/` with real `CFO_GLOBUS_TOKEN_NERSC` (supported via `--live-nersc-readonly`). |
| **Catalog Persistence (`CatalogRepository`)** | Complete `MongoCatalogRepository` (`cfo_*` collections, partial unique assigned `facility_job_id`, `$text` + TTL indexes, `*_at_us` microsecond ordering, atomic `claim_planned_operation`). **Live-verified end-to-end against `mongo:7` inside Compose** (`backend: "mongodb"`, `$text` diagnosis, v1 -> v2 promotion). | Unit/contract/E2E pytest runs execute against `InMemoryCatalogRepository` / `FakeCatalogRepository` + simulated BSON ms-truncation test. | Dedicated pytest `CFO_TEST_MONGO_URL` live contract run (2 integration tests kept skipped for Wyatt). |
| **CoSMoN Legacy Bridge (`cosmon_bridge.py`)** | Real read-only projection from `DatabaseBackend.list_ensembles()` to `DatasetRecord` without touching legacy `mdwf_db` v1 collections. | Demo uses `_DemoCoSMoNBridge` fixture (`ensemble_id=101`); unit tests use `FakeBackend`. | Live NERSC CoSMoN MongoDB database read. |
| **USQCD Benchmarks, Validation & Diagnosis** | Portable `CanonicalJobSpec` (zero `#SBATCH`/`sbatch`), deterministic 4-class error classifier with valid lattice-divisor `ogeom` reduction, `ValidationEngine` (non-empty numeric check + binding verification), strict 5-invariant `OptimizationEngine` + site `ResourceLimits`. | Synthetic stderr fixtures (`tests/cfo/fixtures/logs/*.log`) and `inject_failure` hook in `mock_iri.py`; synthetic throughput telemetry. | Real Perlmutter/Frontier GPU runs of Grid, QUDA, or WIT; real NERSC stderr logs. |
| **AmSC / ILDG 2.0 Publish (`amsc_publish.py`, `PublishPreview.tsx`)** | Recursive credential/URL/path/root/username/account/audit redaction, validation report ownership gate, View 5 side-by-side preview, MCP `cfo_preview_amsc_publish`, CLI `cfo publish-preview`. | **Offline fixture schema** (`amsc-ildg-2.0-preview`) with zero live AmSC upload or external schema validation. | Live American Science Cloud ingestion endpoint, DOI minting, and multi-TB `BulkTransferSpec` transfer (deferred to Slice 4). |
| **Spin Web Workbench (`web/`, `outpost_api.py`, `deploy/`)** | React 18 + Tailwind + Recharts SPA compiled by Vite into `web/dist/` and served directly from FastAPI (`GET /` + `/assets/*` + `/api/v1/*`). **Live-verified via `deploy/Dockerfile.workbench` + `deploy/docker-compose.cfo-demo.yml`** (`uid=10001(cfo)`, `127.0.0.1:8137`, all 4 acts passed and torn down cleanly). | Also verified via `TestClient(build_seeded_demo_app(static_dir=web/dist))` + jsdom Vitest. | Deployment onto NERSC Spin cluster (Rancher/Kubernetes ingress & Spin secrets). |

---

## 5. Decision Attribution Ledger

| Decision | Decided By | Notes |
| :--- | :--- | :--- |
| **DOE IRI v2 hard constraint** (no SFAPI / `sbatch`), MCP & AI docs as first-class deliverables, Spin Web Workbench prioritized for LDRD demo, embeddings deferred, NERSC MongoDB Community kept behind `CatalogRepository`, FireWorks comparison | **Wyatt** | Binding direction from meeting notes and approved plans ([architecture-spec.md](architecture-spec.md), [ADR 0004](../adr/0004-doe-iri-facility-api.md)). |
| **Vertical-slice sequencing (Slices 0–3, Slice 4 held)**, offline mock determinism, drop IRI v1 fallback, single seeded demo app, **25% Gemini weekly quota floor**, **~350-line TSX file cap**, accept `Jobs.tsx` at 1589L as logged debt, zero merges, single-pass Codex review per slice, backfilling Slice 2 Codex audit, committing this report under `docs/cfo/` | **Supervisor** | Kept delivery modular, enforced uniform audit coverage across all 4 slices, and protected weekly Gemini quota. |
| **Isolated worktree partitioning & model routing** (`flash` for backend/docs, <= 1 `inherit` Neon XHigh UI agent per slice), verbatim snake_case contracts, splitting `storage.py` (1079L -> 278L) into `amsc_publish.py` (866L), honestly deferring 707 kB JS bundle chunking to Slice 4, `.gitignore` exception for log fixtures | **Coordinator** | Zero merge conflicts during integration and clean separation between storage staging and AmSC redaction. |
| **All four scoped `xhigh` audits (Slices 0, 1, 2, 3):** caught real P1/P2 defects in every single slice — (S0) HAL origin check, redact-before-truncate, BSON `created_at_us` ordering; (S1) per-op run isolation, `CFO_OPERATION_ID`, mandatory `event_id`, root-matched staging, generic FS/ingest errors, atomic mock `Idempotency-Key`, 3-file `Jobs.tsx` split; (S2) 13 defects (empty validation pass, unverified dataset/build bindings, malformed checksums, overflow numeric strings, NaN thresholds, missing `spec.resources` in frontend retry payload, lost retry dataset/build bindings, missing site `ResourceLimits`, benchmark lineage drift, MPI banner false positive, narrow solver NaN regex, UNKNOWN auto-patch inheritance, non-dividing `ogeom` patch); (S3) 10 defects (credential/URL/POSIX-path/audit/top-level redaction, report ownership, safe demo flags, unified Compose demo factory, strict built-SPA E2E gate, runbook accuracy) | **Codex (`gpt-6-astra`, `xhigh`)** | Every defect was reproduced and fixed in one pass with regression tests; zero second review rounds. |

---

## 6. Slice 2 & Slice 3 Audit Verdicts and Final Quota

- **Live refreshed quota (`wbot model status --refresh --json`, `from_cache: false`):** `antigravity` `gemini-weekly` **45.0% remaining** (55.0% used, resets `2026-12-20 23:54 UTC`, well above 25% floor); `gemini-5h` **98.0% remaining**; `3p-weekly` / `3p-5h` **100.0% remaining**.
- **Slice 2 Codex `xhigh` audit (`gpt-6-astra`, read-only, commit `393a42f` -> fixed in `7f8b845` on PR #33):**
  - **13 defects found (4 P1, 9 P2) — all 13 fixed in one pass:**
    - *Validation (`validation.py`):* `[P1]` reject empty/zero-metric result sets; `[P1]` verify dataset/build ID bindings and auto-resolve from repo; `[P2]` reject malformed `artifact_checksums` types; `[P2]` reject overflow numeric strings (`"1e309"`) and non-numeric metric strings; `[P2]` reject NaN/out-of-range HMC thresholds.
    - *Retry & promotion (`DiagnosisCard.tsx`, `optimizer.py`, `site.py`, `cfo-sites.example.yaml`):* `[P1]` include `spec.resources` (`nodes`, `gpus_per_node`, `walltime_minutes`, `queue_or_qos`, `account`) and `lattice_volume` in frontend `extractBaselineParams`; `[P1]` inherit `dataset_id`/`build_id` from `base_operation_id` in `propose_optimization`; `[P2]` add `SiteProfile.resource_limits` (`ResourceLimits`) enforced in `propose_optimization` and walltime diagnosis; `[P2]` enforce `COMPLETED` + `validation.operation_id` binding in `compare_benchmarks`.
    - *Diagnosis (`log_diagnosis.py`):* `[P2]` require error context on MPI/OFI/MPICH regex so startup banners don't false-positive; `[P2]` widen solver NaN regex (`residual[^\n]*\bNaN\b`); `[P2]` stop `UNKNOWN` diagnoses from searching generic boilerplate summaries or auto-adopting unrelated historical patches; `[P2]` pick valid lattice-dividing `ogeom` divisors (`_reduce_ogeom_safely`).
  - **Cosmetic / style:** 0 logged / 0 skipped.
- **Slice 3 Codex `xhigh` audit (`gpt-6-astra`, read-only -> fixed on PR #34):**
  - **10 defects found (5 P1, 5 P2) — all 10 fixed in one pass** (credential/URL/POSIX-path/audit/top-level redaction, report ownership gate, safe demo CLI flag conflicts, unified Compose demo app wired to `frontier-mock-iri`, strict built-SPA E2E gate, runbook build prerequisite & Sync path wording).
  - **Cosmetic / style (1 logged and skipped per rule):** `docs/ai/usqcd-playbooks.md:3` puts multiple complete sentences on one physical line.
- **Structural calls resolved:**
  - `MDWFutils/cfo/storage.py` split cleanly along its natural seam into `MDWFutils/cfo/storage.py` (**278 lines**, storage/staging/path-containment) and `MDWFutils/cfo/amsc_publish.py` (**866 lines**, AmSC redaction & publish preview).
  - **707.25 kB JS bundle (`191.24 kB` gzip):** Explicitly **deferred to Slice 4** rather than making a rushed bundler/lazy-route change right before Wyatt's review.

---

## 7. Candid Assessment: Remaining Weaknesses & Slice 4 Hold

1. **Remaining live infrastructure checks reserved for Wyatt (NERSC IRI v2, `CFO_TEST_MONGO_URL` pytest contract tests, NERSC Spin cluster):**
   - Docker Compose (`mongo:7` + `frontier-mock-iri` + non-root `uid=10001(cfo)` `workbench` serving built `web/dist`) has now been built, exercised end-to-end across all 4 acts on `127.0.0.1:8137`, and cleanly torn down (`Section 3`).
   - Still awaiting Wyatt with live credentials: `--live-nersc-readonly` against `https://api.iri.nersc.gov`, the 2 skipped `CFO_TEST_MONGO_URL` pytest integration tests, and deployment onto the NERSC Spin Rancher cluster.
2. **`web/src/views/Jobs.tsx` remains 1,589 lines (and `Overview.tsx` is 742 lines):**
   - Split once into `JobDisplay`, `DatasetCard`, and `PlanReview` and logged as accepted debt; Slices 2 and 3 stayed strictly <= 315 lines per TSX module.
3. **Un-chunked frontend JS bundle (`707.25 kB` minified / `191.24 kB` gzip):**
   - Intentionally deferred to Slice 4 (`manualChunks` for `recharts` / lazy views) to avoid last-minute bundler or test churn.
4. **Heuristic offline AmSC / ILDG 2.0 preview (`amsc-ildg-2.0-preview`):**
   - Redaction strongly covers structured keys, credentials, URLs, configured roots, generic absolute POSIX paths, accounts, and usernames, but free-form prose containing unusual non-keyed secrets still requires human sign-off before live public release.
5. **Compose `frontier-mock-iri` restart persistence (mitigated in [cfo-demo-runbook.md](../cfo-demo-runbook.md)):**
   - `mongo` persists via `cfo_demo_mongo_data`, whereas `frontier-mock-iri` keeps mock jobs in memory; restarting `frontier-mock-iri` without resetting `mongo` causes **Sync** on old already-completed seeded Frontier jobs to return 404. The runbook documents the explicit reset rule (`docker compose -f deploy/docker-compose.cfo-demo.yml down -v && docker compose -f deploy/docker-compose.cfo-demo.yml up --build`).
6. **Minor skipped cosmetic & legacy warnings:**
   - `docs/ai/usqcd-playbooks.md:3` multi-sentence line (logged and skipped per review rule).
   - Legacy `MDWFutils/cli/commands/update.py:179` emits 1 `DeprecationWarning` for `datetime.utcnow()` (out of scope for CFO).
7. **Slice 4 explicitly held:**
   - Post-review hardening (`BulkTransferSpec`, `submit_chain`, `codegen.py`, JS chunking, live NERSC/Spin polish) is held until Wyatt reviews this prototype.
