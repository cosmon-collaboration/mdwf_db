# CFO Prototype (Slices 0–3) Integration Evidence Report

**Status:** Slices 0, 1, 2, and 3 are implemented, Codex `xhigh` audited (every slice audited once, single fix pass each), offline-verified, and stacked in open PRs (`#30` through `#34`).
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
| 5 | [#34](https://github.com/cosmon-collaboration/mdwf_db/pull/34) | `feat/cfo-slice-3-amsc-publish-and-docs` -> `feat/cfo-slice-2-ai-diagnosis` | Slice 3: Redacted AmSC / ILDG 2.0 publish preview split into `amsc_publish.py` (`storage.py` back to 278L), deterministic `schema_export.py` + `docs/ai/`, single seeded 4-act demo app + Spin Compose stack, modular View 5 (`PublishPreview.tsx`, all <= 276L), + all 10 Codex audit fixes + this report |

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

## 3. Mocked vs. Real Boundary Matrix

| Component | Real Implemented Code Path | Mocked / Offline Fixture in Verification | Not Yet Exercised Against Live Infrastructure |
| :--- | :--- | :--- | :--- |
| **DOE IRI v2 Client (`IRISiteClient`, `iri_mapping.py`)** | Real `httpx` client, HAL `_links` origin validation, Bearer auth headers, `Idempotency-Key`, exact IRI v2 compute/filesystem/task routes, retries, secret scrubbing, site `ResourceLimits`. | Tested via in-process ASGI `TestClient(create_mock_iri_app(...))` and `httpx.MockTransport` for Perlmutter and `olcf-frontier-sim`. | Live `https://api.iri.nersc.gov/api/v2/` with real `CFO_GLOBUS_TOKEN_NERSC` (supported via `--live-nersc-readonly`). |
| **Catalog Persistence (`CatalogRepository`)** | Complete `MongoCatalogRepository` (`cfo_*` collections, partial unique assigned `facility_job_id`, `$text` + TTL indexes, `*_at_us` microsecond ordering, atomic `claim_planned_operation`). | Unit/contract/E2E tests run against `InMemoryCatalogRepository` / `FakeCatalogRepository` + simulated BSON ms-truncation test. | Live `mongo:7` Community daemon (`CFO_TEST_MONGO_URL` skipped in 2 integration tests). |
| **CoSMoN Legacy Bridge (`cosmon_bridge.py`)** | Real read-only projection from `DatabaseBackend.list_ensembles()` to `DatasetRecord` without touching legacy `mdwf_db` v1 collections. | Demo uses `_DemoCoSMoNBridge` fixture (`ensemble_id=101`); unit tests use `FakeBackend`. | Live NERSC CoSMoN MongoDB database read. |
| **USQCD Benchmarks, Validation & Diagnosis** | Portable `CanonicalJobSpec` (zero `#SBATCH`/`sbatch`), deterministic 4-class error classifier with valid lattice-divisor `ogeom` reduction, `ValidationEngine` (non-empty numeric check + binding verification), strict 5-invariant `OptimizationEngine` + site `ResourceLimits`. | Synthetic stderr fixtures (`tests/cfo/fixtures/logs/*.log`) and `inject_failure` hook in `mock_iri.py`; synthetic throughput telemetry. | Real Perlmutter/Frontier GPU runs of Grid, QUDA, or WIT; real NERSC stderr logs. |
| **AmSC / ILDG 2.0 Publish (`amsc_publish.py`, `PublishPreview.tsx`)** | Recursive credential/URL/path/root/username/account/audit redaction, validation report ownership gate, View 5 side-by-side preview, MCP `cfo_preview_amsc_publish`, CLI `cfo publish-preview`. | **Offline fixture schema** (`amsc-ildg-2.0-preview`) with zero live AmSC upload or external schema validation. | Live American Science Cloud ingestion endpoint, DOI minting, and multi-TB `BulkTransferSpec` transfer (deferred to Slice 4). |
| **Spin Web Workbench (`web/`, `outpost_api.py`, `deploy/`)** | React 18 + Tailwind + Recharts SPA compiled by Vite into `web/dist/` and served directly from FastAPI (`GET /` + `/assets/*` + `/api/v1/*`) on port 8000. | Verified via `TestClient(build_seeded_demo_app(static_dir=web/dist))` + jsdom Vitest. | Live `docker compose -f deploy/docker-compose.cfo-demo.yml up --build` and NERSC Spin deployment. |

---

## 4. Decision Attribution Ledger

| Decision | Decided By | Notes |
| :--- | :--- | :--- |
| **DOE IRI v2 hard constraint** (no SFAPI / `sbatch`), MCP & AI docs as first-class deliverables, Spin Web Workbench prioritized for LDRD demo, embeddings deferred, NERSC MongoDB Community kept behind `CatalogRepository`, FireWorks comparison | **Wyatt** | Binding direction from meeting notes and approved plans ([architecture-spec.md](architecture-spec.md), [ADR 0004](../adr/0004-doe-iri-facility-api.md)). |
| **Vertical-slice sequencing (Slices 0–3, Slice 4 held)**, offline mock determinism, drop IRI v1 fallback, single seeded demo app, **25% Gemini weekly quota floor**, **~350-line TSX file cap**, accept `Jobs.tsx` at 1589L as logged debt, zero merges, single-pass Codex review per slice, backfilling Slice 2 Codex audit, committing this report under `docs/cfo/` | **Supervisor** | Kept delivery modular, enforced uniform audit coverage across all 4 slices, and protected weekly Gemini quota. |
| **Isolated worktree partitioning & model routing** (`flash` for backend/docs, <= 1 `inherit` Neon XHigh UI agent per slice), verbatim snake_case contracts, splitting `storage.py` (1079L -> 278L) into `amsc_publish.py` (866L), honestly deferring 707 kB JS bundle chunking to Slice 4, `.gitignore` exception for log fixtures | **Coordinator** | Zero merge conflicts during integration and clean separation between storage staging and AmSC redaction. |
| **All four scoped `xhigh` audits (Slices 0, 1, 2, 3):** caught real P1/P2 defects in every single slice — (S0) HAL origin check, redact-before-truncate, BSON `created_at_us` ordering; (S1) per-op run isolation, `CFO_OPERATION_ID`, mandatory `event_id`, root-matched staging, generic FS/ingest errors, atomic mock `Idempotency-Key`, 3-file `Jobs.tsx` split; (S2) 13 defects (empty validation pass, unverified dataset/build bindings, malformed checksums, overflow numeric strings, NaN thresholds, missing `spec.resources` in frontend retry payload, lost retry dataset/build bindings, missing site `ResourceLimits`, benchmark lineage drift, MPI banner false positive, narrow solver NaN regex, UNKNOWN auto-patch inheritance, non-dividing `ogeom` patch); (S3) 10 defects (credential/URL/POSIX-path/audit/top-level redaction, report ownership, safe demo flags, unified Compose demo factory, strict built-SPA E2E gate, runbook accuracy) | **Codex (`gpt-6-astra`, `xhigh`)** | Every defect was reproduced and fixed in one pass with regression tests; zero second review rounds. |

---

## 5. Slice 2 & Slice 3 Audit Verdicts and Final Quota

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

## 6. Candid Assessment: Remaining Weaknesses & Slice 4 Hold

1. **Zero live infrastructure smoke tests executed yet (MongoDB 7, Docker Compose, NERSC IRI v2):**
   - All 383 passing pytest tests and 30 Vitest tests run offline against fakes/mocks. Live `mongo:7` (`CFO_TEST_MONGO_URL`, 2 skipped tests), `docker compose -f deploy/docker-compose.cfo-demo.yml up --build`, and `--live-nersc-readonly` against `https://api.iri.nersc.gov` still require Wyatt's interactive run with live credentials/Docker.
2. **`web/src/views/Jobs.tsx` remains 1,589 lines (and `Overview.tsx` is 742 lines):**
   - Split once into `JobDisplay`, `DatasetCard`, and `PlanReview` and logged as accepted debt; Slices 2 and 3 stayed strictly <= 315 lines per TSX module.
3. **Un-chunked frontend JS bundle (`707.25 kB` minified / `191.24 kB` gzip):**
   - Intentionally deferred to Slice 4 (`manualChunks` for `recharts` / lazy views) to avoid last-minute bundler or test churn.
4. **Heuristic offline AmSC / ILDG 2.0 preview (`amsc-ildg-2.0-preview`):**
   - Redaction strongly covers structured keys, credentials, URLs, configured roots, generic absolute POSIX paths, accounts, and usernames, but free-form prose containing unusual non-keyed secrets still requires human sign-off before live public release.
5. **Compose `frontier-mock-iri` restart persistence:**
   - `mongo` persists via `cfo_demo_mongo_data`, whereas `frontier-mock-iri` keeps mock jobs in memory; restarting `frontier-mock-iri` without resetting `mongo` can cause **Sync** on old already-completed seeded Frontier jobs to return 404 (new plans/submits work cleanly).
6. **Minor skipped cosmetic & legacy warnings:**
   - `docs/ai/usqcd-playbooks.md:3` multi-sentence line (logged and skipped per review rule).
   - Legacy `MDWFutils/cli/commands/update.py:179` emits 1 `DeprecationWarning` for `datetime.utcnow()` (out of scope for CFO).
7. **Slice 4 explicitly held:**
   - Post-review hardening (`BulkTransferSpec`, `submit_chain`, `codegen.py`, JS chunking, live NERSC/Spin polish) is held until Wyatt reviews this prototype.
