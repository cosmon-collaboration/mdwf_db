# Slice 4: Post-Review Hardening and LDRD Intent Package

Status: held pending Wyatt's early-January prototype review, targeting the 2027-02-01 LDRD intent deadline *(designed, not yet implemented)*.

## Objective

Incorporate technical feedback from Pengfei's early-January review and January USQCD stakeholder discussions (coordinated externally by Andre, Dimitra, and Bigeng), close the remaining deferred prototype capabilities (`codegen.py`, HMC IRI trajectory chaining, declarative bulk transfer manifests), and validate live Perlmutter IRI v2 compute execution ahead of the 2027-02-01 LDRD intent declaration.

## Prerequisites and Read-First Files

- **Prerequisites:** [Slice 3](slice-3-amsc-publish-and-ai-docs.md) complete + early-January Pengfei review decisions captured.
- **Read first:**
  - [Agent Playbook](../agent-playbook.md)
  - [Competitive Positioning](../competitive-positioning.md)
  - [DOE IRI Facility API Dossier](../iri-api-dossier.md)

---

## Tasks and Subtasks

### S4.T1 Apply NERSC MongoDB Community and IRI v2 Operational Feedback

- **S4.T1.1 (`MDWFutils/backends/mongo_catalog.py`, `deploy/`):**
  - Tune MongoDB Community connection pool sizes, index budgets, and `cfo_log_entries` TTL retention per Pengfei's review.
  - Expand `LogDiagnosisEngine` error classes only where real scrubbed Perlmutter failure logs justify them.
  - Validate Spin deployment manifest (non-root container, readiness/liveness probes on `/api/v1/health`, externalized secret injection via Spin secrets).
- **S4.T1.2 (`MDWFutils/cfo/iri_mapping.py`, `MDWFutils/cfo/site.py`):**
  - Lock NERSC `api.iri.nersc.gov` IRI v2 route defaults, HAL `_links` behavior, and polling backoff cadence based on live NERSC feedback and `cfo doctor --dump-redacted-schema` captures.
  - Add captured redacted NERSC JSON fixtures into `tests/cfo/fixtures/iri/` so offline unit tests continuously guard against regressions against real NERSC response shapes.

### S4.T2 Agentic Codegen CLI and Offline Pack Verifier

- **S4.T2.1 (`MDWFutils/cfo/codegen.py`):**
  - Implement schema-driven scaffolding and offline verification (`cfo scaffold --kind grid_app|pack|parser`, `cfo verify-pack <path>`) so AI coding agents can generate new USQCD Grid `Nf2p1p1` drivers, `WorkflowPack` subclasses, or measurement parsers and verify them against `CanonicalJobSpec`, `StorageStagingService`, and unit test harnesses offline before touching a facility.
- **S4.T2.2 (`tests/cfo/test_codegen.py`):**
  - Offline unit tests generating each scaffold into `tmp_path` and running `verify-pack` + AST boundary checks (`shell=False`, zero DB driver imports, zero `sbatch`).

### S4.T3 CoSMoN HMC Workflow Chaining and Bulk Transfer Manifests

- **S4.T3.1 (`MDWFutils/cfo/orchestrator.py`, `MDWFutils/cfo/packs/usqcd_hmc.py`):**
  - Add `JobOrchestrator.submit_chain(...)` for ordered multi-trajectory HMC job chaining without `sbatch --dependency`.
  - Wrap existing `MDWFutils/jobs/` parameter schemas into `WorkflowPack` (`pack_name = "usqcd-hmc"`) emitting `.cfo_spool/` events and zero `mdwf_db update` calls.
  - Keep existing `mdwf_db` CLI templates intact until Wyatt explicitly signs off cutover on live CoSMoN ensembles.
- **S4.T3.2 (`MDWFutils/cfo/storage.py`):**
  - Add declarative `BulkTransferSpec` and `StorageStagingService.build_bulk_transfer_manifest(...)` for Globus Transfer / HPSS tape archival manifests (zero `rsync`).
- **S4.T3.3 (`tests/cfo/test_usqcd_hmc_pack.py`):**
  - Offline tests verifying multi-trajectory HMC chaining across mock IRI v2 with idempotent trajectory continuation and `CompatibilityFingerprint` enforcement.

### S4.T4 Live Perlmutter IRI v2 Compute Verification and LDRD Intent Freeze

- **S4.T4.1 (Wyatt Interactive Live Run):**
  - With Wyatt present and active on Perlmutter, submit one real short Grid/QUDA benchmark job through `cfo plan` -> Web Workbench Approve -> `POST https://api.iri.nersc.gov/api/v2/compute/job/{resource_id}`, verify `.cfo_spool/` ingestion, and record real Perlmutter `GFLOP/s` metrics in the catalog.
- **S4.T4.2 (`docs/cfo/competitive-positioning.md`, `docs/proposals/cfo-nersc-pitch.tex`):**
  - Fold verified January USQCD engagement updates (from Andre, Dimitra, and Bigeng) and live Perlmutter benchmark numbers into the LDRD intent materials ahead of 2027-02-01.

## Optional Post-LDRD Evaluation Gate (Vector Search)

Vector embeddings remain deferred until `cfo_log_entries` accumulates >500 real heterogeneous failure logs across multiple USQCD codebases and lexical/taxonomy recall drops below 85% on held-out traces *(inference; threshold tunable from real logs)*. If triggered later, add an optional vector retrieval strategy behind `CatalogRepository.search_logs` with zero API or MCP contract changes.
