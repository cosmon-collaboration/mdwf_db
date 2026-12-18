# Cross-Facility Orchestrator (CFO) — 5-Minute Reviewer Demo Runbook

Click-by-click walkthrough for LBL and NERSC LDRD reviewers demonstrating the single seeded **Workbench** (`http://localhost:8000`) across all four acts: cross-facility visibility, DOE IRI v2 orchestration with human-in-the-loop (HITL) approval, AI failure diagnosis and run-bound default promotion, and private-to-AmSC / ILDG 2.0 publication preview.

For domain vocabulary, see [GLOSSARY.md](../GLOSSARY.md). For architecture contracts and differentiation, see [Architecture Spec](cfo/architecture-spec.md) and [Competitive Positioning](cfo/competitive-positioning.md).

## Simulation vs. Live Facility Boundaries

- **Live-capable today:** `MDWFutils` (`mdwf_db`) runs in active production on NERSC Perlmutter for the CoSMoN Collaboration. With `CFO_GLOBUS_TOKEN_NERSC` exported, `--live-nersc-readonly` queries live `https://api.iri.nersc.gov` `/api/v2/` resource status and project allocations for Site A (`nersc-perlmutter`).
- **Offline / simulated in this demo:** Site B (`olcf-frontier-sim`) runs against the in-repo FastAPI mock DOE IRI v2 server (`MDWFutils/cfo/mock_iri.py`) using the identical `IRISiteClient` HTTP code path. The AmSC export (`amsc-ildg-2.0-preview`) is an offline-verifiable redacted preview; multi-TB `BulkTransferSpec` execution and broader USQCD institutional adoption are deferred to Slice 4 *(designed, not yet implemented)*.

---

## Quick Launch (Pick One Mode)

All three launch modes boot the **exact same single seeded Workbench FastAPI app** (`scripts/demo_cfo_cross_facility.py`) serving `/api/v1/*` and the compiled React SPA (`web/dist/`) on `http://localhost:8000`.

### Prerequisite for Local Launch (Options A & B)

Build the static React bundle once before starting Python locally (Option C builds `web/dist/` automatically inside `deploy/Dockerfile.workbench`):

```bash
npm --prefix web ci && npm --prefix web run build
test -f web/dist/index.html && echo "SPA ready"
```

### Option A — Offline Single Seeded App (Zero Credentials, <15s)

```bash
.venv/bin/python scripts/demo_cfo_cross_facility.py --offline --serve
```

### Option B — Live NERSC Read-Only Hybrid Mode

```bash
export CFO_GLOBUS_TOKEN_NERSC="<live-globus-bearer-token>"
.venv/bin/python scripts/demo_cfo_cross_facility.py --live-nersc-readonly --serve
```

### Option C — NERSC Spin-Parity Docker Compose Stack

Runs `mongo:7` (MongoDB Community Edition), `frontier-mock-iri` (`MDWFutils/cfo/mock_iri.py` on port `8101`), and one `workbench` container running `scripts/demo_cfo_cross_facility.py --mongo-url mongodb://mongo:27017/cfo_demo --frontier-iri-url http://frontier-mock-iri:8101 --serve --host 0.0.0.0 --port 8000`:

```bash
docker compose -f deploy/docker-compose.cfo-demo.yml up --build
```

> **Compose Recovery Note (Mock + Mongo Reset Rule):**
> `frontier-mock-iri` holds mock job state in memory while `mongo` persists across restarts in `cfo_demo_mongo_data`.
> If `frontier-mock-iri` restarts without resetting the Mongo volume, clicking **Sync** on an older seeded Frontier job returns HTTP `404` (`Unknown job`).
> Always reset the mock service and the Mongo volume together so catalog operations and mock IRI state stay synchronized:
>
> ```bash
> docker compose -f deploy/docker-compose.cfo-demo.yml down -v && docker compose -f deploy/docker-compose.cfo-demo.yml up --build
> ```

Open **`http://localhost:8000`** in your browser once `uvicorn` reports ready.

---

## 5-Minute Click-by-Click Walkthrough

### Act 1 (0:00–1:00) — Cross-Facility Overview & CoSMoN Bridge

1. Start on the **Overview** tab (`Cross-Facility Overview`, badge `IRI v2`).
2. Point out the **Fleet telemetry summary** and side-by-side facility cards for **NERSC Perlmutter** (`sm_80`) and **OLCF Frontier (Mock IRI v2)** (`gfx90a`), showing live/mock `ResourceStatus` (`up`), **Project allocations** (`m2986` and `lgt104`), and **IRI v2 capabilities**.
3. Switch to **Jobs & IRI** and scroll to **CoSMoN Perlmutter Ensembles** at the bottom to show read-only projection of existing CoSMoN **Ensembles** (`legacy_ensemble_id`, `compatibility_fingerprint`, and multi-tier `StorageLocation` badges) without altering legacy `mdwf_db` workflows.

### Act 2 (1:00–2:15) — DOE IRI v2 Orchestration & HITL Approval

1. Stay in **Jobs & IRI** (`Plan, Approve & Orchestrate`, badge `HITL`).
2. Inspect the **Pending Approval** queue (populated by an agent dry-run `cfo_plan_job` or click **New Dry-Run Plan** -> **Generate Dry-Run Plan** to create one live).
3. Click **Inspect Plan** to open **Job Plan Inspector**:
   - Highlight the scheduler-agnostic `CanonicalJobSpec` (**zero `#SBATCH` or raw `sbatch`**) and deterministic SHA-256 `Idempotency-Key`.
   - Highlight **StagingPlan (IRI v2 Filesystem)** (`benchmark_input.json` and `run_benchmark.sh`, enforced `<= 4 MiB` and root-contained).
4. Click **Approve & Submit** and confirm in the modal. CFO atomically claims `PLANNED -> PENDING`, stages small files over IRI v2 `filesystem`, and submits via IRI v2 `compute` (`POST /api/v1/jobs/submit` with `confirm: true`).
5. Click **Sync** on the queued operation row (`POST /api/v1/jobs/{operation_id}/sync`) to poll IRI v2 status, pull `.cfo_spool/` JSON **Spool Events** via IRI v2 filesystem APIs, and ingest them directly into `CatalogRepository`. Separately, Outpost spoolers can push `.cfo_spool/` events over authenticated HTTPS to `POST /api/v1/ingest/events` (using `CFO_INGEST_TOKEN`, demonstrated by the seeded `outpost_spool_push` event — never compute-node MongoDB sockets).

### Act 3 (2:15–3:45) — AI `GPU_OOM` Diagnosis, Validation Scorecard & Run-Bound Default Promotion

1. Open the **AI Diagnosis** tab (`AI Diagnosis & Validation Studio`, badge `MCP`).
2. In **Operation Selector**, pick the seeded failed `GPU_OOM` **Operation** (`FAILED`):
   - Show the **Log Diagnosis Card** with the highlighted `stderr` excerpt (`CUDA out of memory`), deterministic `GPU_OOM` classification, `$text` historical matches, and bounded patch (`rhs_batch` halved).
   - Click **Create Patched Retry Plan** to stage a fresh `PLANNED` retry (never auto-submitted without approval).
   - Point to **Live MCP & Spool Activity Feed** on the right showing real-time `mcp` tool calls and `spool` ingest events.
3. Select the completed, validated retry **Operation** and point to **Validation Gate Scorecard** confirming all 4 gates pass (`compatibility_fingerprint`, `artifact_checksums`, `hmc_acceptance_and_dh`, `numeric_stability`).
4. Switch to the **Benchmarks** tab (`Cross-Facility Benchmarks`, badge `USQCD`):
   - Compare Perlmutter vs. Frontier `GFLOP/s`, `time_to_solution_s`, and `memory_hwm_gb` across Recharts visualizations and **Ranked Benchmarks**.
   - Select the failed/baseline run as **Baseline** and the validated retry as **Candidate**, then click **Promote to Versioned Defaults**.
   - Explain the **5 run-bound promotion invariants**: CFO copies `benchmark.params_used` verbatim from that exact `COMPLETED` + `ValidationReport.passed=true` run into versioned `cfo_defaults` and rejects any free-form `params` override.

### Act 4 (3:45–4:45) — Private-to-AmSC / ILDG 2.0 Redacted Publish Preview

1. Open the **Publish Preview** tab (`PublishPreview.tsx` / `GET /api/v1/datasets/{dataset_id}/publish-preview`).
2. Select the seeded CoSMoN/USQCD **Dataset** and show the pre-flight validation readiness banner.
3. Walk side-by-side through **Private Collaboration Record** (amber highlights on `/global/cfs/cdirs/m2986/...`, `/pscratch/...`, Unix usernames, and allocation `m2986`) versus **Redacted AmSC / ILDG 2.0 Public Bundle** (`schema_standard: "amsc-ildg-2.0-preview"`, green validation badges).
4. Point to the `redacted_fields` audit list proving **zero internal facility paths, usernames, or account IDs** survive redaction, and click **Copy JSON** (or run `cfo publish-preview <dataset_id> --json`).

### Wrap-Up (4:45–5:00) — Agentic Tooling & Schemas

Reference [llms.txt](ai/llms.txt), [USQCD Playbooks](ai/usqcd-playbooks.md), and `docs/ai/tool-schemas.json` (`cfo schema-export`) showing how external MCP agents consume the exact same guarded contracts.

---

## Reviewer Talking Points (Grounded in [Competitive Positioning](cfo/competitive-positioning.md))

- **Why not FireWorks?** FireWorks (`LaunchPad`) generates site-specific `qlaunch` batch scripts and opens direct MongoDB sockets from compute-node workers (`rlaunch`), which suffer network-drop fizzles and cross-center firewall friction. CFO speaks the standardized **DOE IRI Facility API v2** exclusively, eliminates compute-node DB credentials via lock-free `.cfo_spool/` + HTTPS `POST /api/v1/ingest/events`, isolates `CatalogRepository` so NERSC MongoDB Community can be swapped anytime, and adds an AI diagnosis/validation/optimization loop plus a private-to-AmSC boundary.
- **Why not Parsl, Globus Compute, or Balsam?** Parsl and Globus Compute excel at Python FaaS/dataflow execution, and Balsam excels at single-site intra-allocation node packing; none provide a collaboration domain catalog (`CompatibilityFingerprint`, multi-tier `StorageLocation`), a Spin Web Workbench with HITL approval, or redacted AmSC/ILDG 2.0 publishing. CFO is complementary—a **Workflow Pack** can wrap Balsam, Parsl, or METAQ inside an IRI v2 job when intra-node packing is needed.
- **How does CFO complement AmSC and USQCD without overclaiming?** Today, `MDWFutils` is verified in live production on NERSC Perlmutter for the **CoSMoN Collaboration** (Mobius DWF ensembles, Grid/QUDA/WIT workflows, and HPSS archival). CFO builds on that live seed with technical compatibility for USQCD codes (`grid`, `quda`, `wit`), DOE IRI v2 orchestration, and an ILDG 2.0-aligned AmSC on-ramp (`amsc-ildg-2.0-preview`), while formal broader USQCD institutional adoption is scheduled for post-January review with collaborators.
