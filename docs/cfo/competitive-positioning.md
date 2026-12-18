# Competitive Positioning: CFO vs. FireWorks and DOE HPC Workflow Systems

Status: living pitch and architectural differentiation reference.

Roughly 400 scientific workflow tools already exist. To earn LBL/DOE LDRD funding and NERSC leadership support, CFO must distinguish itself cleanly from mature DOE workflow engines, especially LBNL's **FireWorks** (which also pairs Python with MongoDB and was specifically cited during NERSC feedback).

## 1. Head-to-Head Comparison

| System (Source) | Primary Paradigm | Execution & Network Model | Storage & Vendor Lock-In | AI / MCP & AmSC Publishing Fit |
| :--- | :--- | :--- | :--- | :--- |
| **FireWorks** (`wkb://sources/jain-2015-fireworks-a-dynamic-workflow-system-designed-for-highthroughput-applicat`) | High-throughput state-machine job queues (LBNL Materials Project) | Generates batch scripts (`qlaunch`); compute-node workers (`rlaunch`) pull directly from a central MongoDB `LaunchPad` | Tightly coupled to MongoDB `LaunchPad`; compute-node network drops fizzle jobs and high worker counts contend on DB | No native DOE IRI v2 API, no MCP optimization loop, no private collaboration embargo or AmSC publish boundary |
| **Parsl** (`wkb://sources/babuji-2019-parsl-pervasive-parallel-programming-in-python`) | Python parallel dataflow scripting | User-managed pilot executors across SLURM/PBS/local providers | Minimal execution trace logging; no domain catalog or workspace ACLs | Excellent low-level Python task execution; lacks Workbench GUI, scientific provenance catalog, and AmSC publishing |
| **Globus Compute / funcX** (`wkb://sources/chard-2020-funcx-a-federated-function-serving-fabric-for-science`) | Federated serverless FaaS built on Parsl | Cloud relay dispatches Python functions to remote user/multi-user endpoints | Minimal provenance; relies on Globus cloud FaaS relay for dispatch | Strong cross-site Python FaaS; awkward fit for compiled multi-node C++/MPI/GPU USQCD binaries (Grid, QUDA, WIT) |
| **AiiDA** (`wkb://sources/huber-2020-aiida-1-0-a-scalable-computational-infrastructure-for-automated-reproduc`) | Materials-science immutable provenance DAG engine | Persistent daemon + SSH/scheduler transport plugins | Heavy fixed stack (PostgreSQL + RabbitMQ + rigid node graph) | Deep provenance, high operational weight, steep onboarding for USQCD C++ workflows |
| **Balsam** (`wkb://sources/salim-2019-balsam-automated-scheduling-and-execution-of-dynamic-data-intensive-hpc`) | ALCF pilot-job task packer | Database-backed pilot launcher inside PBS/SLURM allocations | Single-site task DB focused on maximizing node packing | Solves intra-allocation packing, not cross-facility IRI orchestration or private-to-public dataset curation |
| **Legacy USQCD scripts (METAQ / bash)** | Ad hoc per-group shell and Python wrappers | Local `sbatch` / `qsub` chaining on one cluster | Flat files or custom per-group DB scripts | Zero cross-facility portability, no unified telemetry, no AI agent interface |
| **CFO (This Prototype)** | **AI-first Collaboration Workbench + Drop-In Outpost Control Plane** | **DOE IRI Facility API v2 (`Idempotency-Key`, Globus Auth) + lock-free `.cfo_spool/` + HTTPS ingestion APIs** | **Backend-agnostic `CatalogRepository` (NERSC MongoDB Community today, swappable anytime); zero compute-node DB sockets** | **First-class MCP server + Perlmutter USQCD benchmarking/validation/diagnosis/optimization loop + Spin Web Workbench + redacted AmSC/ILDG 2.0 on-ramp** |

## 2. Five Decisive Differentiators for LBL and NERSC Reviewers

1. **DOE IRI Facility API v2 native with zero compute-node DB coupling:** FireWorks relies on compute-node rockets talking directly to MongoDB `LaunchPad` and generating site-specific `qlaunch` batch scripts. CFO speaks the standardized DOE IRI Facility API v2 exclusively and pushes `.cfo_spool/` telemetry over vendor-neutral HTTPS APIs, eliminating compute-node DB credentials and cross-center firewall friction.
2. **AI-first continuous improvement loop for Perlmutter USQCD codes:** FireWorks, Parsl, and Balsam execute static or scripted DAGs. CFO ships first-class MCP tools, structured Grid/QUDA/WIT benchmark comparisons, physics/fingerprint validation gates, and automated HPC log diagnosis so agents continuously benchmark, diagnose (`GPU_OOM`, timeout, solver non-convergence), tune, and promote improved code configurations on Perlmutter.
3. **Private collaboration workspace and AmSC/ILDG 2.0 on-ramp:** General workflow engines lack collaboration embargoes, `CompatibilityFingerprint` build-to-ensemble safety, multi-tier storage tracking (CFS/Scratch/HPSS/Kronos), and one-click redacted dataset promotion to the American Science Cloud aligned with ILDG 2.0 (`wkb://sources/sagar-2025-international-lattice-data-grid-2-0-status-and-progress`).
4. **Zero vendor lock-in across centers and collaborations:** Our LBL/NERSC demo runs cleanly on NERSC-hosted MongoDB Community Edition (no licensing barrier) and NERSC Spin, while `CatalogRepository`, HTTPS event ingestion, and single-container packaging allow external collaborations to self-host or swap storage engines.
5. **Complementary to low-level pilot engines:** CFO operates at the collaboration catalog, Workbench UI, and AI orchestration plane. Any site workflow pack can still wrap Balsam, Parsl, or METAQ inside an IRI job when a team needs fine-grained intra-node task packing.

## 3. Honest USQCD Engagement Boundaries

- **Verified today:** `MDWFutils` runs in active production on NERSC Perlmutter for the CoSMoN Collaboration, managing Mobius DWF lattice QCD ensembles, Grid/QUDA/WIT workflows, measurement ingestion, and HPSS archival (documented in local pitch draft `docs/proposals/cfo-nersc-pitch.tex`). CFO extends this working seed with technical compatibility for USQCD codes (Grid, QUDA, WIT) and ILDG 2.0 metadata conventions.
- **Planned engagement (do not overclaim before January discussions):** Broader formal USQCD institutional adoption and alignment with internal NERSC workflow modernization efforts will be coordinated in January after the holidays by Wyatt's collaborators (Andre, Dimitra, and Bigeng). All documentation and demo copy must keep current CoSMoN production facts distinct from planned USQCD expansion.

## 4. Focused Technical Validation Prompts for Early-January NERSC Review

Internal engineering questions for Wyatt's review with Pengfei (NERSC MongoDB lead):

1. **NERSC MongoDB Community ops with Spin Workbench:** Confirm operational index budgets, connection-pool sizing, and TTL retention policies for `cfo_log_entries` and `cfo_spool_events` / `cfo_events` when a Spin-hosted Workbench service writes through HTTPS Outpost ingestion APIs.
   - *Decision unblocked:* Slice 4 index tuning and log retention limits.
2. **NERSC IRI Facility API v2 rollout and polling limits:** Confirm which `/api/v2/` compute and filesystem endpoints on `api.iri.nersc.gov` are production-ready in Q1 2027 and NERSC's preferred polling cadence.
   - *Decision unblocked:* Locking `IRISiteClient` defaults and Slice 4 live Perlmutter benchmark execution.
3. **FireWorks positioning and USQCD workflow blockers:** Sanity-check the FireWorks vs. CFO differentiation above from NERSC's perspective and surface any internal NERSC requirements for USQCD adoption.
   - *Decision unblocked:* Final LDRD intent framing ahead of 2027-02-01.
