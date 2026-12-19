# Cross-Facility Orchestrator (CFO) Specification Suite

Status: Slices 0–3 implemented, Codex-audited, and verified in open stacked PRs #30–#34 (not yet merged to `main`); Slice 4 held *(designed, not yet implemented)*.

This directory is the single source of truth for building the **Cross-Facility Orchestrator (CFO)** prototype on top of `MDWFutils`. It is structured into **vertical slices** so that every merged slice integrates DOE IRI Facility API v2, the metadata catalog, the FastAPI Workbench API, the Spin-deployable Web Workbench GUI (verified from its real built `web/dist` bundle), the Model Context Protocol (MCP) server, and offline unit tests end-to-end.

## Document Map

| Document | Purpose | Read When |
| :--- | :--- | :--- |
| [Agent Playbook](agent-playbook.md) | Mandatory coding style, offline mock-first test rules, built-UI verification, repo invariants, and git sign-off workflow for fleet agents | Before starting **any** slice or task |
| [Architecture Spec](architecture-spec.md) | Authoritative contracts for the 4 core abstractions, 7 MongoDB Community collections, FastAPI OpenAPI routes, 8 MCP tools, Web Workbench shell, and `MDWFutils` violation audit | Before implementing models, routes, UI, or tools |
| [DOE IRI Facility API Dossier](iri-api-dossier.md) | IRI v2 endpoints, Globus Auth scopes, `Idempotency-Key` rules, IRI gaps filled by CFO, `cfo doctor`, and `mock_iri.py` contract | Before touching `site.py`, `iri_mapping.py`, or `mock_iri.py` |
| [Competitive Positioning](competitive-positioning.md) | Comparison against FireWorks, Parsl, Globus Compute, AiiDA, Balsam, and METAQ, plus LBL/NERSC LDRD differentiators and Pengfei review prompts | When writing docs, demo copy, or review materials |
| [ADR 0004](../adr/0004-doe-iri-facility-api.md) | Architectural decision adopting DOE IRI Facility API v2, HTTPS ingestion APIs, and NERSC MongoDB Community + Spin without vendor lock-in | Before altering storage or facility seams |
| [Integration Evidence Report](cfo-integration-evidence-report.md) | Final freeze-time PR chain, exact verification counts, Spin Compose build & 4-act rehearsal timings, audit verdicts, and remaining gaps | Before merging PRs #30–#34 or presenting the demo |

## External Context Anchors (No Calendar Estimates)

- **Early-January Technical Review (2027-01-05):** Prototype and Spin Web Workbench demo for Pengfei (NERSC MongoDB lead) and LBL/NERSC stakeholders. Slices 0 through 3 deliver the complete reviewable demo.
- **LDRD Intent Deadline (2027-02-01):** Hard LBL/DOE LDRD intent declaration date. Slice 4 captures post-review hardening and January USQCD inputs (led externally by Andre, Dimitra, and Bigeng).
- **Audience:** LBL and NERSC management and DOE LDRD reviewers. The Spin-deployable Web Workbench GUI is the demo centerpiece, paired with live MCP AI workflows for Perlmutter USQCD workloads (Grid, QUDA, WIT).

## Unattended Fleet Execution Principle

Every concept, abstraction, and vertical slice MUST run and pass 100% offline using in-repo mocks (`fastapi.testclient.TestClient(create_mock_iri_app(...))`, `httpx.MockTransport`, `FakeCatalogRepository`, synthetic Perlmutter/Frontier HPC log fixtures, and mocked frontend API fixtures), plus automated serving checks against the real built `web/dist` bundle. Coding agents must never stall waiting for live HPC credentials, NERSC MongoDB access, or human facility sign-in.

When Wyatt is at the keyboard to connect live DOE facilities, each slice provides a dedicated **Live Facility Handoff** step (`cfo doctor` + env-var switch) that promotes Site A from mock IRI to `https://api.iri.nersc.gov/api/v2/` and live NERSC MongoDB with zero code changes.

## Vertical-Slice Dependency Graph

Slices 0 through 3 serialize cleanly across shared integration files (`outpost_api.py`, `mcp_server.py`, `cli.py`, `web/src/api/*`, `web/src/plugins/index.ts`) to prevent merge collisions, while sub-tasks within each slice run in parallel on disjoint files (for example, backend Python vs. frontend React views once the slice's `snake_case` API types are locked).

```text
Slice 0: Walking Skeleton (Foundation Gate)
  Offline Dep Prep + IRI v2 Status/Account + Mock Frontier + Mongo/Fake Catalog + FastAPI + Built Spin React Overview + MCP cfo_list_sites + cfo doctor
     |
     v
Slice 1: Cross-Facility Job Lifecycle + Outpost HTTPS Ingest + CoSMoN Read Bridge
  IRI v2 Compute/Filesystem/Task + Partial Unique Job Index + Plan/Approve/Submit/Sync + USQCD Benchmark Pack + View 2 (Jobs)
     |
     v
Slice 2: AI Benchmarking + Validation Gates + Log Diagnosis ($text) + Optimization Studio
  ValidationEngine + 4-Class USQCD Log Diagnosis + Run-Bound Default Promotion + Views 3 & 4 (Benchmarks, AIDiagnosis)
     |
     v
Slice 3: Private-to-AmSC Publish Preview + AI Docs + Single Seeded 4-Act Demo App
  Redacted AmSC/ILDG Bundle + View 5 (PublishPreview) + CI-Fresh docs/ai/ + Single Seeded Demo App & Compose Stack
     |
     v (Post-Review Hardening ahead of 2027-02-01 LDRD Intent)
Slice 4: Pengfei Ops Feedback + Agentic C++ Codegen CLI + CoSMoN HMC IRI Chaining + Bulk Transfer Manifests + Live Perlmutter Compute
```

## Vertical-Slice Work Orders

| Slice | Work Order | Status | End-to-End Reviewer Capability Delivered | Ordering Rule |
| :--- | :--- | :--- | :--- | :--- |
| **Slice 0** | [Slice 0: Walking Skeleton](slices/slice-0-walking-skeleton.md) | Implemented & verified (PR #31, unmerged) | Browser Overview (verified from built `web/dist`) showing Perlmutter + Frontier status and allocations; MCP `cfo_list_sites`; `cfo doctor`; Spin Dockerfile | Complete first; locks shared `snake_case` OpenAPI and offline mock contracts |
| **Slice 1** | [Slice 1: Cross-Facility Jobs & CoSMoN](slices/slice-1-cross-facility-jobs-and-cosmon.md) | Implemented & verified (PR #32, unmerged) | Plan -> cross-process Web/MCP Approve -> IRI v2 Stage & Submit -> `.cfo_spool/` HTTPS Ingest -> live Jobs console + CoSMoN read bridge | Starts after Slice 0; Backend vs. UI subtasks run in parallel on disjoint files |
| **Slice 2** | [Slice 2: AI Benchmark, Diagnosis & Optimization](slices/slice-2-ai-benchmark-diagnosis-optimization.md) | Implemented & verified (PR #33, unmerged) | Interactive Recharts Perlmutter vs. Frontier benchmarks; 4-class USQCD log diagnosis (`$text`); validation scorecard; run-bound default promotion | Starts after Slice 1; Engines vs. Views 3-4 subtasks run in parallel on disjoint files |
| **Slice 3** | [Slice 3: AmSC Publish, AI Docs & Demo Stack](slices/slice-3-amsc-publish-and-ai-docs.md) | Implemented & verified (PR #34, unmerged) | Side-by-side Private vs. Redacted AmSC/ILDG 2.0 modal; CI-verified `docs/ai/`; single seeded 4-act demo app + Spin Compose stack | Starts strictly after Slice 2 (avoids shared-file collisions on `outpost_api.py`, `mcp_server.py`, `cli.py`, `web/src/api/*`, `web/src/plugins/index.ts`) |
| **Slice 4** | [Slice 4: Post-Review Hardening](slices/slice-4-post-review-hardening.md) | Held *(designed, not yet implemented)* | Pengfei MongoDB/IRI ops tuning, Grid C++ codegen CLI, legacy HMC IRI chaining (`submit_chain`), bulk transfer manifests, live Perlmutter IRI compute benchmark | Post-early-January review, ahead of 2027-02-01 LDRD intent |

## Explicit Cut List (Deferred Past Early-January Review)

| Deferred Scope | Reason Deferred | Pitch Cost and Mitigation |
| :--- | :--- | :--- |
| DOE IRI v1 fallback path | Wyatt chose forward-looking IRI v2 only; carrying v1 verb/route branching adds dead complexity. | Targets `/api/v2/` exclusively; `iri_mapping.py` isolates any field tweak discovered during live `cfo doctor` checks. |
| Vector database and embedding pipeline | Deterministic USQCD error taxonomy + MongoDB Community `$text` search covers real Perlmutter failure signatures with zero extra service or model hosting. | Self-correction uses lexical/taxonomy matching, not semantic vector similarity on unseen codes. Mitigated by keeping a clean `CatalogRepository.search_logs` upgrade seam. |
| Automated Grid C++ / parser codegen CLI (`codegen.py`) | Keeps pre-review fleet capacity focused on the polished Spin Web Workbench GUI and live IRI/MCP optimization loop. | Agentic coding demo shows machine-readable schemas (`docs/ai/`), `cfo_plan_job`, and playbooks without live C++ source generation. Scheduled in Slice 4 before 2027-02-01. |
| Cross-site `submit_chain` and legacy HMC script rewrite | Jan 5 demo runs independent dual-site benchmarks and patched retries; dependency chaining belongs with HMC trajectory migration in Slice 4. | Legacy CoSMoN HMC scripts stay untouched; Workbench shows CoSMoN ensembles via read-only bridge while new USQCD benchmarks run 100% via IRI v2. |
| Declarative `BulkTransferSpec` / live multi-TB Globus & HPSS execution | Unsuitable for a 5-minute management review; nothing in the Jan 5 demo executes bulk transfers. | Demo proves <=4 MiB IRI staging and redacted AmSC/ILDG 2.0 public bundles; existing CoSMoN HPSS archival lives in `MDWFutils/archive/`. |
| PostgreSQL CFO catalog adapter & OIDC/Caddy SSO | NERSC MongoDB Community Edition is confirmed for the demo; existing `MDWFutils/backends/postgres.py` remains untouched. | Prototype runs on MongoDB Community + `FakeCatalogRepository` with bearer auth on Outpost ingest and Globus Auth on IRI. Portability is proven by `CatalogRepository` isolation. |
| Live second DOE facility compute credentials (OLCF/ALCF) | External credentials are outside repository control. | Site B runs the in-repo OpenAPI-faithful IRI v2 mock server (`mock_iri.py`) over real HTTP using identical `IRISiteClient` code. |

## Related Repository References

- [AGENTS.md](../../AGENTS.md)
- [CONTRIBUTING.md](../../CONTRIBUTING.md)
- [GLOSSARY.md](../../GLOSSARY.md)
- [Pre-Commit Design Review Checklist](../design-review.md)
- [Core Design](../core-design.md)
- Local pitch draft (untracked working file, if present): `docs/proposals/cfo-nersc-pitch.tex`
