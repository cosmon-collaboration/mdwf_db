# DOE IRI Facility API, Vendor-Neutral Ingestion, and Prototype Storage Posture

Status: accepted *(designed, not yet implemented in `MDWFutils/cfo/`)*

We standardize Cross-Facility Orchestrator (CFO) facility integration on the **DOE Integrated Research Infrastructure (IRI) Facility API v2** (`/api/v2/` with HAL `_links` discovery), federate remote Outposts to the Workbench through **authenticated HTTPS event ingestion APIs**, and use **NERSC-hosted MongoDB Community Edition** plus **NERSC Spin** for the LBL/NERSC prototype deployment while keeping storage and hosting strictly portable behind vendor-neutral seams.

This ADR supersedes the NERSC Superfacility API `FacilityConnector` reference in [core-design.md](../core-design.md) and refines [ADR 0003](0003-postgresql-jsonb-catalog-backend.md) for the CFO prototype without removing or altering the existing PostgreSQL backend (`MDWFutils/backends/postgres.py`).

## Considered Options

- **Target NERSC Superfacility API or direct SSH/`sbatch` wrappers:** Rejected because Superfacility API is NERSC-specific and raw scheduler commands couple job orchestration to SLURM and Perlmutter paths, blocking portable multi-center DOE orchestration (OLCF, ALCF, NERSC).
- **Maintain a dual IRI v1/v2 fallback path inside the prototype:** Rejected to keep the client clean, simple, and forward-looking; all facility routes target DOE IRI Facility API v2 (`/api/v2/`) with HAL `_links` discovery and one pure translator module (`MDWFutils/cfo/iri_mapping.py`) isolating payload shapes.
- **Direct cross-site MongoDB replication or compute-node DB writes (FireWorks `LaunchPad` pattern):** Rejected because direct compute-node database access exposes credentials, creates connection storms, causes job failures on transient network drops, and locks collaborations to one database engine.
- **Force an immediate PostgreSQL cutover before the NERSC technical review:** Rejected for the CFO prototype because CoSMoN already runs production `MDWFutils` on NERSC's centrally hosted MongoDB Community Edition (zero licensing barrier confirmed with NERSC staff), making additive MongoDB collections behind a backend-agnostic `CatalogRepository` the fastest zero-migration path while keeping PostgreSQL intact as an optional adapter.
- **DOE IRI Facility API v2 + HTTPS Outpost ingestion + backend-agnostic `CatalogRepository` (chosen):** Aligns with DOE ASCR's multi-facility IRI architecture, enforces `Idempotency-Key` submission safety and Globus Auth federation, isolates all storage drivers under `MDWFutils/backends/`, and keeps NERSC MongoDB + Spin optional for external collaborations.

## Consequences

- All CFO facility compute, account, status, and small-file staging calls go exclusively through `SiteClient` (`MDWFutils/cfo/site.py`) and a pure IRI v2 payload translator (`MDWFutils/cfo/iri_mapping.py`). No `#SBATCH`, raw `sbatch`, or direct `mdwf_db update` calls are emitted by CFO packs.
- Remote Outposts push batches of atomic `.cfo_spool/` events to the Workbench over authenticated HTTPS (`POST /api/v1/ingest/events`), keeping database credentials off compute nodes and avoiding database vendor lock-in across institutions.
- Concrete database drivers (`pymongo`, `bson`, `psycopg`, `sqlite3`) remain confined to direct child modules under `MDWFutils/backends/` (for example, `MDWFutils/backends/mongo_catalog.py`), enforced by [test_architecture_boundaries.py](../../tests/test_architecture_boundaries.py).
- Bulk numerical datasets (gauge configurations, HDF5 correlators) stay on facility storage tiers (CFS, Scratch, HPSS, Kronos); MongoDB stores structured metadata, compatibility fingerprints, and SHA-256 pointers.
- Every CFO vertical slice ships deterministic offline unit and integration tests using synchronous `fastapi.testclient.TestClient(create_mock_iri_app(...))`, `httpx.MockTransport`, and `FakeCatalogRepository`, allowing unattended agent development without live facility credentials or HPC cluster access.
