# DOE IRI Facility API v2 Technical Dossier

Status: authoritative integration contract (implemented in `MDWFutils/cfo/site.py`, `MDWFutils/cfo/iri_mapping.py`, and `MDWFutils/cfo/mock_iri.py` across open stacked PRs #31–#34, not yet merged to `main`; live `--live-nersc-readonly` validation awaits NERSC credentials).

All CFO facility interaction targets the **DOE Integrated Research Infrastructure (IRI) Facility API v2** (informally referred to as "RI API" in project notes). CFO does not design against the NERSC Superfacility API, direct SSH/`sbatch` scheduler CLIs, or legacy IRI v1 fallback routes.

## 1. Authoritative Sources

- DOE ASCR, *Integrated Research Infrastructure Architecture Blueprint Activity Final Report 2023* (`wkb://sources/miller-2023-integrated-research-infrastructure-architecture-blueprint-activity-final`, https://doi.org/10.2172/1984466)
- DOE IRI Portal and OpenAPI 3.1 Specification: https://iri.science
- NERSC Live IRI Endpoint: https://api.iri.nersc.gov (dynamic OpenAPI schema at `/openapi.json`)
- DOE IRI Reference Python Server (`FacilityAdapter` ABCs and `examples/demo-adapter`): https://github.com/DOE-IRI/iri-facility-api-python
- Historical predecessor context: D. Bard et al., *LBNL Superfacility Project Report* (2022), `wkb://sources/bard-2022-lbnl-superfacility-project-report`

## 2. IRI Facility API v2 Domains and Exact Routes

IRI Facility API v2 uses modular OpenAPI 3.1 domains under `/api/v2/` paired with HAL-style `_links` hypermedia discovery.

| Domain | Auth | Exact IRI v2 Routes | Introduced In | CFO Usage |
| :--- | :--- | :--- | :--- | :--- |
| `facility` & `status` | Public | `GET /api/v2/status/resources`, `GET /api/v2/status/resources/{resource_id}`, `GET /api/v2/status/incidents`, `GET /api/v2/status/events` | Slice 0 | Populates `ResourceStatus` in Web Workbench Overview and `cfo doctor` |
| `account` | Globus Bearer | `GET /api/v2/account/whoami`, `GET /api/v2/account/projects`, `GET /api/v2/account/projects/{project_id}/project_allocations` | Slice 0 | Populates `AllocationSnapshot` gauges across facilities |
| `compute` | Globus Bearer | `POST /api/v2/compute/job/{resource_id}` (submit; HAL relation `iri:submit-job`), `GET /api/v2/compute/status/{resource_id}/{job_id}` (single job status), `POST /api/v2/compute/status/{resource_id}` (batch status), `DELETE /api/v2/compute/cancel/{resource_id}/{job_id}` (cancel) | Slice 1 | Submits, polls, and cancels USQCD jobs with `Idempotency-Key` |
| `filesystem` | Globus Bearer | `POST /api/v2/filesystem/upload/{resource_id}`, `POST /api/v2/filesystem/tail/{resource_id}`, `POST /api/v2/filesystem/ls/{resource_id}`, `POST /api/v2/filesystem/stat/{resource_id}`, `POST /api/v2/filesystem/download/{resource_id}` (structured JSON bodies returning an IRI Task) | Slice 1 | Stages <=4 MiB inputs/scripts and reads `.cfo_spool/` and failure log tails |
| `task` | Globus Bearer | `GET /api/v2/task/{task_id}` (`TaskSubmitResponse`) | Slice 1 | Polls asynchronous remote filesystem/staging tasks to completion |

### Forward-Looking Hypermedia Discovery

When a facility resource response includes HAL `_links` (for example, `iri:submit-job`, `iri:read-file-tail`, or `https://iri.science/rels/submit-job`), `IRISiteClient` follows the advertised link template before falling back to the canonical `/api/v2/` route pattern above. No IRI v1 compatibility branch is maintained in the prototype.

## 3. Authentication and Idempotency Rules

1. **Federated Globus Auth:** Authenticated endpoints require `Authorization: Bearer <token>`. At NERSC, tokens are scoped to `https://auth.globus.org/scopes/ed3e577d-f7f3-4639-b96e-ff5a8445d699/iri_api` (extracted from Globus `other_tokens` with strict `aud` validation).
2. **Zero secret persistence:** `SiteProfile` stores only the environment variable name (`auth_token_env`, e.g. `"CFO_GLOBUS_TOKEN_NERSC"`). `IRISiteClient` resolves `os.getenv(profile.auth_token_env)` at call time, raises `IRIAuthError` when missing on an authenticated route, and scrubs `Authorization` headers from all exceptions, logs, and `__repr__`.
3. **Submission idempotency (Slice 1+):** Every compute submission `POST /api/v2/compute/job/{resource_id}` sends an `Idempotency-Key` header derived deterministically from `(site_id, pack_name, canonical_spec_digest, logical_nonce)`:
   - Server returns `Idempotency-Key-Reply: miss` on first submission and `Idempotency-Key-Reply: hit` returning the existing `facility_job_id` on safe retry.
   - Server returns HTTP `422` when the same `Idempotency-Key` is reused with a different payload; `IRISiteClient` translates HTTP `422` into `IdempotencyConflictError`.
4. **Transient retry policy:** Retry HTTP `429`, `502`, `503`, `504`, and transient transport timeouts up to 3 attempts with bounded exponential backoff; never retry HTTP `400`, `401`, `403`, `404`, or `422`.

## 4. What IRI Facility API Cannot Do (and How CFO Handles Each Gap)

| IRI Facility API Limit | Concrete CFO Mitigation |
| :--- | :--- |
| **No petabyte bulk transfers over HTTP `filesystem`:** REST endpoints suit small inputs, scripts, manifests, and log tails, not multi-GB/TB gauge configurations. | `StorageStagingService` enforces a 4 MiB per-file IRI stage cap (`StagingLimitError`); bulk transfers stay on site-proximal tiers or Globus/HPSS (`MDWFutils/archive/`). |
| **No native HPSS or Kronos tape catalog API:** Tape bundling (`hsi`) remains site-specific. | Tape staging and verification run as site compute/xfer jobs submitted via IRI `compute` or existing `MDWFutils/archive/` drivers. |
| **No collaboration governance, blind-analysis ACLs, or dataset compatibility checks:** IRI operates per user token on raw facility resources. | CFO adds workspace-scoped `cfo_datasets`, `CompatibilityFingerprint` enforcement, build lineage, and redacted AmSC/ILDG 2.0 publication bundles. |
| **No compute-node database write channel:** Compute nodes lack reliable DB reachability and must never hold DB credentials. | CFO jobs write atomic JSON files into `.cfo_spool/`, pushed to `POST /api/v1/ingest/events` by `OutpostIngestClient` or pulled via IRI `filesystem` during `sync_status`. |

## 5. Pure Translator Seam (`MDWFutils/cfo/iri_mapping.py`) and `cfo doctor`

When connecting a live DOE endpoint, real server payloads can vary subtly in field names or nesting. CFO isolates that surface in one file:

1. **Single translator file (`MDWFutils/cfo/iri_mapping.py`):** Holds pure functions (`route_for`, `parse_resource_status`, `parse_allocations`, plus Slice 1's `build_iri_job_payload`, `parse_job_handle`, `parse_job_status`, `normalize_job_state`, and `scrub_schema_skeleton`). All unit tests feed real or synthetic JSON fixtures straight into these functions.
2. **Live preflight command (`cfo doctor --site <site_id> [--dump-redacted-schema]`):**
   - Checks that `auth_token_env` is set when auth is required (never printing the token value).
   - Calls public `status` and authenticated `account` endpoints against the configured `iri_base_url`.
   - Verifies MongoDB connectivity when `CFO_MONGO_URL` is configured.
   - With `--dump-redacted-schema`, emits a scrubbed JSON skeleton (keys and value types only, stripping usernames, emails, project IDs, and paths) so `iri_mapping.py` can be tuned quickly against live NERSC responses.

## 6. In-Repo IRI v2 Mock Server Contract (`MDWFutils/cfo/mock_iri.py`)

To enable **unattended offline testing** (including while Wyatt is asleep) and a self-contained dual-site demo (`nersc-perlmutter` + `olcf-frontier-sim`), `MDWFutils/cfo/mock_iri.py` provides a FastAPI ASGI application implementing the exact IRI v2 endpoints incrementally across slices:

- **Synchronous zero-port testability (CRITICAL):** Because `IRISiteClient` uses synchronous `httpx.Client` (and `httpx.ASGITransport` is async-only!), offline unit tests inject `client=fastapi.testclient.TestClient(create_mock_iri_app(...))` directly into `IRISiteClient` (and use `httpx.MockTransport` for deterministic transient HTTP `503` retry tests). Zero open sockets, zero network calls.
- **Standalone HTTP mode:** `uvicorn` serves the identical ASGI app inside `deploy/docker-compose.cfo-demo.yml` as Site B (`olcf-frontier-sim`).
- **Incremental slice scope:**
  - **Slice 0:** `GET /api/v2/status/resources`, `GET /api/v2/status/resources/{resource_id}` (with `_links`), `GET /api/v2/account/whoami`, `GET /api/v2/account/projects`, `GET /api/v2/account/projects/{project_id}/project_allocations`, plus optional bearer token check (`401` when `require_auth=True`).
  - **Slice 1:** `POST /api/v2/compute/job/{resource_id}` (full `Idempotency-Key` miss/hit + HTTP `422` body conflict), `GET /api/v2/compute/status/{resource_id}/{job_id}`, `POST /api/v2/compute/status/{resource_id}`, `DELETE /api/v2/compute/cancel/{resource_id}/{job_id}`, `POST /api/v2/filesystem/{upload,tail,ls,stat,download}/{resource_id}`, and `GET /api/v2/task/{task_id}` backed by `tmp_path` or in-memory store.
  - **Slice 2:** Deterministic failure injection keyed by job metadata (`inject_failure="GPU_OOM" | "WALLTIME_LIMIT" | "SOLVER_NONCONVERGENCE" | "MPI_COMM_ERROR"`), writing synthetic Perlmutter/Frontier stderr tails and `.cfo_spool/` JSON events.
