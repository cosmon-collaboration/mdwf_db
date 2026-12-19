# Slice 0: Walking Skeleton and Live Facility Preflight

Status: implemented, Codex-audited, and offline-verified in open stacked PR #31 (not yet merged to `main`).

## Objective and Reviewer Outcome

Deliver the end-to-end **Walking Skeleton** connecting DOE IRI Facility API v2 (`status` + `account` only), MongoDB Community / `FakeCatalogRepository`, FastAPI, the Spin-deployable React Web Workbench, and MCP on one real capability: **live cross-facility status and allocation visibility** for NERSC Perlmutter and simulated OLCF Frontier.

Compute submission (`jobs.py`), remote file staging (`storage.py`), and `Idempotency-Key` compute tests are intentionally deferred to [Slice 1](slice-1-cross-facility-jobs-and-cosmon.md) so Slice 0 stays clean, minimal, and 100% self-contained.

When Slice 0 passes its gate:
- Opening `/` in a browser (verified directly against the built `web/dist` bundle served by FastAPI!) renders View 1 (`Overview.tsx`) showing Perlmutter and Frontier health badges, queue status, and allocation utilization gauges from `GET /api/v1/sites`.
- Calling MCP `cfo_list_sites` returns the identical dual-site snapshot and logs an `EventRecord(source="mcp")`.
- Running `cfo doctor --site <id>` verifies configuration, IRI v2 status/account endpoints, and MongoDB connectivity offline (against mock IRI) or live (when Wyatt supplies real NERSC credentials).
- Every single test runs **100% offline with mocks** (`fastapi.testclient.TestClient`, `httpx.MockTransport`, `FakeCatalogRepository`), enabling unattended agent development while Wyatt is asleep.

## Prerequisites and Read-First Files

- **Prerequisites:** None (foundation slice).
- **Read first:**
  - [Agent Playbook](../agent-playbook.md)
  - [Architecture Spec](../architecture-spec.md)
  - [DOE IRI Facility API Dossier](../iri-api-dossier.md)
  - [ADR 0004](../../adr/0004-doe-iri-facility-api.md)

## File Ownership

| Action | Exact Paths |
| :--- | :--- |
| **Create (Python)** | `MDWFutils/cfo/__init__.py`, `MDWFutils/cfo/exceptions.py`, `MDWFutils/cfo/iri_mapping.py`, `MDWFutils/cfo/site.py`, `MDWFutils/cfo/mock_iri.py`, `MDWFutils/cfo/catalog.py`, `MDWFutils/cfo/outpost_api.py`, `MDWFutils/cfo/mcp_server.py`, `MDWFutils/cfo/cli.py`, `MDWFutils/backends/mongo_catalog.py` |
| **Create (Frontend & Deploy)** | `web/package.json`, `web/tsconfig.json`, `web/vite.config.ts`, `web/tailwind.config.js`, `web/postcss.config.js`, `web/index.html`, `web/src/main.tsx`, `web/src/App.tsx`, `web/src/api/types.ts`, `web/src/api/client.ts`, `web/src/plugins/index.ts`, `web/src/views/Overview.tsx`, `web/src/views/Overview.test.tsx`, `deploy/Dockerfile.workbench` |
| **Create (Tests & Config)** | `tests/cfo/__init__.py`, `tests/cfo/fakes.py`, `tests/cfo/test_contracts.py`, `tests/cfo/test_iri_client.py`, `tests/cfo/test_walking_skeleton.py`, `tests/cfo/test_built_workbench.py`, `config/cfo-sites.example.yaml` |
| **Modify** | `pyproject.toml`, `uv.lock`, `.gitignore` |
| **Forbidden (Do Not Touch)** | `MDWFutils/backends/mongodb.py`, `MDWFutils/backends/postgres.py`, `MDWFutils/backends/base.py`, `MDWFutils/cli/`, `MDWFutils/templates/`, `config/*.env` |

---

## Tasks and Atomic Subtasks

### S0.T0 Offline Dependency Preparation and Preflight Gate (Run First)

Unattended sandboxed agents run without network access. Before executing Slice 0 tests, dependencies MUST be available locally in `.venv` and `web/node_modules`:

- **S0.T0.1 (`pyproject.toml`, `uv.lock`, `.gitignore`):**
  - Add `[project.optional-dependencies]` extra `cfo = ["httpx>=0.27", "fastapi>=0.115", "uvicorn>=0.30", "mcp>=1.2", "pyyaml>=6.0"]` and console script `cfo = "MDWFutils.cfo.cli:main"` in `pyproject.toml`.
  - Add `web/node_modules/` and `web/dist/` to `.gitignore`.
  - Sync Python dependencies using the local `uv` binary and offline wheel cache first (`/home/wyatt/.local/bin/uv lock --offline && /home/wyatt/.local/bin/uv sync --offline --extra dev --extra cfo`), or perform a one-time networked sync (`uv lock && uv sync --extra dev --extra cfo`) before dispatching offline agents.
  - Install frontend dependencies (`npm --prefix web ci --offline` from local `~/.npm` cache if lockfile exists, or one-time networked `npm --prefix web install` during `web/` bootstrap).
- **S0.T0.2 (Unattended Agent Preflight Check):**
  - Every unattended Slice 0 agent starts by checking:
    - `.venv/bin/python -c "import httpx, fastapi, uvicorn, mcp, yaml"`
    - `test -d web/node_modules` (for frontend agent)
  - If a required package is missing inside a no-network sandbox, STOP cleanly and report a dependency-bootstrap blocker instead of retrying network downloads.
  - Verify `tests/test_architecture_boundaries.py#L158-L162` stays green (`uv.lock` present, no `setup.py`, no `pytest.ini`).

### S0.T1 Exception Hierarchy and Package Scaffold

- **S0.T1.1 (`MDWFutils/cfo/__init__.py`, `MDWFutils/cfo/exceptions.py`):**
  - Define typed exception hierarchy inheriting from `CFOError(Exception)`:
    - `IRIRequestError(CFOError)` (stores `status_code: Optional[int]`, `url: str`, redacted message)
    - `IRIAuthError(IRIRequestError)`
    - `IdempotencyConflictError(IRIRequestError)`
    - `StagingLimitError(CFOError)`
    - `PathTraversalError(CFOError)`
    - `CompatibilityMismatchError(CFOError)`
    - `SubmitGuardrailError(CFOError)`
    - `CatalogConflictError(CFOError)`

### S0.T2 Site Abstraction, Pure IRI v2 Translator, and Mock IRI Server (Status + Account Only)

- **S0.T2.1 (`MDWFutils/cfo/site.py`):**
  - Implement frozen Pydantic v2 models (`extra="forbid"`): `SiteProfile` (IRI v2 only; no `v1` branch), `ResourceStatus`, `AllocationSnapshot`, `SiteSummary` (bundles `profile`, `status`, `allocations`, `active_operations: int = 0`).
  - Define Slice 0 `SiteClient(Protocol)` with the 3 Walking Skeleton methods: `get_profile()`, `get_resource_status(resource_id=None)`, `get_allocations(project_id=None)` (compute/filesystem/task methods are added in Slice 1 when `jobs.py` and `storage.py` exist).
  - Implement `SiteRegistry.from_yaml(path: Path)` and `SiteRegistry.from_env()` reading `CFO_SITE_CONFIG` (with a clean `SiteRegistry.offline_mock()` factory for dual-site mock Perlmutter + Frontier testing).
  - Write `config/cfo-sites.example.yaml` documenting `nersc-perlmutter` (`https://api.iri.nersc.gov`, `auth_token_env: CFO_GLOBUS_TOKEN_NERSC`) and `olcf-frontier-sim` (`http://frontier-mock:8101`, `auth_provider: none`). Never store real tokens here.
- **S0.T2.2 (`MDWFutils/cfo/iri_mapping.py`):**
  - Implement pure, side-effect-free IRI v2 helpers:
    - `route_for(operation: str, *, links: Optional[dict[str, Any]] = None, **params) -> tuple[str, str]` (follows HAL `_links` when present, otherwise canonical `/api/v2/` routes: `status_resources`, `status_resource`, `account_whoami`, `account_projects`, `account_allocations`)
    - `parse_resource_status(site_id: str, resource_id: str, payload: dict[str, Any]) -> ResourceStatus`
    - `parse_allocations(site_id: str, payload: Any) -> list[AllocationSnapshot]`
    - `scrub_schema_skeleton(payload: Any) -> Any` (replaces leaf values with type names for `cfo doctor --dump-redacted-schema`)
- **S0.T2.3 (`MDWFutils/cfo/site.py` `IRISiteClient`):**
  - Accept `(profile: SiteProfile, *, client: Optional[httpx.Client] = None, transport: Optional[httpx.BaseTransport] = None, timeout_seconds: float = 15.0, max_retries: int = 3, retry_backoff_seconds: float = 0.2)`.
  - **Transport invariant:** `IRISiteClient` uses synchronous `httpx.Client`. When `client` is provided (for example, `fastapi.testclient.TestClient(create_mock_iri_app(...))`), reuse it directly; otherwise construct `httpx.Client(base_url=profile.iri_base_url, transport=transport, timeout=timeout_seconds)`. Never pass async-only `httpx.ASGITransport` to `httpx.Client`.
  - Resolve bearer token strictly at request time via `os.getenv(profile.auth_token_env)` when `auth_provider != "none"`. Raise `IRIAuthError` when an authenticated endpoint is invoked without a token.
  - Scrub `Authorization` headers in every error message and `__repr__`.
  - Retry only HTTP `429`, `502`, `503`, `504`, and `httpx.TransportError` up to `max_retries` (`retry_backoff_seconds=0.0` in tests).
- **S0.T2.4 (`MDWFutils/cfo/mock_iri.py`, Slice 0 Status & Account Routes):**
  - Implement `create_mock_iri_app(site_id: str, resource_id: str, *, require_auth: bool = False, expected_token: str = "mock-token") -> FastAPI`:
    - `GET /api/v2/status/resources` and `GET /api/v2/status/resources/{resource_id}` (includes HAL `_links`)
    - `GET /api/v2/account/whoami`
    - `GET /api/v2/account/projects`
    - `GET /api/v2/account/projects/{project_id}/project_allocations`
    - Enforces `Authorization: Bearer <expected_token>` on `/api/v2/account/*` when `require_auth=True` (HTTP `401` otherwise).
  - *(Compute, filesystem, task, and failure-injection routes are added in Slices 1 and 2 when those abstractions exist.)*

### S0.T3 Minimal Catalog Seam, Direct-Child MongoDB Adapter, and In-Memory Fake

- **S0.T3.1 (`MDWFutils/cfo/catalog.py`):**
  - Define Slice 0 `EventRecord` (`event_id`, `source: Literal["spool", "mcp"]`, `event_type`, `site_id`, `operation_id`, `payload`, `created_at`) and `CatalogRepository(Protocol)` (`ping`, `ingest_events`, `list_events`).
- **S0.T3.2 (`MDWFutils/backends/mongo_catalog.py`, MUST be a direct child of `MDWFutils/backends/`):**
  - Implement `MongoCatalogRepository` using `pymongo` (strictly isolated inside `MDWFutils/backends/`), creating `cfo_events` with unique index on `event_id` and index on `(source, created_at)`.
  - Ensure `ingest_events` deduplicates on `event_id` cleanly (`DuplicateKeyError` ignored per event) and returns count of newly inserted events.
- **S0.T3.3 (`tests/cfo/fakes.py`):**
  - Implement `FakeCatalogRepository` matching exact idempotent `event_id` deduplication and ordering semantics with zero external dependencies.

### S0.T4 FastAPI Workbench Shell, `cfo doctor`, and MCP `cfo_list_sites`

- **S0.T4.1 (`MDWFutils/cfo/outpost_api.py`):**
  - Implement `create_workbench_app(repo: CatalogRepository, registry: SiteRegistry, *, static_dir: Optional[Path] = None) -> FastAPI`:
    - `GET /api/v1/health` -> `{"status": "ok", "backend": ..., "site_count": ...}`
    - `GET /api/v1/sites` -> `{"sites": [SiteSummary.model_dump(mode="json"), ...]}` (gracefully marks an unreachable site `"unknown"` with an error note without crashing the whole list)
    - Mount `static_dir` (`web/dist`) at `/` serving built `/assets/*` files and SPA `index.html` fallback when `static_dir` exists.
- **S0.T4.2 (`MDWFutils/cfo/mcp_server.py`):**
  - Implement `create_mcp_server(repo: CatalogRepository, registry: SiteRegistry)` using `FastMCP("cfo-workbench")`.
  - Register tool `cfo_list_sites(include_status: bool = True) -> dict[str, Any]` that fetches site snapshots via `registry`, writes an `EventRecord(source="mcp", event_type="tool_call", payload={"tool": "cfo_list_sites"})` via `repo.ingest_events`, and returns `snake_case` JSON.
- **S0.T4.3 (`MDWFutils/cfo/cli.py`):**
  - Implement `cfo sites [--json]`, `cfo doctor --site <site_id> [--dump-redacted-schema]`, `cfo serve [--host 0.0.0.0 --port 8000 --offline-mock]`, and `cfo mcp-serve [--offline-mock]`.
  - `cfo doctor` checks: (1) site config exists, (2) token env var set if auth required (never prints value), (3) IRI v2 `status` reachable, (4) IRI v2 `account` reachable if authenticated, (5) MongoDB ping if `CFO_MONGO_URL` set. Exits 0 if healthy, non-zero with structured checklist otherwise.

### S0.T5 Spin-Ready Web Workbench Shell and View 1 (`Overview.tsx`)

- **S0.T5.1 (`web/` scaffold, `web/src/plugins/index.ts`, `web/src/api/types.ts`, `web/src/api/client.ts`):**
  - Configure Vite + React 18 + TypeScript (`strict: true`) + Tailwind CSS + Recharts + Vitest (`jsdom` + `@testing-library/react`).
  - Define `WorkbenchTabPlugin` interface (`id`, `label`, `subtitle`, `badge?`, `component`) and register the `overview` plugin in `web/src/plugins/index.ts`.
  - Define `snake_case` TypeScript interfaces in `web/src/api/types.ts` matching `SiteSummary`, `ResourceStatus`, and `AllocationSnapshot` verbatim.
- **S0.T5.2 (`web/src/views/Overview.tsx`, `deploy/Dockerfile.workbench`):**
  - Build a clean executive dashboard showing **NERSC Perlmutter** and **OLCF Frontier** side-by-side: facility status pill (`up`/`degraded`/`down`/`unknown`), `IRI v2` badge, allocation usage progress bar (`used_hours / allocated_hours`), remaining node-hours, and incident/refresh controls.
  - Author multi-stage `deploy/Dockerfile.workbench`: Stage 1 builds `web/dist` with Node 20+; Stage 2 runs Python 3.12 + `MDWFutils[cfo]` + `uvicorn` serving API + static SPA on port `8000` (non-root user for NERSC Spin compliance).

### S0.T6 Unattended Offline Unit, Contract, and Built-Workbench Test Suite

All tests MUST pass completely offline with zero network, zero live DB, and zero cluster access:

1. `tests/cfo/test_contracts.py`: Pydantic model validation (`extra="forbid"`, frozen immutability, UTC `snake_case` JSON round-trip) and `iri_mapping.py` pure unit tests (IRI v2 routes + HAL `_links` override + `scrub_schema_skeleton` verifies secrets/paths stripped).
2. `tests/cfo/test_iri_client.py`:
   - Runs `IRISiteClient` with `client=TestClient(create_mock_iri_app(...))` verifying `get_resource_status` and `get_allocations` parse cleanly and missing/invalid bearer token raises `IRIAuthError` without leaking token strings in repr/exception messages.
   - Runs `IRISiteClient` with `transport=httpx.MockTransport(...)` verifying transient HTTP `503` retries and succeeds within `max_retries`, while HTTP `401` fails immediately without retry.
3. `tests/cfo/test_walking_skeleton.py`:
   - FastAPI `TestClient` hits `/api/v1/health`, `/api/v1/sites` (dual mock sites: Perlmutter + Frontier), and `/openapi.json` (asserts expected `snake_case` paths exist).
   - Invokes `cfo_list_sites` via MCP server and asserts both dual-site payload and `EventRecord(source="mcp")` persistence in `FakeCatalogRepository`.
   - Runs `cfo doctor` against mock offline fixture and verifies exit code 0 and zero secret output.
   - Optional `@pytest.mark.integration` test for `MongoCatalogRepository` skipped unless `CFO_TEST_MONGO_URL` is set.
4. `web/src/views/Overview.test.tsx`: Vitest test mocking `GET /api/v1/sites` verifying both Perlmutter and Frontier cards, health badges, and allocation numbers render cleanly.
5. `tests/cfo/test_built_workbench.py` (**Built Workbench Verification**):
   - Mounts the real built `web/dist` directory into `create_workbench_app(..., static_dir=REPO_ROOT / "web" / "dist")`.
   - Fetches `GET /` via `TestClient`, asserts HTTP `200`, `text/html`, and `<div id="root">`.
   - Parses every `<script src="/assets/...">` and `<link href="/assets/...">` from the served HTML, fetches each asset through `TestClient`, and asserts HTTP `200` with non-empty JS/CSS body and valid content-type.
   - Verifies SPA fallback (`GET /overview`) returns `index.html` while unknown API path (`GET /api/v1/nonexistent`) still returns HTTP `404` JSON.

---

## Verification Gate

```bash
.venv/bin/ruff check MDWFutils tests
npm --prefix web run typecheck
npm --prefix web test -- --run
npm --prefix web run build
PYTHONPYCACHEPREFIX=/tmp/mdwf_pyc .venv/bin/pytest -q
PYTHONPYCACHEPREFIX=/tmp/mdwf_pyc .venv/bin/pytest tests/test_architecture_boundaries.py tests/cfo/test_built_workbench.py -q
```

## Live Facility Handoff (Wyatt Interactive Check: Optional, Never Blocks Agents)

Once Slice 0 passes offline, Wyatt can verify live NERSC connectivity interactively at any time with zero code edits:

```bash
export CFO_SITE_CONFIG=/path/to/local-sites.yaml   # points nersc-perlmutter to https://api.iri.nersc.gov
export CFO_GLOBUS_TOKEN_NERSC="<live-token>"
.venv/bin/cfo doctor --site nersc-perlmutter --dump-redacted-schema
```

If live `api.iri.nersc.gov` returns any unexpected field nesting, inspect the redacted skeleton and update only `MDWFutils/cfo/iri_mapping.py` plus a new fixture test in `tests/cfo/test_contracts.py`.
