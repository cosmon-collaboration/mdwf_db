# CFO Fleet Agent Engineering Playbook

Status: mandatory implementation standard for all CFO vertical slices.

Read this playbook alongside [AGENTS.md](../../AGENTS.md), [CONTRIBUTING.md](../../CONTRIBUTING.md), [GLOSSARY.md](../../GLOSSARY.md), and [Pre-Commit Design Review Checklist](../design-review.md) before editing any file. Every rule here exists so multiple smaller coding agents can implement vertical slices independently and merge cleanly with zero integration breakage.

## 1. Unattended Offline / Mock-First Development Rule ("Sleep-Safe Execution")

Wyatt connects real DOE facilities interactively when available, **not** during autonomous agent sweeps. Every concept, abstraction, API route, MCP tool, and UI view MUST be verifiable 100% offline with zero HPC credentials, zero external network access, and zero live MongoDB cluster:

1. **Offline Dependency Preflight First:** Before writing or running tests in a no-network sandbox, verify dependencies are already available locally:
   - Python: `.venv/bin/python -c "import httpx, fastapi, uvicorn, mcp, yaml"`
   - Frontend (once `web/package.json` exists): `test -d web/node_modules`
   - If dependencies are missing and `/home/wyatt/.local/bin/uv` offline wheel cache (`~/.cache/uv`) or `~/.npm` cache cannot satisfy them without network, **stop immediately and report an explicit dependency-bootstrap blocker**; never loop retrying network downloads.
2. **Synchronous IRI Facility API Mocks (CRITICAL):** `IRISiteClient` uses synchronous `httpx.Client`. Because `httpx.ASGITransport` is async-only (`AsyncBaseTransport`), **never pass `httpx.ASGITransport` to `httpx.Client`**. Instead:
   - Inject `client=fastapi.testclient.TestClient(create_mock_iri_app(...))` for full FastAPI ASGI mock server tests (synchronous `httpx.Client` subclass, zero bound TCP ports).
   - Inject `transport=httpx.MockTransport(...)` for deterministic unit tests such as HTTP `503` retry backoff.
3. **Catalog tests:** Write shared contract tests parameterized over `FakeCatalogRepository` (`tests/cfo/fakes.py`) in the default suite. Optional live MongoDB Community checks MUST be marked `@pytest.mark.integration` and skipped automatically unless `CFO_TEST_MONGO_URL` is set.
4. **HPC failure and telemetry tests:** Use deterministic synthetic log fixtures (`gpu_oom.log`, `walltime_limit.log`, `solver_nonconvergence.log`, `mpi_comm_error.log`) and synthetic `.cfo_spool/` JSON payloads. Never require SLURM, Grid binaries, or `Creader` in CFO unit tests.
5. **Frontend AND built-bundle verification:** Every frontend slice runs Vitest against mocked `snake_case` API payloads **and** builds `web/dist` (`npm --prefix web run build`) **and** verifies FastAPI actually serves `web/dist/index.html` and every referenced `/assets/*` bundle with HTTP `200` (`tests/cfo/test_built_workbench.py`). Never assume a build renders without verifying FastAPI serves the built bundle cleanly.
6. **Live facility promotion is strictly opt-in:** Live calls to `api.iri.nersc.gov` or NERSC MongoDB happen only via `cfo doctor`, `--live-nersc-readonly`, or `@pytest.mark.integration` when explicit env vars (`CFO_GLOBUS_TOKEN_NERSC`, `CFO_MONGO_URL`) are provided.

## 2. Hard Repository Invariants (Enforced by CI & Git Hooks)

All checks in [test_architecture_boundaries.py](../../tests/test_architecture_boundaries.py) run on every commit and MUST pass:

1. **Database driver direct-child rule:** `pymongo`, `bson`, `psycopg`, `psycopg2`, and `sqlite3` may ONLY be imported in direct child modules under `MDWFutils/backends/` (excluding `__init__.py` and `base.py`).
   - **Correct:** `MDWFutils/backends/mongo_catalog.py` (`py_file.parent == MDWFutils/backends/`).
   - **Forbidden (fails CI):** `MDWFutils/backends/cfo/mongo.py` (subdirectory!) or `MDWFutils/cfo/mongo_catalog.py` (outside `backends/`!).
2. **Safe subprocesses only:** Never call `subprocess.run(..., shell=True)`, `os.system()`, or `os.popen()` anywhere under `MDWFutils/`.
3. **Valid relative Markdown links:** `test_markdown_relative_links_resolve` checks every relative `[text](path)` link across all `.md` files (excluding `node_modules`, `.venv`, etc.).
   - **Rule:** Never write a Markdown link `[site.py](../../MDWFutils/cfo/site.py)` pointing to a file that does not exist yet on disk. Use inline backticks (`` `MDWFutils/cfo/site.py` ``) for planned paths, and relative links only for files that already exist.
4. **Single packaging and governance source of truth:** Never create `setup.py`, `pytest.ini`, or `CLAUDE.md`. Keep all Python packaging and pytest config in [pyproject.toml](../../pyproject.toml) + `uv.lock`, and keep agent rules in [AGENTS.md](../../AGENTS.md).
5. **Secrets and `.env` protection:** Never read, print, stage, or commit `config/*.env`, `.env*`, or live Globus/MongoDB tokens. Every exception, log line, and `__repr__` must scrub `Authorization` headers and credentials.
6. **Domain-role naming (no lifecycle prefixes):** Per [.agents/skills/repo-prose/SKILL.md](../../.agents/skills/repo-prose/SKILL.md), name modules, classes, functions, and collections after their domain role (`IRISiteClient`, `CanonicalJobSpec`, `MongoCatalogRepository`), never with `v2_`, `new_`, `legacy_`, `slice0_`, or `redesign_` prefixes.

## 3. Code Taste, Python, and Validation Standards (`MDWFutils/cfo/`, `MDWFutils/backends/`)

- **Keep it simple, clean, modular, and extensible:** Avoid invented security ceremony, speculative abstractions, or mocked failure cases that cannot happen in the prototype.
- **Target runtime:** Python 3.12+ with `from __future__ import annotations` at the top of every module.
- **Data validation:** Use Pydantic v2 (`BaseModel`, `ConfigDict(frozen=True, extra="forbid")`) for all domain records and API payloads. Use `Field` constraints (`ge=1`, `min_length=1`, `Literal[...]`) so invalid inputs fail clearly at the boundary.
- **Serialization convention:** Strictly **`snake_case`** JSON across Pydantic, MongoDB, FastAPI, MCP, and TypeScript. Serialize models using `model_dump(mode="json")` with timezone-aware UTC datetimes (`datetime.now(timezone.utc)`).
- **Error handling:** Raise typed subclasses of `CFOError` (`MDWFutils/cfo/exceptions.py`). Never swallow `Exception` silently; always preserve cause (`raise ... from exc`).
- **Immutability & idempotency:** Write pure helper functions where possible (`iri_mapping.py`, `validation.py`, `log_diagnosis.py`, `storage.py`). Enforce idempotency on `submit_job` (`Idempotency-Key`), `ingest_events` (`event_id`), and `claim_planned_operation` (`PLANNED -> PENDING`).
- **Zero legacy regressions:** Never break existing `mdwf_db` CLI commands, MongoDB v1 collections, or the existing 289 unit tests.

## 4. Frontend Coding Standards (`web/`)

- **Stack:** Vite + React 18 + TypeScript (`strict: true`, `noUnusedLocals: true`) + Tailwind CSS + Recharts.
- **Zero type drift:** Keep `web/src/api/types.ts` aligned 1:1 in `snake_case` with `outpost_api.py`'s `/openapi.json` schema. Do not invent camelCase aliases in API responses.
- **Modular tab registration:** Every reviewer view registers as a typed `WorkbenchTabPlugin` entry in `web/src/plugins/index.ts`.
- **Single-port Spin packaging:** Production build (`npm run build`) emits static files into `web/dist/` mounted at `/` by `outpost_api.py`. Keep `web/node_modules/` and `web/dist/` listed in `.gitignore`.
- **Visual quality bar:** Desktop-first layout for LBL/NERSC reviewer screens; clear status badges (`up`/`degraded`/`down`, `PLANNED`/`RUNNING`/`COMPLETED`/`FAILED`), readable monospace IDs (`facility_job_id`, `idempotency_key`), clean loading/empty/error states, and zero console errors.

## 5. Unit Test and Validation Standards (`tests/cfo/`, `web/`)

Every task and subtask is incomplete until behavioral tests prove **both happy paths and real failure boundaries**:

1. **Test observable contracts, not private internals:** Assert on returned models, HTTP status codes, persisted catalog states, and raised `CFOError` subclasses.
2. **Mandatory real-boundary coverage:**
   - Missing Globus token on authenticated IRI route (`IRIAuthError`, token value scrubbed from exception/repr) and transient HTTP `503` retry via `httpx.MockTransport` (Slice 0).
   - IRI `Idempotency-Key` replay (`hit`) and payload mismatch (HTTP `422` -> `IdempotencyConflictError`) (Slice 1).
   - Missing/invalid bearer token on `POST /api/v1/ingest/events` (HTTP `401`) (Slice 1).
   - Staging >4 MiB file (`StagingLimitError`) and `..` / absolute-path traversal (`PathTraversalError`) (Slice 1).
   - Unguarded `cfo_submit_job` call without `CFO_MCP_ALLOW_SUBMIT=1`, `confirm=True`, or unclaimed `PLANNED` record (`SubmitGuardrailError` / `CatalogConflictError`), plus two `PLANNED` operations (`facility_job_id=None`) coexisting on the same `site_id` under the partial unique index (Slice 1).
   - Run-bound default promotion rejecting mismatched `(operation_id, benchmark_id, scope_key)` or unvalidated/failed runs (Slice 2).
   - Secret/path redaction check verifying private CFS paths, usernames, and allocation IDs never appear in `export_amsc_bundle()` output (Slice 3).
   - Built-bundle check (`tests/cfo/test_built_workbench.py`) verifying FastAPI serves `web/dist/index.html` and every built `/assets/*` file with HTTP `200` (Slices 0-3).
3. **Contract parity:** Any repository test written for `FakeCatalogRepository` in `tests/cfo/test_catalog_contract.py` runs unchanged against `MongoCatalogRepository` when `CFO_TEST_MONGO_URL` is provided.
4. **No test pollution:** Always use pytest `tmp_path` fixtures; never write scratch files into repository root or real ensemble directories.

## 6. Repository Workflow, Hooks, and Pre-Handoff Verification

Before finishing any subtask or opening a pull request:

1. **Respect file ownership:** Modify only files listed under your task's **Owned Files** section. If a shared contract needs an unexpected change, stop and coordinate; never edit another slice's files silently.
2. **Run full local verification (no live DB or HPC needed) and report exact commands + results:**

```bash
# Python lint and full offline test suite
.venv/bin/ruff check MDWFutils tests
PYTHONPYCACHEPREFIX=/tmp/mdwf_pyc .venv/bin/pytest -q
PYTHONPYCACHEPREFIX=/tmp/mdwf_pyc .venv/bin/pytest tests/test_architecture_boundaries.py -q

# Frontend typecheck, unit tests, production build, and built-bundle serving check (Slice 0+)
npm --prefix web run typecheck
npm --prefix web test -- --run
npm --prefix web run build
PYTHONPYCACHEPREFIX=/tmp/mdwf_pyc .venv/bin/pytest tests/cfo/test_built_workbench.py -q
```

3. **Git hooks and design sign-off trailer (when committing):**
   - Enable hooks once per clone: `git config core.hooksPath .githooks`.
   - Compute the current 12-hex digest of [docs/design-review.md](../design-review.md):

```bash
python3 -c "import hashlib, pathlib; print(hashlib.sha256(pathlib.Path('docs/design-review.md').read_bytes()).hexdigest()[:12])"
```

   - Append `Design-Signed-Off-By: <agent-or-author> (<12-hex-digest>)` to non-merge commit messages (`.githooks/commit-msg` rejects commits without it).
4. **Check `git status --short`** to verify no stray scratch files, `.env` files, or build outputs are untracked or staged.
