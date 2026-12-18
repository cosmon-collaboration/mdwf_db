# AGENTS.md

Coding-agent guide for `MDWFutils` (`mdwf_db`), a Python package managing Domain Wall Fermion lattice QCD ensembles, SLURM job/input generation, software build scripts, and measurement ingestion.

## Task Routing

Load the matching reference before editing files in that branch:

| Task | Read First |
| :--- | :--- |
| Editing docs, specs, ADRs, or docstrings | `.agents/skills/repo-prose/SKILL.md`, `GLOSSARY.md` |
| Changing schemas, storage seams, or architecture | `docs/core-design.md`, `docs/format-spec.md`, `docs/adr/` |
| Changing runtime env vars, NERSC paths, or CLI workflows | `docs/operating.md` |
| Preparing commits, hooks, or PRs | `docs/design-review.md`, `CONTRIBUTING.md` |
| Choosing the next roadmap slice or open check | `docs/TODO.txt` |
| Implementing Cross-Facility Orchestrator (CFO) vertical slices | `docs/cfo/README.md`, `docs/cfo/agent-playbook.md`, `docs/cfo/architecture-spec.md` |

## Hard Invariants

- **Database adapter isolation:** Keep `pymongo`, `bson`, `psycopg`, `psycopg2`, and `sqlite3` imports strictly inside concrete adapters under `MDWFutils/backends/` (never in `base.py` or outside `backends/`).
- **Safe subprocesses:** Pass argument sequences to `subprocess.run(..., shell=False)`. Never use `shell=True`, `os.system()`, or `os.popen()` in `MDWFutils/`.
- **Present v1 runtime:** Preserve MongoDB-only runtime behavior unless the task explicitly requests another backend.
- **CLI parameter syntax:** Keep `-i`/`-j` overrides as `KEY=VALUE` tokens (dotted keys for nested WIT sections).
- **Secrets and live data:** Never read, print, or commit `config/*.env` or `.env*` files. Confirm target and side effects before running mutating DB commands or writing into real ensemble directories. Use `--base-dir local_test` for local scratch trees.
- **Single governance file:** Keep agent instructions in tracked `AGENTS.md` (do not create a separate `CLAUDE.md`).

## Codebase Conventions

- **Packaging:** Single source of truth is `pyproject.toml` + `uv.lock` (`requirements.txt` and `requirements-dev.txt` are editable shims). Console script: `mdwf_db = MDWFutils.cli:main`.
- **CLI discovery (`MDWFutils/cli/`):** `main.py` dynamically imports every module in `MDWFutils/cli/commands/` and calls `register(subparsers)`. Script/input generators subclass `BaseCommand` (`command.py`) and bind direct `job_builder_class` / `input_builder_class` references.
- **Defaults (`ensemble_defaults`):** Loaded automatically by `BaseCommand` keyed on `(ensemble_id, command, variant)`. Ephemeral params set `storable=False`; `--no-defaults` opts out; `--update` saves merged storable params; `--update` and `--dry-run` relax required-param validation.
- **Job and build templates (`MDWFutils/jobs/`, `MDWFutils/build/`, `MDWFutils/templates/`):** Schema-driven `ContextBuilder` / `WitGPUContextBuilder` subclasses with unique `type_name` and `ContextParam` declarations. Builders with non-empty `job_params_schema` are job builders; others are input builders.
- **Measurement pipeline (`MDWFutils/scanners/`, `MDWFutils/parsers/`, `MDWFutils/ingest/`, `MDWFutils/cli/writers.py`):** `Scanner -> Parser -> MeasurementIngestor` with upsert semantics. Supports `gauge_obs`, `mres`, `meson2pt` (with valence/quark variants), and `omega` (`omega_pos`/`omega_neg`). Binary parsers require `Creader` (`MDWF_CREADER_PATH` or NERSC default).
- **MongoDB collections (`MDWFutils/backends/mongodb.py`):** `ensembles`, `operations`, `measurements`, and `ensemble_defaults`. `resolve_ensemble_identifier()` accepts numeric ID, path, or nickname.

## Directory Map

- `MDWFutils/cli/`: argparse entrypoint, `BaseCommand`, introspection, writers, and `commands/`.
- `MDWFutils/backends/`: abstract `DatabaseBackend` and `MongoDBBackend`.
- `MDWFutils/jobs/` & `MDWFutils/build/`: SLURM/input builders and Perlmutter/Grid build generators.
- `MDWFutils/scanners/`, `MDWFutils/parsers/`, `MDWFutils/ingest/`: measurement discovery, parsing, and ingestion.
- `MDWFutils/schemas/`: Pydantic validators and schema definitions.
- `MDWFutils/templates/`: Jinja2 templates for SLURM scripts, inputs, and build scripts.
- `tests/`: pytest suite using `FakeBackend` and `tmp_path` fixtures (no live DB required by default).

## Verification

Run lint and unit tests before finishing any edit:

```bash
uv run ruff check MDWFutils tests
uv run pytest -q
```

If `uv` is unavailable, run directly from `.venv`:

```bash
.venv/bin/ruff check MDWFutils tests
PYTHONPYCACHEPREFIX=/tmp/mdwf_pyc .venv/bin/pytest -q
```

Low-impact CLI smoke checks (no database needed):

```bash
mdwf_db --help
mdwf_db build --help
mdwf_db smear-script --params
```

When a real database is available and relevant, prefer read-only checks (`mdwf_db status`, `mdwf_db scan -e <ensemble>`) after setting `MDWF_DB_URL`. Check `git status --short` before finalizing.

## Stop Rules

- Stop and report a blocker when required credentials, live database access, ensemble files, or external binaries (`Creader`, Perlmutter toolchains) are unavailable and prevent requested verification.
- Stop and ask a narrow question only when missing information materially changes the design or carries production risk.
- State clearly in the final reply what changed, where, what verification ran, and any remaining gap.
