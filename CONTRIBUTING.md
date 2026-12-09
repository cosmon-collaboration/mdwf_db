# Contributing to MDWFutils

Thank you for contributing to `MDWFutils` (`mdwf_db`).
This guide covers local setup, git hooks, code quality checks, and pull request conventions.

## Development Setup

Python 3.12+ is required.
Package metadata, dependencies, pytest settings, and ruff lint rules live in [pyproject.toml](pyproject.toml).

Using `uv` (recommended):

```bash
uv sync --extra dev
```

Using `pip`:

```bash
python -m pip install -e ".[dev]"
```

For local manual testing with ensemble directories, always pass `--base-dir local_test` to `mdwf_db init-db` or `mdwf_db add-ensemble` rather than creating `TUNING/` or `ENSEMBLES/` at the repository root.

## Git Hooks and Design Review Sign-Off

Enable the version-controlled repository hooks once per clone:

```bash
git config core.hooksPath .githooks
```

The hooks enforce two lightweight checks locally:

- `.githooks/pre-commit`: blocks accidentally staged credential files (`config/*.env`, `.env*`), runs `ruff check` on staged Python files, and runs `tests/test_architecture_boundaries.py` when code or governance files change.
- `.githooks/commit-msg`: verifies that non-merge commits carry a `Design-Signed-Off-By: <name> (<12-hex-digest>)` trailer matching the current SHA-256 prefix of [docs/design-review.md](docs/design-review.md).

Review [docs/design-review.md](docs/design-review.md) before committing and compute the current digest with:

```bash
python3 -c "import hashlib, pathlib; print(hashlib.sha256(pathlib.Path('docs/design-review.md').read_bytes()).hexdigest()[:12])"
```

## Running Tests and Lint

Run the full check suite before opening a pull request:

```bash
uv run ruff check MDWFutils tests
uv run pytest -q
```

Or using a local virtual environment:

```bash
.venv/bin/ruff check MDWFutils tests
PYTHONPYCACHEPREFIX=/tmp/mdwf_pyc .venv/bin/pytest -q
```

Unit tests run without MongoDB using `FakeBackend` and temporary directories (see [tests/README.md](tests/README.md)).
Integration tests marked `@pytest.mark.integration` require `MDWF_DB_URL`.

## Documentation and Architecture Standards

- Follow [.agents/skills/repo-prose/SKILL.md](.agents/skills/repo-prose/SKILL.md) for all Markdown docs and docstrings: describe live behavior in present tense, mark unimplemented design sections with `*(designed, not yet implemented)*`, and keep relative links valid.
- Match domain terminology to [GLOSSARY.md](GLOSSARY.md).
- Read [docs/core-design.md](docs/core-design.md) and [docs/format-spec.md](docs/format-spec.md) before introducing new storage, schema, or workflow seams.
- Record a sparse ADR under [docs/adr/](docs/adr/0001-narrow-waist-lakehouse-and-three-tier-packs.md) when a decision is hard to reverse, surprising without context, and involves real trade-offs.
- Coding agents should follow [AGENTS.md](AGENTS.md).

## Pull Request Workflow

1. Create a short-lived feature or docs branch from up-to-date `main`.
2. Keep pull requests focused on a single logical slice (see [docs/TODO.txt](docs/TODO.txt)).
3. Update or remove corresponding items in [docs/TODO.txt](docs/TODO.txt) in the same commit that resolves them.
4. Ensure `ruff check`, `pytest -q`, and architecture boundary tests pass before requesting review.
