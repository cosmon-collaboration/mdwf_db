# MDWFutils (`mdwf_db`)

Metadata catalog, SLURM script/input generator, software build script generator, and measurement ingestion CLI for Domain Wall Fermion (DWF) lattice QCD ensembles.

## What Works Today

- **Ensemble & operation tracking:** MongoDB-backed catalog (`ensembles`, `operations`, `measurements`, `ensemble_defaults`) managed through `mdwf_db`.
- **Job & input generation:** Schema-driven Jinja2 generators for Grid HMC (`hmc-script`, `hmc-xml`), GLU smearing and Coulomb gauge fixing (`smear-script`, `coulomb-script`, `glu-input`), gradient flow (`wflow-script`), and WIT measurements (`mres-script`, `mres-mq-script`, `meson2pt-script`, `omega-script`, `zv-script`, `wit-input`).
- **Software build scripts:** Perlmutter GPU/CPU dependency scripts and Grid `Nf2p1p1` C++ source generation (`mdwf_db build`).
- **Measurement ingestion & export:** Scanners, parsers, and `.h5`/`.csv`/`.json` exporters for `gauge_obs`, `mres`, `meson2pt` (including valence/quark variants), and `omega` (`omega_pos`/`omega_neg`).

## Quick Start

Requires Python 3.12+.

```bash
# Install with uv (recommended)
uv sync --extra dev

# Or install editable with pip
python -m pip install -e ".[dev]"
```

Inspect available subcommands and parameters without a database connection:

```bash
mdwf_db --help
mdwf_db build --help
mdwf_db smear-script --params
```

For database-backed commands, set `MDWF_DB_URL` (never commit `config/*.env` files):

```bash
export MDWF_DB_URL="mongodb://..."
mdwf_db status
```

## Running Tests & Lint

```bash
uv run ruff check MDWFutils tests
uv run pytest -q
```

Unit tests run offline using `FakeBackend` and temporary directories (see [tests/README.md](tests/README.md)).

## Documentation

| Document | Purpose |
| :--- | :--- |
| [docs/operating.md](docs/operating.md) | Environment variables, NERSC Perlmutter workflows, and planned Hub/HPSS operations |
| [GLOSSARY.md](GLOSSARY.md) | Canonical domain vocabulary across Lakehouse core and `lattice` concepts |
| [docs/core-design.md](docs/core-design.md) | Present baseline and target narrow-waist Lakehouse architecture roadmap |
| [docs/format-spec.md](docs/format-spec.md) | Target 3-tier record envelopes, compatibility fingerprints, and HDF5 Lakehouse headers |
| [docs/adr/0001-narrow-waist-lakehouse-and-three-tier-packs.md](docs/adr/0001-narrow-waist-lakehouse-and-three-tier-packs.md) | ADR 0001: Narrow-waist Lakehouse split and 3-tier Domain Scheme / Workflow Pack hierarchy |
| [docs/adr/0002-off-cluster-https-hub-and-lock-free-spool.md](docs/adr/0002-off-cluster-https-hub-and-lock-free-spool.md) | ADR 0002: Off-cluster HTTPS Hub, no HPC SQLite, and lock-free compute-node spooling |
| [docs/adr/0003-postgresql-jsonb-catalog-backend.md](docs/adr/0003-postgresql-jsonb-catalog-backend.md) | ADR 0003: PostgreSQL + JSONB as the primary Lakehouse catalog backend |
| [CONTRIBUTING.md](CONTRIBUTING.md) | Development setup, git hooks, design-review sign-off, and PR conventions |
| [docs/design-review.md](docs/design-review.md) | Pre-commit architectural review checklist and digest trailer format |
| [docs/TODO.txt](docs/TODO.txt) | Active engineering queue and open external confirmations |
| [AGENTS.md](AGENTS.md) | Coding-agent guide and task-routing index |

## License

Licensed under the BSD 3-Clause License (declared in [pyproject.toml](pyproject.toml)).
The repository remains private pending institutional open-source release approval at LBL (tracked in [docs/TODO.txt](docs/TODO.txt)).
