# Operating Guide

This runbook covers the **currently implemented NERSC Perlmutter runtime** and the **target LBL Lakehouse Hub and HPSS operations** *(designed, not yet implemented)*.
For architectural rationale and data contracts, see [core-design.md](core-design.md) and [format-spec.md](format-spec.md).

---

## 1. Present Runtime: NERSC Perlmutter

### 1.1 Environment Variables

| Variable | Required | Default / Purpose |
| :--- | :--- | :--- |
| `MDWF_DB_URL` | Yes (for DB commands) | MongoDB connection string. Keep local credentials in ignored `config/*.env` files and source them before running CLI commands; never commit credential files. |
| `MDWF_CREADER_PATH` | For `mres`, `meson2pt`, `omega` ingestion | Path to the WIT `Creader` binary. Falls back to `/global/cfs/cdirs/m2986/cosmon/mdwf/software/build/wit_cpu/devel/extractor/Creader` when present on NERSC. |
| `MDWF_SOFTWARE_ROOT` | Optional (`build` commands) | Root directory for source, build, install, and generated build scripts. Defaults to `/global/cfs/cdirs/m2986/cosmon/mdwf/software`. |

### 1.2 Ensemble Directory Layout

`mdwf_db init-db` creates `TUNING/` and `ENSEMBLES/` under the target base directory (use `--base-dir local_test` for local development).
Script generators and scanners operate on ensemble-owned subdirectories:

- `cnfg/slurm/` and `cnfg/HMCparameters.in`: HMC SLURM scripts and XML inputs (`hmc-script`, `hmc-xml`).
- `cnfg_<SMEARTYPE><SMITERS>/`: GLU gauge-smearing inputs and SLURM scripts (`smear-script`, `glu-input`).
- `cnfg_coul/` (or configured Coulomb directory): GLU Coulomb gauge-fixing inputs and scripts (`coulomb-script`).
- `t0/`: Wilson/gradient flow scripts and `t0.<cfg>.out` outputs (`wflow-script`, `gauge_obs` ingestion).
- `mres/`, `mres_mq/`, `meson2pt/`, `omega/`, `Zv/`: WIT measurement scripts, inputs, and binary `DATA/` outputs.
- `$MDWF_SOFTWARE_ROOT/scripts/` and `grid_scripts/`: generated software build scripts and `Nf2p1p1_<action>.cc` sources.

### 1.3 Routine Ensemble & Measurement Workflows

1. **Inspect status and scan configurations:**
   ```bash
   mdwf_db status
   mdwf_db scan -e <ensemble>
   ```
   Ensemble identifiers accept a numeric ID (`-e 5`), a nickname (`-e a06m343`), a path (`-e ./path`), or the current directory (`-e .`).

2. **Generate SLURM scripts and input files (generate-only; submit with `sbatch` manually):**
   ```bash
   mdwf_db smear-script --params
   mdwf_db smear-script -e <ensemble> -i SMEARTYPE=STOUT -i SMITERS=8 --dry-run
   mdwf_db meson2pt-script -e <ensemble> -j time=04:00:00 --update
   ```
   Stored defaults from `ensemble_defaults` load automatically per `(ensemble_id, command, variant)`. Pass `--no-defaults` to ignore saved defaults, `--update` to persist storable parameter overrides, and `--dry-run` to preview without writing files.

3. **Ingest and export measurements:**
   ```bash
   mdwf_db ingest gauge-obs -e <ensemble> --dry-run
   mdwf_db ingest all -e <ensemble>
   mdwf_db query -e <ensemble> -t gauge_obs -o gauge_obs.csv
   mdwf_db query -e <ensemble> -t meson2pt -o meson2pt.h5
   ```
   Supported measurement types are `gauge_obs`, `mres`, `meson2pt` (including valence/quark variant folders), and `omega` (`omega_pos` and `omega_neg` parity channels). Export formats (`.h5`, `.hdf5`, `.csv`, `.json`) are implemented in `MDWFutils/cli/writers.py`.

4. **Software builds and Grid HMC code generation:**
   ```bash
   mdwf_db build init-site
   mdwf_db build wit-stack
   mdwf_db build grid init -e <ensemble>
   mdwf_db build grid cc -e <ensemble>
   mdwf_db build grid gpu -e <ensemble> --register-paths
   ```
   `mdwf_db build` only renders scripts and C++ sources. Generated scripts require `MDWF_DB_URL` and `mdwf_db` on `PATH` when run on a Perlmutter login node so build operations log to MongoDB. Grid builds expect the Grid source tree under `$MDWF_SOFTWARE_ROOT/source/Grid/` and GMP/MPFR under `$MDWF_SOFTWARE_ROOT/install/`.

5. **HPSS and Globus archiving (`mdwf_db archive`):**
   ```bash
   mdwf_db archive scan-hpss --dry-run
   mdwf_db archive scan-hpss
   mdwf_db archive status
   mdwf_db archive plan -e <ensemble>
   mdwf_db archive script -e <ensemble> --dry-run
   mdwf_db archive script -e <ensemble> -A m2986
   mdwf_db archive scrontab -A m2986
   ```
   Run `mdwf_db archive scan-hpss` first to reconcile pre-existing HPSS backups under `/nersc/projects/cosmon/mdwf/ENSEMBLES/<nickname>_b...` into `ensemble["archives"]` so incremental plans skip already-archived configs and RNG checkpoints.
   `mdwf_db archive script` is generate-only and writes an executable Perlmutter `-q xfer` Slurm script (`--qos=xfer`, `-C cron`, no `-N`), JSON plan, and per-unit file lists under `<ensemble_dir>/archive/`.
   By default (`--strategy auto`), it chunks `cnfg`, `cnfg/rng`, and measurement directories into separate ~200 GiB `.tar` archives on `$PSCRATCH/mdwf_archive/` (`staged_tar_hsi`), switches `cnfg` to direct `hsi cput` (`direct_hsi`) when single configs exceed 50 GiB, excludes derived smeared directories (`cnfg_STOUT*`) unless `--include-derived` is passed, uploads SHA-256 manifests alongside every artifact, records verified units in MongoDB via `mdwf_db archive record`, and removes `$PSCRATCH` staging tars only after remote HPSS size verification succeeds.
   Keep `~/.netrc` fresh (by running `hsi -q "pwd"` on a login node) before submitting `-q xfer` archive jobs or enabling periodic `scrontab` checks.

### 1.4 Operational Guardrails

- Confirm the target ensemble and database before running mutating commands (`ingest --clear`, `remove-ensemble`, `clear-history`, `update`).
- `hmc-xml` `lvl_sizes` must align manually with `grid_build.nlvl1` and the Hasenbusch mass count.
- Generated batch exit traps currently call `mdwf_db update` directly against `MDWF_DB_URL` and tolerate network drops with `|| true`.

---

## 2. Target Operations: LBL Lakehouse Hub, Spooling, & HPSS Archival *(Designed, Not Yet Implemented)*

This section defines the planned operating structure for Phases 2 and 3 (see [core-design.md](core-design.md) and [TODO.txt](TODO.txt)).

### 2.1 Off-Cluster LBL Lakehouse Hub *(Designed, Not Yet Implemented)*

- **Stack:** Single `docker-compose` deployment on an LBL server running `Caddy` (TLS termination), `oauth2-proxy` (OIDC browser auth), `FastAPI` (OpenAPI Hub), an internal-network database (`PostgreSQL + JSONB` or `MongoDB`, pending ADR `0003`), and a replicated `.h5` Lakehouse cache volume.
- **Database backups:** Automated nightly `pg_dump` or `mongodump --gzip` with rolling local retention and off-host replication.
- **Access model:** Browser sessions authenticate via OIDC (`X-Forwarded-Email`); CLI clients and batch jobs authenticate via hashed bearer tokens (`Authorization: Bearer ...`) scoped by Workspace role (`public`, `viewer`, `operator`, `admin`) and per-site compute entitlements (`allowed_sites`).
- **Failover:** The identical Compose stack can be redeployed to NERSC Spin or a cloud VM if port 443 routing or the LBL host is unavailable.

### 2.2 Lock-Free Compute-Node Spooling *(Designed, Not Yet Implemented)*

- Compute nodes never open SQLite files on Lustre or Spectrum Scale and never depend on direct database sockets.
- Mid-job and `exit_trap` hooks attempt a short-timeout HTTPS `POST` to the Hub. On failure or offline compute nodes, the CLI writes one immutable JSON [Spool Event](../GLOSSARY.md) per update into `<dataset_dir>/.mdwf_spool/<utc_iso>_<scheduler_job_id>_<seq>.json` using atomic `write` + `rename`.
- Subsequent login-node CLI runs or Perlmutter `scrontab` jobs replay spooled files idempotently in timestamp order and prune acknowledged events.

### 2.3 Target HPSS & Globus Enhancements *(Designed, Not Yet Implemented)*

- Phase 2A `mdwf_db archive` (`staged_tar_hsi`, `direct_hsi`, `globus_sync`, `scrontab`) is implemented for present MongoDB v1 usage (see §1.3).
- Phase 3 will move archive records into the dedicated Layer 0 `archives` collection/table behind the LBL Lakehouse Hub and add lock-free `.mdwf_spool/` replay for `xfer` transfer jobs when the Hub is offline.
