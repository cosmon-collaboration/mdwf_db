# Core Architecture & Roadmap Specification

This document specifies both the **currently implemented baseline** in `MDWFutils` and the **designed target architecture** (*marked designed, not yet implemented*) guiding incremental development toward a multi-HPC, federated scientific Lakehouse platform.

---

## 1. Architectural Thesis: A Narrow-Waist Open Platform

With AI coding assistants making custom fitting scripts, bespoke dashboards, and workflow adapters straightforward for individual researchers to build, **a platform succeeds by standardizing self-describing data formats, provenance contracts, and federation protocols rather than locking users into a monolithic application or single vendor.**

The architecture follows an **hourglass ("narrow-waist")** model:

1. **Narrow Waist (Strictly Specified & Maintained):**
   * **3-Tier Schema Hierarchy:** A domain-agnostic **Layer 0 Lakehouse Core** (`Dataset`, `Location`, `Artifact`, `Build`, `Operation`, `ArchiveRecord`), specialized by a **Layer 1 Domain Scheme** (`lattice`, owning spacetime geometry, trajectory indexing, FAIR/ILDG mappings, and action/executable compatibility rules), and instantiated by **Layer 2 Workflow Packs** (`lattice.cosmon_dwf` for Möbius Domain Wall Fermions with Grid, WIT, and GLU). Keeping Layer 0 free of physics-specific nouns allows future non-lattice or non-physics domains to reuse the entire storage, archival, auth, and federation stack without core schema changes.
   * **Self-Describing Lakehouse Artifacts:** Checksummed open array files (HDF5 / Parquet) carrying embedded schema and fingerprint headers alongside transactional database manifests.
   * **Open HTTPS Introspection & Federation Contract (OpenAPI):** Allows many independent, self-hosted Lakehouses to be queried uniformly as named `remotes`.
2. **Wide Top & Bottom (Vendor and Workflow Freedom):**
   * Collaborations choose their own database engine (`PostgreSQL + JSONB` or `MongoDB`), hosting environment (institutional VM, NERSC Spin, cloud), OIDC identity provider (Google, CILogon, institutional SSO), HPC batch scheduler (`SLURM`, `PBS`, `Flux`), archival transport (`tar`+`hsi`, `Globus`, object storage), and analysis/UI plugins (`gvar`/`lsqfit`, `xarray`, notebooks, custom Python widgets).
   * Job submission (`sbatch` / `qsub`) remains explicitly human-authorized on compute clusters; platform tools render, preview, validate, and stage scripts and metadata.

### 1.1 Infrastructure Maintenance Boundary

| Maintained by Core Infrastructure | Owned by Domain Schemes, Collaborations, & User Workflows |
| :--- | :--- |
| Layer 0 envelopes (`Dataset`, `Artifact`, `Location`, `Build`, `Operation`, `ArchiveRecord`), generic compatibility-hook protocol, and HDF5/Parquet Lakehouse header rules | Layer 1 Domain Schemes (`lattice` parent scheme; future non-lattice domains) and Layer 2 Workflow Packs (`lattice.cosmon_dwf`, HISQ, Clover, etc.) |
| Vendor-neutral `StorageRepository` interface plus reference `PostgreSQL (JSONB)` and `MongoDB` adapters | Choice of hosting venue, database vendor, OIDC provider, and HPC batch job submission |
| Reference FastAPI HTTPS Hub, multi-remote `HttpApiBackend` client, and lock-free compute-node `.mdwf_spool/` event queue *(designed, not yet implemented)* | Bespoke correlator fitters, multi-analyst crosscheck widgets (`ui_plugins/`), notebooks, and custom agent scripts |
| Plugin interfaces (`ContextBuilder`, `BaseScanner`/`BaseParser`, `ArchiveDriver`, sandboxed `CatalogClient`) | Site-specific paths, allocation accounts, and compiled simulation binaries or containers |

---

## 2. Implemented Baseline (Present State)

The following modules are active in production today on NERSC Perlmutter:

* **CLI & Command Introspection (`MDWFutils/cli/`):** Dynamic subcommand discovery (`main.py`), template-method `BaseCommand` (`command.py`) handling `-e/--ensemble` resolution, `-i`/`-j` `KEY=VALUE` parameter merging, per-ensemble/per-variant stored defaults with staleness warnings, `--dry-run`, and JSON command/parameter schema export (`introspect.py`).
* **Storage Interface & MongoDB Adapter (`MDWFutils/backends/`):** Abstract `DatabaseBackend` (`base.py`) and `MongoDBBackend` (`mongodb.py`) managing `ensembles`, `operations`, `measurements`, and `ensemble_defaults` via direct `MDWF_DB_URL` connections. Database driver imports are confined to concrete backend adapters and verified by `tests/test_architecture_boundaries.py`.
* **Job & Build Generation (`MDWFutils/jobs/`, `MDWFutils/build/`, `MDWFutils/templates/`):** Schema-driven `ContextBuilder` / `WitGPUContextBuilder` subclasses and Jinja2 templates generating SLURM batch scripts and XML/WIT/GLU inputs, plus Perlmutter software build scripts and Grid `Nf2p1p1` C++ sources.
* **Measurement Ingestion & Export (`MDWFutils/scanners/`, `MDWFutils/parsers/`, `MDWFutils/ingest/`, `MDWFutils/cli/writers.py`):** `Scanner → Parser → MeasurementIngestor` pipeline and `.h5`/`.csv`/`.json` exporters for `gauge_obs`, `mres`, and `meson2pt` (including valence mass and quark-subset variant folders).

### Current Baseline Limitations Addressed by the Target Design
1. **Single-path ensemble identity:** `ensembles` currently indexes a single POSIX `directory` string rather than multi-HPC and tape `locations`.
2. **Hardcoded DWF schema & build tracking:** `PhysicsParams` (`MDWFutils/schemas/validators.py`) requires Möbius DWF $N_f=2+1+1$ fields (`beta, b, Ls, mc, ms, ml, L, T`), requiring `mdwf_db build init-site` to create a synthetic `"software"` ensemble with placeholder physics to log compiler builds.
3. **Hardcoded measurement switches:** `status`, `scan`, `ingest`, and `query` branch directly on `['gauge_obs', 'mres', 'meson2pt']`.
4. **Direct database connections from compute jobs:** Batch scripts invoke `mdwf_db update` directly against `MDWF_DB_URL` and drop updates (`|| true`) if the database is unreachable during job exit traps; integer IDs use non-atomic `max + 1` queries.

---

## 3. Target System Architecture *(Designed, Not Yet Implemented)*

### 3.1 Federated Multi-Lakehouse Hub & Lock-Free HPC Spooling

```text
  [Peer Lakehouse Hub] <--- HTTPS (OpenAPI) ---> [CLI / Scripts / Future MCP]
                                                        |
  [NERSC Perlmutter]                                    | Outbound HTTPS (443)
   |- Group CFS (configs + .h5 Lake)                    v
   |- Globus Sharing (gc_arxiv)         [LBL Lakehouse Hub (Docker Compose)]
   |- HPSS Tape (tar+hsi / direct hsi)   |- Caddy TLS + oauth2-proxy (OIDC)
   |- .mdwf_spool/*.json (lock-free) --> |- FastAPI Service + OpenAPI
                                         |- StorageRepository (Postgres JSONB | MongoDB)
                                         |- Replicated .h5 Lakehouse Cache
                                         |- Python UI Shell + Sandboxed ui_plugins/
```

* **Off-Cluster HTTPS Hub:** Each collaboration runs an off-cluster Hub (for Cosmon, an LBL lab-network server surviving Perlmutter maintenance) with the database isolated on a private internal network behind FastAPI.
* **No SQLite on HPC Parallel Filesystems:** Parallel filesystems such as Lustre (`$PSCRATCH`) and Spectrum Scale (`/global/cfs`) exhibit locking failures under POSIX `fcntl` byte-range locks. HPC clients never use local SQLite files; they connect over HTTPS via an `HttpApiBackend` implementing `StorageRepository`.
* **Lock-Free Compute-Node Spooling:** Mid-job and `exit_trap` updates attempt a short-timeout HTTPS `POST` to the Hub. When compute nodes lack external network access or the Hub is unreachable, the CLI writes **one separate, uniquely named immutable JSON file per event** (`<dataset_dir>/.mdwf_spool/<utc_ts>_<job_id>_<seq>.json`) via atomic `write` + `rename` (requiring zero POSIX file locks). Subsequent login-node CLI calls or `scrontab` jobs flush spooled events in timestamp order.
* **Multi-Remote Federation:** Clients configure one or more named `remotes`, querying `public` catalogs without credentials and private workspaces with per-remote bearer tokens.

### 3.2 Lattice Lakehouse Storage Split & Database Vendor Freedom

* **Lakehouse Split (Unifying Catalog & Bulk HDF5 Workflows):**
  * *Inline in Database:* Dataset/Ensemble metadata, `locations`, `builds`, `operations`, `archives`, completion bitmaps, and **lightweight per-sample scalar summaries** (plaquette, topological charge $Q$, $t_0$, $w_0$, HMC $\Delta H$/acceptance, $m_{\text{res}}$).
  * *Open Lakehouse Files (`artifact_ref`):* Multi-dimensional correlator packs (2pt, mixed-action valence/stout runs, and larger 3pt or multi-hadron matrices that would exceed MongoDB's 16 MB BSON document limit) reside in checksummed, self-describing `.h5` / `Parquet` files referenced by database manifests (`format-spec.md`). Compact `.h5` packs can be mirrored to the Hub's local cache so fitting plugins remain operational during HPC outages.
* **Vendor-Neutral `StorageRepository`:** Only domain methods and Pydantic models cross the storage seam—never `ObjectId`, `$set`, or raw SQL. Prior to the Phase 3 Hub cutover, `PostgreSQL + JSONB` (permissive open-source license, ACID foreign keys, atomic identity columns) and `MongoDB` will be evaluated behind this seam so self-hosting groups can deploy either engine.

### 3.3 Proxy-Offloaded Auth & Two-Axis Authorization

* **Zero Security Busywork (`Caddy` + `oauth2-proxy`):** Offload TLS certificates, Google Auth / CILogon OIDC flows, session cookies, and CSRF to `Caddy` + `oauth2-proxy` in Docker Compose. FastAPI reads the trusted `X-Forwarded-Email` header for browser sessions and validates `sha256(Bearer token)` for CLI and job tokens.
* **Two Orthogonal Permission Axes:**
  1. **Workspace Role (`public` | `viewer` | `operator` | `admin`):** Grants read/write access to collaboration metadata and `.h5` Lakehouse datasets; theorists and analysts require no HPC cluster accounts.
  2. **Per-Site Compute Entitlement (`allowed_sites`):** Required to render or stage job and build scripts targeting a specific HPC cluster (`perlmutter`, `frontier`, `aurora`). Raw filesystem paths and allocation accounts are redacted on `public` views.
* **Dry-Run Previews & Optional User-Delegated Staging:** The Hub renders in-memory dry-run previews (exact CLI command, target paths, rendered `.sh`/`.in`/`.xml` contents, and parameter diffs). Files are materialized on an HPC either by running the CLI under the user's cluster account or via an optional `FacilityConnector` (such as NERSC's Superfacility API acting strictly with that user's own NERSC token).

### 3.4 Pluggable Workflow Packs, Backup Drivers, & Python UI Plugins

* **Declarative Packs + Python Hooks:** `pack.yaml` files declare parameter schemas, units, table columns, and file format patterns (`grid_scidac_checkpoint`, `nersc`, `ildg_lime`, `hdf5`). Non-trivial derived math (such as EOFA Hasenbusch mass ladders), binary parsers (`Creader`), code generators, and scheduler headers (`slurm`, `pbs`, `flux`) attach via standard Python `entry_points`.
* **First-Class `builds` & `ExecutableSpec`:** Replaces the synthetic `"software"` physics ensemble with a dedicated `builds` model supporting native binaries, containers (`podman-hpc`, `shifter`, `apptainer`), and module environments, checked against Dataset compatibility fingerprints.
* **Strategy-Configurable `ArchiveDriver` (No Single-Tool Lock-In):** Because facility tape tools change or experience bugs (such as `htar` availability on NERSC) and file sizes span kilobytes to 100+ GB per fine-lattice gauge configuration, archival strategies are configurable per site/tier:
  1. `staged_tar_hsi`: Bundles coarse configs, **RNG checkpoints (`cnfg/rng/ckpoint_EODWF_rng.*`)**, and measurement folders into 100 GB–1 TB POSIX `.tar` archives with `SHA256` manifests on `$PSCRATCH`, then transfers via `hsi cput` (requiring no `htar` dependency).
  2. `direct_hsi`: Streams multi-10 GB gauge configurations directly via checksummed `hsi cput` while tar-bundling small companion `rng/` files.
  3. `globus_sync` / `rsync_mirror`: Replicates published or shared ensembles and `.h5` packs to Globus sharing endpoints (such as `/global/cfs/cdirs/gc_arxiv/...`) or peer clusters.
  4. *Hub DB Backups:* Automated nightly `pg_dump` / `mongodump --gzip` with rolling local retention plus off-host replication.
* **100%-Python UI Shell & Sandboxed `ui_plugins/`:** Eliminates all `subprocess.run(..., shell=True)` patterns and shared static passwords. Core status, query, and schema-driven script preview pages live alongside a drop-in `ui_plugins/` interface where collaborators write pure-Python analysis widgets (`gvar`, `lsqfit`, `xarray`, `plotly`) consuming a read-only `CatalogClient` and per-session temporary directories.

---

## 4. Reversibility & Escape-Hatch Matrix

| Potential Friction Scenario | Pre-Planned Fallback / Adjustment |
| :--- | :--- |
| Institutional firewall delay exposing port 443 on the LBL server, or single-host maintenance downtime | Identical `docker-compose` stack deploys to NERSC Spin or a cloud VM; local CLI catalog cache plus `.mdwf_spool/` keep HPC runs unblocked while the Hub is offline. |
| Self-hosting collaborations require PostgreSQL instead of MongoDB (or vice versa) | Strict `StorageRepository` interface confines database engine differences to a single backend adapter module. |
| Multi-hadron matrices or 3pt functions exceed database row/BSON limits | Lakehouse `artifact_ref` manifests keep bulk tensors in open `.h5` files from the start while scalar summaries remain queryable in the catalog. |
| Queued self-resubmitting HMC SLURM chains span the database cutover window | Maintain a `/v1/operations/update` compatibility endpoint and spool translator across the transition window so in-flight jobs record completion cleanly. |

---

## 5. Incremental Delivery Roadmap

Development proceeds incrementally on `main` via small, tested pull requests without breaking active Perlmutter workflows, executing **one coordinated schema and server cutover** in Phase 3:

1. **Phase 1 — Repository Harness, Governance, & Specifications (In Progress):** Consolidate `pyproject.toml`, fix `.gitignore`, add AST boundary tests and GitHub Actions CI, establish prose/review skills and `.githooks/`, rewrite tracked `AGENTS.md` and `CONTRIBUTING.md`, and publish living specs + foundational ADRs.
2. **Phase 2 — `htar`-Independent Backups & Internal Plugin Seams (v1 DB Compatible):** Deliver `mdwf_db archive` (`staged_tar_hsi`, `direct_hsi`, `rng/` checkpoints, Globus `gc_arxiv`, and Perlmutter `scrontab` templates); refactor hardcoded action/measurement `if/elif` chains into internal Pack and `StorageRepository` registries without breaking v1 CLI users.
3. **Phase 3 — Off-Cluster LBL Lakehouse Hub & Single Schema Cutover:** Benchmark/select `PostgreSQL + JSONB` vs. `MongoDB` via ADR; deploy `Caddy` + `oauth2-proxy` + FastAPI Hub + `.h5` Lakehouse manifests + `HttpApiBackend` + `.mdwf_spool/`; run the tested NERSC v1 → LBL Hub migration in one scheduled cutover.
4. **Phase 4 — Python Workbench UI & Federated Open-Science Remotes:** Ship the clean Python UI shell, structured `-i`/`-j` dry-run script previewer, and sandboxed `ui_plugins/` (porting correlator fitting and crosscheck workflows without `shell=True`); enable `public` read-only Cosmon catalog access and multi-remote queries.
5. **Phase 5 — Domain Generalization Proof, Agnostic Packaging, & End-User MCP:** Introduce a collaboration-agnostic package/CLI name (retaining `mdwf_db` as a compatible alias), validate generality with a second non-DWF/multi-scheduler Pack, and ship a read + dry-run **MCP server** and portable user skills atop the stabilized API and format contracts.

---

## 6. Architectural References

* **Data Lakehouse Architecture:** M. Armbrust, A. Ghodsi, R. Xin, M. Zaharia, *"Lakehouse: A New Generation of Open Platforms that Unify Data Warehousing and Advanced Analytics,"* CIDR (2021).
* **HPC API & Cross-Facility Workflows:** D. Bard et al., *"LBNL Superfacility Project Report,"* `arXiv:2206.11992` / `doi:10.2172/1875256` (2022).
* **Scientific Provenance & Plugin Engines:** S. P. Huber et al., *"AiiDA 1.0, a scalable computational infrastructure for automated reproducible workflows and data provenance,"* *Sci. Data* 7, 300 (`arXiv:2003.12476`, 2020); M. Uhrin et al., *Comput. Mater. Sci.* 187, 110086 (`arXiv:2007.10312`, 2021).
* **FAIR Lattice QCD Federation:** B. B. Sagar et al., *"International Lattice Data Grid 2.0: Status and Progress,"* `arXiv:2502.09253` (2025); F. Karsch, H. Simma, T. Yoshie, *"The International Lattice Data Grid — towards FAIR data,"* `arXiv:2212.08392` (2023).
* **Disaggregated Control vs. Data Portals:** K. Chard, E. Dart, I. Foster et al., *"The Modern Research Data Portal: a design pattern for networked, data-intensive science,"* *PeerJ Comput. Sci.* 4:e144 (`doi:10.7717/peerj-cs.144`, 2018).
* **Relational + JSONB vs. Document Data Models:** M. Stonebraker, A. Pavlo, *"What Goes Around Comes Around... And Around...,"* *ACM SIGMOD Record* 53(2), 21–37 (`doi:10.1145/3685980.3685984`, 2024).
