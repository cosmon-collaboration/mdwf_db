# Narrow-Waist Lakehouse Storage Split and Three-Tier Schema Hierarchy

Status: accepted

We separate the platform into a strict **narrow waist**—a domain-agnostic Layer 0 Lakehouse Core (`Dataset`, `Location`, `Artifact`, `Build`, `Operation`, `ArchiveRecord`), a Layer 1 Domain Scheme (`lattice`), and Layer 2 Workflow Packs (`lattice.cosmon_dwf`)—while storing lightweight scalar summaries inline in the database and bulk numerical tensors in self-describing, checksummed HDF5/Parquet files referenced by `Artifact` manifests behind a vendor-neutral `StorageRepository`.

## Considered Options

- **Extend the current flat DWF-specific MongoDB documents in place:** Rejected because `PhysicsParams` hardcodes Möbius DWF $N_f=2+1+1$ fields (forcing synthetic `"software"` ensembles for compiler builds), binds ensemble identity to a single POSIX path, and hits MongoDB's 16 MB BSON document limit on multi-hadron or three-point correlator matrices.
- **Replace the catalog with pure HDF5 files and directory conventions (no transactional database):** Rejected because multi-site location tracking, operation history, access control, and fast cross-ensemble queries require a transactional catalog.
- **Narrow-waist 3-tier schema + Lakehouse split (chosen):** Keeps core storage, archival, auth, and federation code free of physics-specific nouns so sibling actions (HISQ, Clover) or non-lattice domains reuse the infrastructure, while keeping bulk `.h5` files standalone-readable without a live database.

## Consequences

- Concrete database drivers (`pymongo`, `bson`, `psycopg`, `sqlite3`) remain confined to `MDWFutils/backends/` adapters (enforced by `tests/test_architecture_boundaries.py`), keeping `PostgreSQL + JSONB` and `MongoDB` swappable behind `StorageRepository`.
- Compatibility between a `Build` and a `Dataset` is evaluated through canonicalized `compatibility_fingerprint` digests owned by the Layer 1 Domain Scheme rather than hardcoded CLI conditionals.
- Every managed `.h5` file must embed the root Lakehouse header attributes specified in [format-spec.md](../format-spec.md) so analysis scripts remain decoupled from any single database engine.
