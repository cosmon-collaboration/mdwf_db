# Narrow-Waist Data & Lakehouse Format Specification

> **Status:** Target specification (*designed, not yet implemented* in runtime storage; governs upcoming schema, Pack, and migration work). Current v1 MongoDB document shapes live in `MDWFutils/backends/mongodb.py` and `MDWFutils/schemas/validators.py`.

This specification defines the vendor-neutral record envelopes, compatibility fingerprints, and self-describing HDF5 Lakehouse conventions that decouple scientific metadata from specific database engines, HPC clusters, and analysis tools.

---

## 1. Three-Tier Schema Hierarchy

Every persisted record separates universal governance metadata (**Layer 0**) from discipline-level invariants (**Layer 1**) and collaboration/code specifics (**Layer 2**):

* **Layer 0 — Universal Lakehouse Core:** Owns identity (`id` UUID), `workspace`, `visibility`, `locations`, `artifacts`, `builds`, `operations`, `archives`, and opaque `compatibility_fingerprint` strings. Layer 0 schemas contain **no** Lattice- or physics-specific field names.
* **Layer 1 — Domain Scheme (`lattice`):** Specializes `Dataset` as an `Ensemble` and `sample_key` as `config_number`; defines spacetime `geometry` (`[Lx, Ly, Lz, Lt]`), gauge/fermion block structure, thermalization threshold (`thermalized`), ILDG/`QCDml` export mappings, and Lattice compatibility rules. Non-lattice domains plug in as sibling Layer 1 schemes.
* **Layer 2 — Workflow Pack (`lattice.cosmon_dwf`, etc.):** Declarative `pack.yaml` manifest (plus optional Python `entry_points` hooks) specifying action parameters (`beta, b, Ls, ml, ms, mc`), units, default status-table columns, and file format descriptors (`grid_scidac_checkpoint`, `nersc`, `ildg_lime`, `wit_binary`, `hdf5`).

---

## 2. Canonical Record Envelopes (Layer 0 + `lattice` Example)

### 2.1 `Dataset` (`Ensemble` in `lattice`)

```json
{
  "id": "ens_01JEXAMPLEUUID",
  "workspace": "cosmon",
  "local_number": 5,
  "nickname": "a06m343",
  "visibility": "public",
  "status": "PRODUCTION",
  "domain_scheme": "lattice@1.0",
  "pack_schema": "lattice.cosmon_dwf@1.0",
  "schema_fingerprint": "sha256:4a8c...",
  "compatibility_fingerprint": "sha256:9f31...",
  "domain_metadata": {
    "geometry": {"dims": [32, 32, 32, 64], "boundary_conditions": "periodic_spatial_antiperiodic_temporal"},
    "gauge": {"group": "SU(3)", "action": "tree_level_symanzik", "beta": 4.238},
    "fermions": {
      "formulation": "mobius_dwf_eofa",
      "flavors": "2+1+1",
      "params": {"b": 1.2, "Ls": 4, "ml": 0.007, "ms": 0.0305, "mc": 0.3599}
    },
    "sampling": {
      "thermalized": 200,
      "canonical_step": 4,
      "canonical_samples": [0, 4, 8]
    }
  },
  "locations": {
    "perlmutter:cfs": {
      "site": "perlmutter",
      "tier": "cfs",
      "root_uri": "file:///global/cfs/cdirs/m2986/cosmon/mdwf/ENSEMBLES/b4.238/...",
      "present_samples": [0, 4, 8],
      "rng_samples": [0, 4, 8],
      "last_scanned_at": "2026-12-07T20:00:00Z"
    },
    "perlmutter:hpss": {
      "site": "perlmutter",
      "tier": "hpss",
      "root_uri": "hpss:///nersc/projects/cosmon/mdwf/ENSEMBLES/a06m343_...",
      "present_samples": [0, 4, 8],
      "last_verified_at": "2026-12-07T21:00:00Z"
    }
  }
}
```

* **Canonical `locations` vs. Ephemeral `run_dir`:** `locations` tracks shared collaboration storage tiers (CFS, HPSS tape, Globus `gc_arxiv`, Hub `.h5` cache). Ephemeral per-user scratch paths (`$PSCRATCH`) belong strictly on `Operation.execution.run_dir`.

### 2.2 `Artifact` (Inline Scalar Summaries vs. Lakehouse `.h5` Manifests)

To avoid database document-size cliffs (such as MongoDB's 16 MB BSON limit) while keeping fast catalog queries, an `Artifact` stores lightweight per-sample scalars inline and references bulk numerical arrays in open files:

```json
{
  "id": "art_01JEXAMPLE",
  "dataset_id": "ens_01JEXAMPLEUUID",
  "workspace": "cosmon",
  "artifact_type": "meson2pt",
  "variant": {
    "label": "stout8_ml0.0045_ms0.0305",
    "params": {"stout_steps": 8, "ml_val": 0.0045, "ms_val": 0.0305, "quarks": ["l", "s"]}
  },
  "schema_ref": "lattice.correlator_2pt@1.0",
  "producer_build_id": "bld_01JWITGPU",
  "covered_samples": [200, 204, 208],
  "inline_scalars": null,
  "storage_replicas": [
    {
      "location_key": "perlmutter:cfs",
      "storage_format": "hdf5_lakehouse_v1",
      "uri": "file:///global/cfs/cdirs/m2986/cosmon/mdwf/DATA/a06m343_meson2pt.h5",
      "dataset_path": "/stout8_ml0.0045_ms0.0305",
      "sha256": "e3b0c442...",
      "size_bytes": 48234496
    },
    {
      "location_key": "lbl:cache",
      "storage_format": "hdf5_lakehouse_v1",
      "uri": "file:///var/lib/lakehouse/cache/cosmon/a06m343_meson2pt.h5",
      "dataset_path": "/stout8_ml0.0045_ms0.0305",
      "sha256": "e3b0c442...",
      "size_bytes": 48234496
    }
  ]
}
```

### 2.3 Self-Describing HDF5 Lakehouse Header Convention

Every `.h5` file managed by the platform embeds root/group attributes so the file remains 100% interpretable standalone (even without a live database server):

* `lakehouse_format_version`: `"1.0"`
* `workspace`: `"cosmon"`
* `dataset_id` & `dataset_nickname`: `"ens_01J..."`, `"a06m343"`
* `domain_scheme` & `pack_schema`: `"lattice@1.0"`, `"lattice.cosmon_dwf@1.0"`
* `compatibility_fingerprint`: `"sha256:9f31..."`
* `domain_metadata_json`: UTF-8 JSON snapshot of the parent Dataset's `domain_metadata`
* `sample_keys`: 1D integer dataset listing exact configuration/sample indices aligned along axis 0 of the stored tensor arrays.

### 2.4 `Build` & `ExecutableSpec`

Separates compiled code and containerized runtimes from physics Datasets:

```json
{
  "id": "bld_01JGRIDGPU",
  "workspace": "cosmon",
  "site": "perlmutter",
  "code_family": "Grid_HMC_Nf2p1p1",
  "source_revision": {"repo": "https://github.com/paboyle/Grid", "git_commit": "a1b2c3d"},
  "target_arch": "gpu_sm80",
  "compiled_domain_params": {"Ls": 4, "beta_line": "b4238"},
  "build_fingerprint": "sha256:77c2...",
  "compatible_dataset_fingerprints": ["sha256:9f31..."],
  "executable": {
    "kind": "binary",
    "path": "/global/cfs/cdirs/m2986/cosmon/mdwf/software/install_gpu/grid_b4238/bin/Nf2p1p1_b4238",
    "env_script": "/global/cfs/cdirs/m2986/cosmon/mdwf/software/scripts/env_gpu.sh"
  }
}
```

`executable.kind` may be `"binary"` (POSIX path), `"container"` (`engine`: `"podman-hpc" | "shifter" | "apptainer"`, `image`, `digest`, `entrypoint`), or `"module"` (environment modules + command).

### 2.5 `SpoolEvent` (Lock-Free Compute-Node Update File)

Written atomically as `<dataset_dir>/.mdwf_spool/<utc_iso>_<scheduler_job_id>_<seq>.json`:

```json
{
  "event_id": "evt_01J...",
  "occurred_at": "2026-12-07T21:15:03Z",
  "workspace": "cosmon",
  "dataset_id": "ens_01JEXAMPLEUUID",
  "operation_id": "op_01J...",
  "scheduler_job_id": "34819204",
  "site": "perlmutter",
  "operation_type": "HMC_continue",
  "status": "COMPLETED",
  "exit_code": 0,
  "runtime_seconds": 21430,
  "execution": {"run_dir": "/pscratch/sd/u/user/...", "sample_start": 400, "sample_end": 420}
}
```

---

## 3. Compatibility Fingerprinting Rules

1. **Canonical Serialization:** Fingerprints are computed as `sha256:` over RFC 8785 / canonical sorted-key UTF-8 JSON with normalized numeric types (floats rounded/formatted to pack-declared significant precision so `0.03050` and `0.0305` hash identically).
2. **Domain-Scoped Predicates:** Layer 0 treats fingerprints as opaque strings; the active Layer 1 Domain Scheme defines which fields enter `compatibility_fingerprint` and evaluates compatibility between a `Build` and a `Dataset` (for example, verifying compiled fifth-dimension `Ls` in Grid HMC while emitting an overridable warning when testing experimental custom containers).
