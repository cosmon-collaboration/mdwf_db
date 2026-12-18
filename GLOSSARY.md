# Glossary

Canonical domain vocabulary for this repository. Definitions describe domain concepts independent of specific storage drivers or UI frameworks.

## Universal Lakehouse Core (Layer 0)

* **Lakehouse:** A sovereign deployment combining a transactional metadata catalog with open, direct-access bulk data files (such as HDF5, Parquet, or binary checkpoints) stored across one or more storage tiers.
* **Workspace:** An administrative and access-control namespace within a Lakehouse (for example, `cosmon`) isolating a research group's private and internal records from other groups and from public readers.
* **Visibility:** The read-access scope of a Dataset and its associated records: `private` (restricted editors/admins), `workspace` (all members of the owning Workspace), or `public` (anonymous read-only open science access, with cluster-internal paths and allocation codes redacted).
* **Remote:** A named HTTPS endpoint pointing to a Lakehouse Hub (configured similarly to a `git remote`), allowing clients and analysis scripts to query one or more federated Lakehouses.
* **Dataset:** A logical collection of related scientific samples generated or collected under a shared specification and governed by a Domain Scheme.
* **Sample Key:** The discrete index identifying an individual sample or snapshot within a Dataset (for example, an integer trajectory number, timestep, or experimental shot identifier).
* **Location:** A canonical, shared storage root registered for a Dataset, keyed by `<site>:<tier>` (such as `perlmutter:cfs`, `perlmutter:hpss`, `perlmutter:globus_gsharing`, or `lbl:cache`), tracking which samples and artifacts currently reside there.
* **Run Directory:** An ephemeral, per-operation working path (such as user-owned scratch storage on `$PSCRATCH`) used during job execution before outputs are staged into a canonical Location. A Run Directory is recorded on an Operation, never as a Dataset Location.
* **Artifact:** A logical measurement or derived dataset attached to a Dataset. Small scalar summaries may be stored inline in the catalog, whereas bulk numerical arrays reside in checksummed open files referenced via an **Artifact Manifest**.
* **Build:** A recorded software compilation or runtime environment tied to a compute site, capturing source revision, toolchain or container digest, and a deterministic build fingerprint.
* **Executable Spec:** A runtime launch descriptor referencing a native binary path, a container image (`podman-hpc`, `shifter`, `apptainer`) with digest and entrypoint, or a module environment.
* **Compatibility Fingerprint:** A deterministic cryptographic digest computed over canonicalized domain parameters (on a Dataset, Build, or Artifact) used to verify whether an executable or derived measurement is compatible with a target Dataset.
* **Operation:** A tracked lifecycle record for a computation, build, or data-management job, capturing timing, scheduler metadata, execution range, and completion status.
* **Spool Event:** A self-contained, immutable JSON status record written atomically as an individual file on a compute cluster when an Operation cannot reach the off-cluster Lakehouse Hub directly, queued for later idempotent replay.
* **Archive Record:** A verified ledger entry recording how a set of Dataset files or Artifacts was bundled, checksummed, and replicated to long-term tape (HPSS) or external sharing storage (Globus).

## Domain & Workflow Extensions (Layers 1 & 2)

* **Domain Scheme (Layer 1):** A parent domain specification that specializes Layer 0 concepts for a scientific discipline—defining structural invariants, terminology aliases, external community metadata mappings, and compatibility rules. `lattice` is the first Domain Scheme in this repository.
* **Workflow Pack (Layer 2):** A collaboration- or code-specific module inheriting from a Domain Scheme to declare concrete parameter schemas, file format descriptors, measurement scanners/parsers, and site/scheduler templates (for example, `lattice.cosmon_dwf`).

## Lattice Field Theory Domain (`lattice`, Layer 1)

* **Ensemble:** The `lattice` Domain Scheme alias for a **Dataset**—a Markov chain (or correlated set) of gauge field configurations generated with a fixed lattice geometry and bare gauge/fermion action.
* **Configuration (`cfg`):** The `lattice` Domain Scheme alias for a **Sample Key**—an individual saved gauge field snapshot along an HMC trajectory stream (together with any companion random-number-generator checkpoint).
* **Thermalization Threshold (`C_therm`):** The configuration index at and above which an Ensemble is treated as equilibrated for production measurement completeness and statistical analysis.
* **Valence / Smearing Variant:** Measurement parameters (such as partially quenched valence quark masses, quark-subset combinations, or gauge-link smearing step counts) that distinguish multiple measurement streams computed on the same underlying Ensemble configurations.

## Cross-Facility Orchestration & AI Operations *(designed, not yet implemented)*

* **Cross-Facility Orchestrator (CFO):** The open-source private collaboration layer combining site-local Drop-In Outposts, a portable Workbench, a backend-agnostic metadata catalog, and AI-accessible operational tooling to coordinate multi-facility workflows and publish curated datasets to the American Science Cloud (AmSC).
* **Drop-In Outpost:** A site-proximal adapter or lightweight service bridging one HPC facility's compute, storage, and telemetry boundary to a collaboration Workbench without exposing direct database credentials on compute nodes.
* **Workbench:** The collaboration-facing control plane (API and modular Web UI) that unifies site Outposts, job planning and approval, benchmark comparison, log diagnosis, and redacted dataset publication preview.
* **DOE IRI Facility API:** The Department of Energy Integrated Research Infrastructure standard HTTP interface for federated facility status, project allocations, job submission with idempotency keys, small-file staging, and asynchronous task tracking.
* **Site Profile:** A declarative configuration describing one computing facility's IRI endpoint, default compute resource, authentication token source, storage root prefixes, toolchain defaults, and supported capabilities.
* **Canonical Job Spec:** A scheduler-agnostic compute specification expressing executable, arguments, working directory, resources, dependencies, and spool location before site-specific translation to a facility API payload.
* **Storage Location:** A site- and tier-qualified logical address (`site_id`, `tier`, canonical URI, and relative root) decoupling Dataset identity from facility-specific filesystem mount prefixes.
* **Workbench Tab Plugin:** A registered modular UI view contributing domain- or workflow-specific screens into the generic Workbench shell without coupling the shell to one scientific discipline.
* **MCP Server:** A Model Context Protocol interface exposing read, dry-run planning, guarded submission, validation, log diagnosis, optimization, and publish-preview tools to AI agents.

