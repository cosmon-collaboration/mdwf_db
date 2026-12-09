# Off-Cluster HTTPS Hub and Lock-Free Compute-Node Spooling

Status: accepted

We run collaboration metadata behind an off-cluster HTTPS Hub (`Caddy` + `oauth2-proxy` + `FastAPI`) with the database isolated on a private network, reject local SQLite files on HPC parallel filesystems, and buffer unreachable compute-node operation updates as atomic, one-file-per-event JSON records under `<dataset_dir>/.mdwf_spool/`.

## Considered Options

- **Direct MongoDB connections from HPC compute nodes (present v1 behavior):** Rejected for the target design because compute jobs expose raw database credentials, drop completion updates (`|| true`) during network or firewall interruptions, and couple every client to a specific database driver and cluster network.
- **Local SQLite database on Lustre (`$PSCRATCH`) or Spectrum Scale (`/global/cfs`):** Rejected because parallel HPC filesystems exhibit locking stalls and corruption under POSIX `fcntl` byte-range locks when concurrent batch jobs write simultaneously.
- **Off-cluster HTTPS Hub + atomic `.mdwf_spool/*.json` queue (chosen):** Survives Perlmutter maintenance windows, isolates database credentials off the cluster, offloads TLS/OIDC auth to standard reverse proxies (`Caddy` + `oauth2-proxy`), and uses lock-free `write` + `rename` files that login-node CLI calls or `scrontab` jobs replay idempotently.

## Consequences

- CLI clients talk to one or more named `remotes` over HTTPS via `HttpApiBackend` implementing `StorageRepository`, enabling unauthenticated `public` catalog reads and token-scoped private writes.
- Spool events must be immutable, uniquely named (`<utc_iso>_<scheduler_job_id>_<seq>.json`), and idempotent on replay (see [format-spec.md](../format-spec.md)).
- During the Phase 3 cutover window, the Hub must expose a `/v1/operations/update` compatibility endpoint and spool translator so queued self-resubmitting HMC SLURM chains record completion without manual intervention.
