"""PostgreSQL + JSONB Lakehouse backend implementing DatabaseBackend."""

from __future__ import annotations

import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Tuple

from ..exceptions import (
    DatabaseConnectionError,
    EnsembleNotFoundError,
    ValidationError,
)
from ..migrate.transform import (
    DEFAULT_SITE,
    DEFAULT_WORKSPACE,
    DOMAIN_SCHEME_LATTICE,
    PACK_SCHEMA_COSMON_DWF,
    compute_compatibility_fingerprint,
    lakehouse_row_to_v1_ensemble,
    make_artifact_id,
    make_dataset_id,
    v1_physics_to_domain_metadata,
)
from ..schemas.validators import EnsembleCreate, PhysicsParams
from .base import DatabaseBackend

SCHEMA_SQL_PATH = Path(__file__).resolve().parent / "sql" / "lakehouse_schema.sql"


def _import_psycopg():
    try:
        import psycopg
        from psycopg.rows import dict_row
        from psycopg.types.json import Jsonb
    except ImportError as exc:
        raise DatabaseConnectionError(
            "PostgreSQL backend requires psycopg v3. Install with: pip install -e '.[postgres]' "
            "or uv sync --extra postgres"
        ) from exc
    return psycopg, dict_row, Jsonb


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


def _apply_dotted_json_update(target: dict[str, Any], key: str, value: Any) -> None:
    """Apply a dotted key like 'timing.end_time' inside a nested JSON dict."""
    parts = key.split(".")
    cur = target
    for part in parts[:-1]:
        nxt = cur.get(part)
        if not isinstance(nxt, dict):
            nxt = {}
            cur[part] = nxt
        cur = nxt
    cur[parts[-1]] = value


class PostgresBackend(DatabaseBackend):
    """Concrete PostgreSQL + JSONB adapter over the Layer 0/1/2 Lakehouse schema."""

    def __init__(
        self,
        connection_string: str,
        *,
        validate_connection: bool = True,
        ensure_indexes: bool = True,
        workspace: str = DEFAULT_WORKSPACE,
        site: str = DEFAULT_SITE,
    ):
        super().__init__(connection_string)
        self.workspace = workspace
        self.site = site
        psycopg, dict_row, Jsonb = _import_psycopg()
        self._psycopg = psycopg
        self._dict_row = dict_row
        self._Jsonb = Jsonb

        try:
            self.conn = psycopg.connect(connection_string, row_factory=dict_row)
            self.conn.autocommit = True
        except Exception as exc:
            raise DatabaseConnectionError(f"Failed to connect to PostgreSQL: {exc}") from exc

        if validate_connection:
            self.validate_connection()
        if ensure_indexes:
            self.ensure_indexes()

    def close(self) -> None:
        if getattr(self, "conn", None) is not None and not self.conn.closed:
            self.conn.close()

    def validate_connection(self) -> None:
        try:
            with self.conn.cursor() as cur:
                cur.execute("SELECT 1")
                cur.fetchone()
        except Exception as exc:
            raise DatabaseConnectionError(f"PostgreSQL connection validation failed: {exc}") from exc

    def ensure_indexes(self) -> None:
        sql_text = SCHEMA_SQL_PATH.read_text(encoding="utf-8")
        with self.conn.cursor() as cur:
            cur.execute(sql_text)

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------
    def _dataset_id_for_local(self, ensemble_id: int) -> Optional[str]:
        with self.conn.cursor() as cur:
            cur.execute("SELECT id FROM datasets WHERE local_number = %s", (int(ensemble_id),))
            row = cur.fetchone()
            return row["id"] if row else None

    def _hydrate_ensemble(self, ds_row: dict[str, Any]) -> dict[str, Any]:
        ds_id = ds_row["id"]
        with self.conn.cursor() as cur:
            cur.execute(
                "SELECT * FROM dataset_locations WHERE dataset_id = %s ORDER BY location_key",
                (ds_id,),
            )
            locs = list(cur.fetchall())
            cur.execute(
                "SELECT * FROM archives WHERE dataset_id = %s ORDER BY recorded_at NULLS LAST, unit_id",
                (ds_id,),
            )
            archives = list(cur.fetchall())
        return lakehouse_row_to_v1_ensemble(ds_row, locations=locs, archives=archives)

    def _sync_identity_sequences(self, cur) -> None:
        cur.execute(
            "SELECT setval(pg_get_serial_sequence('datasets', 'local_number'), "
            "COALESCE((SELECT MAX(local_number) FROM datasets), 1), "
            "(SELECT COUNT(*) > 0 FROM datasets))"
        )
        cur.execute(
            "SELECT setval(pg_get_serial_sequence('operations', 'operation_id'), "
            "COALESCE((SELECT MAX(operation_id) FROM operations), 1), "
            "(SELECT COUNT(*) > 0 FROM operations))"
        )

    # ------------------------------------------------------------------
    # Ensemble operations (DatabaseBackend interface)
    # ------------------------------------------------------------------
    def add_ensemble(self, directory: str, physics: Dict, **kwargs) -> int:
        resolved_dir = str(Path(directory).expanduser().resolve())
        validated = EnsembleCreate(
            directory=resolved_dir,
            physics=PhysicsParams(**physics),
            **kwargs,
        )

        domain_metadata = v1_physics_to_domain_metadata(validated.physics.model_dump(), {})
        fingerprint = compute_compatibility_fingerprint(domain_metadata)
        extra_metadata = {
            "description": validated.description,
            "hmc_paths": {},
            "grid_build": {},
            "default_params": {},
            "tags": [],
            "notes": None,
            "is_site_software": validated.nickname == "software",
        }

        temp_id = f"ens_{uuid.uuid4().hex[:20]}"
        try:
            with self.conn.transaction():
                with self.conn.cursor() as cur:
                    cur.execute(
                        """
                        INSERT INTO datasets (
                            id, workspace, nickname, primary_directory, visibility, status,
                            domain_scheme, pack_schema, compatibility_fingerprint,
                            domain_metadata, extra_metadata, created_at
                        )
                        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                        RETURNING id, local_number
                        """,
                        (
                            temp_id,
                            self.workspace,
                            validated.nickname,
                            resolved_dir,
                            "workspace",
                            validated.status,
                            DOMAIN_SCHEME_LATTICE,
                            PACK_SCHEMA_COSMON_DWF,
                            fingerprint,
                            self._Jsonb(domain_metadata),
                            self._Jsonb(extra_metadata),
                            _utc_now(),
                        ),
                    )
                    row = cur.fetchone()
                    local_number = int(row["local_number"])
                    canonical_id = make_dataset_id(self.workspace, local_number)
                    cur.execute(
                        "UPDATE datasets SET id = %s WHERE local_number = %s",
                        (canonical_id, local_number),
                    )
                    cur.execute(
                        """
                        INSERT INTO dataset_locations (
                            dataset_id, location_key, site, tier, root_uri, present_samples, rng_samples
                        )
                        VALUES (%s, %s, %s, %s, %s, %s, %s)
                        ON CONFLICT (dataset_id, location_key) DO UPDATE SET root_uri = EXCLUDED.root_uri
                        """,
                        (
                            canonical_id,
                            f"{self.site}:cfs",
                            self.site,
                            "cfs",
                            f"file://{resolved_dir}",
                            self._Jsonb([]),
                            self._Jsonb([]),
                        ),
                    )
        except Exception as exc:
            err_text = str(exc)
            if "unique" in err_text.lower() or "duplicate" in err_text.lower():
                raise ValidationError(f"Ensemble already exists: {err_text}") from exc
            raise

        return local_number

    def get_ensemble(self, ensemble_id: int) -> Optional[Dict]:
        with self.conn.cursor() as cur:
            cur.execute("SELECT * FROM datasets WHERE local_number = %s", (int(ensemble_id),))
            row = cur.fetchone()
        if not row:
            return None
        return self._hydrate_ensemble(row)

    def resolve_ensemble_identifier(self, identifier) -> Tuple[int, Dict]:
        try:
            ens_id = int(identifier)
            doc = self.get_ensemble(ens_id)
            if doc:
                return ens_id, doc
        except (TypeError, ValueError):
            pass

        if isinstance(identifier, str):
            abs_path = str(Path(identifier).expanduser().resolve())
            with self.conn.cursor() as cur:
                cur.execute("SELECT * FROM datasets WHERE primary_directory = %s", (abs_path,))
                row = cur.fetchone()
                if not row:
                    cur.execute("SELECT * FROM datasets WHERE nickname = %s", (identifier,))
                    row = cur.fetchone()
            if row:
                doc = self._hydrate_ensemble(row)
                return int(row["local_number"]), doc

        raise EnsembleNotFoundError(identifier)

    def update_ensemble(self, ensemble_id: int, **updates) -> bool:
        with self.conn.cursor() as cur:
            cur.execute("SELECT * FROM datasets WHERE local_number = %s", (int(ensemble_id),))
            row = cur.fetchone()
        if not row:
            return False

        ds_id = row["id"]
        domain_meta = dict(row.get("domain_metadata") or {})
        extra_meta = dict(row.get("extra_metadata") or {})
        status = row["status"]
        nickname = row["nickname"]
        primary_directory = row["primary_directory"]
        fingerprint = row["compatibility_fingerprint"]

        recompute_fp = False
        archives_update = None

        for key, value in updates.items():
            if key == "status":
                status = value
            elif key == "nickname":
                nickname = value
            elif key == "directory":
                primary_directory = str(Path(value).expanduser().resolve())
            elif key == "physics":
                cur_phys, cur_cfgs = self._extract_phys_cfgs(domain_meta)
                domain_meta = v1_physics_to_domain_metadata(value, cur_cfgs)
                recompute_fp = True
            elif key == "configurations":
                cur_phys, _ = self._extract_phys_cfgs(domain_meta)
                domain_meta = v1_physics_to_domain_metadata(cur_phys, value)
            elif key == "archives":
                archives_update = list(value or [])
            else:
                extra_meta[key] = value

        if recompute_fp:
            fingerprint = compute_compatibility_fingerprint(domain_meta)

        with self.conn.transaction():
            with self.conn.cursor() as cur:
                cur.execute(
                    """
                    UPDATE datasets
                    SET status = %s,
                        nickname = %s,
                        primary_directory = %s,
                        compatibility_fingerprint = %s,
                        domain_metadata = %s,
                        extra_metadata = %s
                    WHERE id = %s
                    """,
                    (
                        status,
                        nickname,
                        primary_directory,
                        fingerprint,
                        self._Jsonb(domain_meta),
                        self._Jsonb(extra_meta),
                        ds_id,
                    ),
                )
                if primary_directory:
                    cfg_list = (updates.get("configurations") or {}).get("config_list")
                    if cfg_list is not None:
                        cur.execute(
                            """
                            INSERT INTO dataset_locations (
                                dataset_id, location_key, site, tier, root_uri, present_samples, last_scanned_at
                            )
                            VALUES (%s, %s, %s, 'cfs', %s, %s, %s)
                            ON CONFLICT (dataset_id, location_key) DO UPDATE
                            SET root_uri = EXCLUDED.root_uri,
                                present_samples = EXCLUDED.present_samples,
                                last_scanned_at = EXCLUDED.last_scanned_at
                            """,
                            (
                                ds_id,
                                f"{self.site}:cfs",
                                self.site,
                                f"file://{primary_directory}",
                                self._Jsonb(list(cfg_list)),
                                _utc_now(),
                            ),
                        )
                if archives_update is not None:
                    cur.execute("DELETE FROM archives WHERE dataset_id = %s", (ds_id,))
                    for rec in archives_update:
                        self._upsert_archive_row(cur, ds_id, rec)
        return True

    @staticmethod
    def _extract_phys_cfgs(domain_meta: dict[str, Any]) -> tuple[dict[str, Any], dict[str, Any]]:
        from ..migrate.transform import domain_metadata_to_v1_physics_and_configs

        return domain_metadata_to_v1_physics_and_configs(domain_meta)

    def _upsert_archive_row(self, cur, dataset_id: str, rec: dict[str, Any]) -> None:
        cur.execute(
            """
            INSERT INTO archives (
                dataset_id, unit_id, artifact_name, plan_id, strategy, stream, mode,
                artifact_size_bytes, artifact_sha256, hpss_path,
                config_start, config_end, file_count, files, status, recorded_at
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (dataset_id, unit_id, artifact_name) DO UPDATE SET
                plan_id = EXCLUDED.plan_id,
                strategy = EXCLUDED.strategy,
                stream = EXCLUDED.stream,
                mode = EXCLUDED.mode,
                artifact_size_bytes = EXCLUDED.artifact_size_bytes,
                artifact_sha256 = EXCLUDED.artifact_sha256,
                hpss_path = EXCLUDED.hpss_path,
                config_start = EXCLUDED.config_start,
                config_end = EXCLUDED.config_end,
                file_count = EXCLUDED.file_count,
                files = EXCLUDED.files,
                status = EXCLUDED.status,
                recorded_at = EXCLUDED.recorded_at
            """,
            (
                dataset_id,
                rec["unit_id"],
                rec.get("artifact_name") or rec["unit_id"],
                rec.get("plan_id"),
                rec.get("strategy"),
                rec.get("stream"),
                rec.get("mode"),
                rec.get("artifact_size_bytes"),
                rec.get("artifact_sha256"),
                rec.get("hpss_path"),
                rec.get("config_start"),
                rec.get("config_end"),
                rec.get("file_count"),
                self._Jsonb(list(rec.get("files") or [])),
                rec.get("status", "verified"),
                rec.get("recorded_at") or _utc_now(),
            ),
        )

    def list_ensembles(self, detailed: bool = False) -> List[Dict]:
        with self.conn.cursor() as cur:
            cur.execute("SELECT * FROM datasets ORDER BY local_number ASC")
            rows = list(cur.fetchall())

        results: list[dict[str, Any]] = []
        for row in rows:
            hydrated = self._hydrate_ensemble(row)
            entry = {
                "ensemble_id": hydrated["ensemble_id"],
                "directory": hydrated["directory"],
                "status": hydrated["status"],
                "description": hydrated["description"],
                "nickname": hydrated["nickname"],
            }
            if detailed:
                entry["physics"] = hydrated["physics"]
                entry["configurations"] = hydrated["configurations"]
                entry["hmc_paths"] = hydrated["hmc_paths"]
                entry["grid_build"] = hydrated["grid_build"]
                entry["tags"] = hydrated["tags"]
                entry["default_params"] = hydrated["default_params"]
                entry["archives"] = hydrated["archives"]
            results.append(entry)
        return results

    def delete_ensemble(self, ensemble_id: int) -> bool:
        with self.conn.cursor() as cur:
            cur.execute("DELETE FROM datasets WHERE local_number = %s", (int(ensemble_id),))
            return cur.rowcount > 0

    # ------------------------------------------------------------------
    # Ensemble defaults
    # ------------------------------------------------------------------
    def get_legacy_default_params(self, ensemble_id: int, command: str, variant: str) -> Dict[str, str]:
        ens = self.get_ensemble(ensemble_id)
        if not ens:
            raise EnsembleNotFoundError(ensemble_id)
        defaults = ens.get("default_params", {}).get(command, {}).get(variant, {})
        return {
            "input_params": defaults.get("input_params", ""),
            "job_params": defaults.get("job_params", ""),
        }

    def get_ensemble_defaults(self, ensemble_id: int, command: str, variant: str) -> Dict[str, Dict[str, str]]:
        ds_id = self._dataset_id_for_local(ensemble_id)
        if not ds_id:
            return {"input_params": {}, "job_params": {}}
        with self.conn.cursor() as cur:
            cur.execute(
                """
                SELECT input_params, job_params FROM ensemble_defaults
                WHERE dataset_id = %s AND command = %s AND variant = %s
                """,
                (ds_id, command, variant),
            )
            row = cur.fetchone()
        if not row:
            return {"input_params": {}, "job_params": {}}
        return {
            "input_params": dict(row.get("input_params") or {}),
            "job_params": dict(row.get("job_params") or {}),
        }

    def set_ensemble_defaults(
        self,
        ensemble_id: int,
        command: str,
        variant: str,
        input_params: Dict[str, str],
        job_params: Dict[str, str],
    ) -> bool:
        ds_id = self._dataset_id_for_local(ensemble_id)
        if not ds_id:
            raise EnsembleNotFoundError(ensemble_id)
        with self.conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO ensemble_defaults (dataset_id, command, variant, input_params, job_params, updated_at)
                VALUES (%s, %s, %s, %s, %s, %s)
                ON CONFLICT (dataset_id, command, variant) DO UPDATE SET
                    input_params = EXCLUDED.input_params,
                    job_params = EXCLUDED.job_params,
                    updated_at = EXCLUDED.updated_at
                """,
                (ds_id, command, variant, self._Jsonb(input_params), self._Jsonb(job_params), _utc_now()),
            )
            return True

    def delete_ensemble_defaults(self, ensemble_id: int, command: str, variant: str) -> bool:
        ds_id = self._dataset_id_for_local(ensemble_id)
        if not ds_id:
            return False
        with self.conn.cursor() as cur:
            cur.execute(
                "DELETE FROM ensemble_defaults WHERE dataset_id = %s AND command = %s AND variant = %s",
                (ds_id, command, variant),
            )
            return cur.rowcount > 0

    def list_ensemble_defaults(self, ensemble_id: int, command: Optional[str] = None) -> List[Dict]:
        ds_id = self._dataset_id_for_local(ensemble_id)
        if not ds_id:
            return []
        with self.conn.cursor() as cur:
            if command:
                cur.execute(
                    """
                    SELECT command, variant, input_params, job_params, updated_at
                    FROM ensemble_defaults
                    WHERE dataset_id = %s AND command = %s
                    ORDER BY command, variant
                    """,
                    (ds_id, command),
                )
            else:
                cur.execute(
                    """
                    SELECT command, variant, input_params, job_params, updated_at
                    FROM ensemble_defaults
                    WHERE dataset_id = %s
                    ORDER BY command, variant
                    """,
                    (ds_id,),
                )
            return [dict(r) for r in cur.fetchall()]

    # ------------------------------------------------------------------
    # Operation tracking
    # ------------------------------------------------------------------
    def add_operation(
        self,
        ensemble_id: int,
        operation_type: str,
        status: str,
        user: str,
        **params,
    ) -> int:
        ens = self.get_ensemble(ensemble_id)
        if not ens:
            raise EnsembleNotFoundError(ensemble_id)

        ds_id = ens["dataset_id"]
        now_iso = _utc_now().isoformat().replace("+00:00", "Z")
        slurm_job_id = params.pop("slurm_job_id", None)
        timing = {
            "creation_time": now_iso,
            "start_time": None,
            "update_time": now_iso,
            "end_time": None,
            "runtime_seconds": None,
        }
        slurm = {
            "job_id": slurm_job_id,
            "user": user,
            "host": params.pop("host", None),
            "batch_script": params.pop("batch_script", None),
            "output_log": params.pop("output_log", None),
            "error_log": params.pop("error_log", None),
            "exit_code": params.pop("exit_code", None),
            "slurm_status": params.pop("slurm_status", None),
        }
        execution = {
            "run_dir": params.pop("run_dir", None),
            "config_start": params.pop("config_start", None),
            "config_end": params.pop("config_end", None),
            "config_increment": params.pop("config_increment", None),
        }
        chain = {
            "parent_operation_id": params.pop("parent_operation_id", None),
            "attempt_number": params.pop("attempt_number", 1),
            "is_chain_member": params.pop("is_chain_member", False),
        }

        with self.conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO operations (
                    dataset_id, local_number, ensemble_directory, operation_type,
                    status, slurm_job_id, timing, slurm, execution, chain, params
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                RETURNING operation_id
                """,
                (
                    ds_id,
                    int(ensemble_id),
                    ens["directory"],
                    operation_type,
                    status,
                    slurm_job_id,
                    self._Jsonb(timing),
                    self._Jsonb(slurm),
                    self._Jsonb(execution),
                    self._Jsonb(chain),
                    self._Jsonb(params),
                ),
            )
            return int(cur.fetchone()["operation_id"])

    def _apply_operation_updates(self, row: dict[str, Any], status: str, updates: dict[str, Any]) -> bool:
        timing = dict(row.get("timing") or {})
        slurm = dict(row.get("slurm") or {})
        execution = dict(row.get("execution") or {})
        chain = dict(row.get("chain") or {})
        params = dict(row.get("params") or {})
        timing["update_time"] = _utc_now().isoformat().replace("+00:00", "Z")

        buckets = {
            "timing": timing,
            "slurm": slurm,
            "execution": execution,
            "chain": chain,
            "params": params,
        }
        for key, value in updates.items():
            val = value.isoformat() if isinstance(value, datetime) else value
            prefix, _, rest = key.partition(".")
            if rest and prefix in buckets:
                _apply_dotted_json_update(buckets[prefix], rest, val)
            else:
                params[key] = val

        with self.conn.cursor() as cur:
            cur.execute(
                """
                UPDATE operations
                SET status = %s, slurm_job_id = %s, timing = %s, slurm = %s,
                    execution = %s, chain = %s, params = %s
                WHERE operation_id = %s
                """,
                (
                    status,
                    slurm.get("job_id"),
                    self._Jsonb(timing),
                    self._Jsonb(slurm),
                    self._Jsonb(execution),
                    self._Jsonb(chain),
                    self._Jsonb(params),
                    row["operation_id"],
                ),
            )
            return cur.rowcount > 0

    def update_operation_by_id(self, operation_id: int, status: str, **updates) -> bool:
        with self.conn.cursor() as cur:
            cur.execute("SELECT * FROM operations WHERE operation_id = %s", (int(operation_id),))
            row = cur.fetchone()
        if not row:
            return False
        return self._apply_operation_updates(row, status, updates)

    def update_operation_by_slurm_id(
        self,
        slurm_job_id: str,
        status: str,
        ensemble_id: int,
        operation_type: str,
        **updates,
    ) -> bool:
        with self.conn.cursor() as cur:
            cur.execute(
                """
                SELECT * FROM operations
                WHERE slurm_job_id = %s AND local_number = %s AND operation_type = %s
                ORDER BY operation_id DESC LIMIT 1
                """,
                (str(slurm_job_id), int(ensemble_id), operation_type),
            )
            row = cur.fetchone()
        if not row:
            return False
        return self._apply_operation_updates(row, status, updates)

    def clear_ensemble_history(self, ensemble_id: int) -> int:
        with self.conn.cursor() as cur:
            cur.execute("DELETE FROM operations WHERE local_number = %s", (int(ensemble_id),))
            return cur.rowcount

    @staticmethod
    def _row_to_operation(row: dict[str, Any]) -> dict[str, Any]:
        return {
            "operation_id": int(row["operation_id"]),
            "ensemble_id": int(row["local_number"]),
            "ensemble_directory": row.get("ensemble_directory"),
            "operation_type": row["operation_type"],
            "status": row["status"],
            "timing": dict(row.get("timing") or {}),
            "slurm": dict(row.get("slurm") or {}),
            "execution": dict(row.get("execution") or {}),
            "chain": dict(row.get("chain") or {}),
            "params": dict(row.get("params") or {}),
        }

    def list_operations(self, ensemble_id: int) -> List[Dict]:
        with self.conn.cursor() as cur:
            cur.execute(
                "SELECT * FROM operations WHERE local_number = %s ORDER BY operation_id ASC",
                (int(ensemble_id),),
            )
            return [self._row_to_operation(r) for r in cur.fetchall()]

    def get_operation(self, ensemble_id: int, operation_id: int) -> Optional[Dict]:
        with self.conn.cursor() as cur:
            cur.execute(
                "SELECT * FROM operations WHERE local_number = %s AND operation_id = %s",
                (int(ensemble_id), int(operation_id)),
            )
            row = cur.fetchone()
        return self._row_to_operation(row) if row else None

    # ------------------------------------------------------------------
    # Measurements (backed by artifacts + artifact_samples)
    # ------------------------------------------------------------------
    def _refresh_artifact_header(self, cur, dataset_id: str, measurement_type: str) -> None:
        cur.execute(
            """
            SELECT sample_key FROM artifact_samples
            WHERE dataset_id = %s AND artifact_type = %s
            ORDER BY sample_key ASC
            """,
            (dataset_id, measurement_type),
        )
        covered = [int(r["sample_key"]) for r in cur.fetchall()]
        if not covered:
            cur.execute(
                "DELETE FROM artifacts WHERE dataset_id = %s AND artifact_type = %s",
                (dataset_id, measurement_type),
            )
            return

        cur.execute(
            """
            INSERT INTO artifacts (id, dataset_id, workspace, artifact_type, schema_ref, covered_samples, updated_at)
            VALUES (%s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (dataset_id, artifact_type) DO UPDATE SET
                covered_samples = EXCLUDED.covered_samples,
                updated_at = EXCLUDED.updated_at
            """,
            (
                make_artifact_id(dataset_id, measurement_type),
                dataset_id,
                self.workspace,
                measurement_type,
                f"lattice.{measurement_type}@1.0",
                self._Jsonb(covered),
                _utc_now(),
            ),
        )

    def add_measurement(
        self,
        ensemble_id: int,
        config_number: int,
        measurement_type: str,
        data: Dict,
        metadata: Optional[Dict] = None,
    ) -> str:
        return self.upsert_measurement(ensemble_id, config_number, measurement_type, data, metadata)

    def upsert_measurement(
        self,
        ensemble_id: int,
        config_number: int,
        measurement_type: str,
        data: Dict,
        metadata: Optional[Dict] = None,
    ) -> str:
        ds_id = self._dataset_id_for_local(ensemble_id)
        if not ds_id:
            raise EnsembleNotFoundError(ensemble_id)
        sample_id = f"smp_{uuid.uuid4().hex[:20]}"
        with self.conn.transaction():
            with self.conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO artifact_samples (
                        dataset_id, artifact_type, sample_key, sample_id, measured_at, data, metadata
                    )
                    VALUES (%s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (dataset_id, artifact_type, sample_key) DO UPDATE SET
                        measured_at = EXCLUDED.measured_at,
                        data = EXCLUDED.data,
                        metadata = EXCLUDED.metadata
                    RETURNING sample_id
                    """,
                    (
                        ds_id,
                        measurement_type,
                        int(config_number),
                        sample_id,
                        _utc_now(),
                        self._Jsonb(data),
                        self._Jsonb(metadata or {}),
                    ),
                )
                returned_id = str(cur.fetchone()["sample_id"])
                self._refresh_artifact_header(cur, ds_id, measurement_type)
        return returned_id

    def query_measurements(
        self,
        ensemble_id: int,
        measurement_type: str,
        config_start: Optional[int] = None,
        config_end: Optional[int] = None,
        config_numbers: Optional[Sequence[int]] = None,
    ) -> List[Dict]:
        ds_id = self._dataset_id_for_local(ensemble_id)
        if not ds_id:
            return []

        clauses = ["dataset_id = %s", "artifact_type = %s"]
        params: list[Any] = [ds_id, measurement_type]
        if config_numbers is not None:
            if not config_numbers:
                return []
            clauses.append("sample_key = ANY(%s)")
            params.append([int(c) for c in config_numbers])
        else:
            if config_start is not None:
                clauses.append("sample_key >= %s")
                params.append(int(config_start))
            if config_end is not None:
                clauses.append("sample_key <= %s")
                params.append(int(config_end))

        sql = (
            "SELECT sample_id, sample_key, measured_at, data, metadata "
            f"FROM artifact_samples WHERE {' AND '.join(clauses)} ORDER BY sample_key ASC"
        )
        with self.conn.cursor() as cur:
            cur.execute(sql, tuple(params))
            rows = cur.fetchall()

        return [
            {
                "_id": str(r["sample_id"]),
                "ensemble_id": int(ensemble_id),
                "config_number": int(r["sample_key"]),
                "measurement_type": measurement_type,
                "measurement_time": r["measured_at"],
                "data": dict(r.get("data") or {}),
                "metadata": dict(r.get("metadata") or {}),
            }
            for r in rows
        ]

    def get_measured_configs(self, ensemble_id: int, measurement_type: str) -> List[int]:
        ds_id = self._dataset_id_for_local(ensemble_id)
        if not ds_id:
            return []
        with self.conn.cursor() as cur:
            cur.execute(
                """
                SELECT sample_key FROM artifact_samples
                WHERE dataset_id = %s AND artifact_type = %s
                ORDER BY sample_key ASC
                """,
                (ds_id, measurement_type),
            )
            return [int(r["sample_key"]) for r in cur.fetchall()]

    def list_measurement_types(self, ensemble_id: int) -> List[str]:
        ds_id = self._dataset_id_for_local(ensemble_id)
        if not ds_id:
            return []
        with self.conn.cursor() as cur:
            cur.execute(
                """
                SELECT DISTINCT artifact_type FROM artifact_samples
                WHERE dataset_id = %s
                ORDER BY artifact_type ASC
                """,
                (ds_id,),
            )
            return [str(r["artifact_type"]) for r in cur.fetchall()]

    def delete_measurements(self, ensemble_id: int, measurement_type: str) -> int:
        ds_id = self._dataset_id_for_local(ensemble_id)
        if not ds_id:
            return 0
        with self.conn.transaction():
            with self.conn.cursor() as cur:
                cur.execute(
                    "DELETE FROM artifact_samples WHERE dataset_id = %s AND artifact_type = %s",
                    (ds_id, measurement_type),
                )
                deleted = cur.rowcount
                cur.execute(
                    "DELETE FROM artifacts WHERE dataset_id = %s AND artifact_type = %s",
                    (ds_id, measurement_type),
                )
        return deleted

    # ------------------------------------------------------------------
    # Transactional idempotent Lakehouse snapshot loader
    # ------------------------------------------------------------------
    def load_lakehouse_bundle(self, bundle: dict[str, list[dict[str, Any]]]) -> dict[str, int]:
        """Idempotently load a transformed Lakehouse bundle inside a single transaction."""
        self.ensure_indexes()
        counts: dict[str, int] = {}

        with self.conn.transaction():
            with self.conn.cursor() as cur:
                for ds in bundle.get("datasets") or []:
                    cur.execute(
                        """
                        INSERT INTO datasets (
                            id, workspace, local_number, nickname, primary_directory,
                            visibility, status, domain_scheme, pack_schema,
                            compatibility_fingerprint, domain_metadata, extra_metadata, created_at
                        )
                        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                        ON CONFLICT (id) DO UPDATE SET
                            nickname = EXCLUDED.nickname,
                            primary_directory = EXCLUDED.primary_directory,
                            status = EXCLUDED.status,
                            compatibility_fingerprint = EXCLUDED.compatibility_fingerprint,
                            domain_metadata = EXCLUDED.domain_metadata,
                            extra_metadata = EXCLUDED.extra_metadata
                        """,
                        (
                            ds["id"],
                            ds["workspace"],
                            ds["local_number"],
                            ds.get("nickname"),
                            ds.get("primary_directory"),
                            ds["visibility"],
                            ds["status"],
                            ds["domain_scheme"],
                            ds["pack_schema"],
                            ds["compatibility_fingerprint"],
                            self._Jsonb(ds["domain_metadata"]),
                            self._Jsonb(ds["extra_metadata"]),
                            ds.get("created_at") or _utc_now(),
                        ),
                    )
                counts["datasets"] = len(bundle.get("datasets") or [])

                for loc in bundle.get("dataset_locations") or []:
                    cur.execute(
                        """
                        INSERT INTO dataset_locations (
                            dataset_id, location_key, site, tier, root_uri,
                            present_samples, rng_samples, last_scanned_at, metadata
                        )
                        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                        ON CONFLICT (dataset_id, location_key) DO UPDATE SET
                            root_uri = EXCLUDED.root_uri,
                            present_samples = EXCLUDED.present_samples,
                            rng_samples = EXCLUDED.rng_samples,
                            last_scanned_at = EXCLUDED.last_scanned_at,
                            metadata = EXCLUDED.metadata
                        """,
                        (
                            loc["dataset_id"],
                            loc["location_key"],
                            loc["site"],
                            loc["tier"],
                            loc["root_uri"],
                            self._Jsonb(loc.get("present_samples") or []),
                            self._Jsonb(loc.get("rng_samples") or []),
                            loc.get("last_scanned_at"),
                            self._Jsonb(loc.get("metadata") or {}),
                        ),
                    )
                counts["dataset_locations"] = len(bundle.get("dataset_locations") or [])

                for bld in bundle.get("builds") or []:
                    cur.execute(
                        """
                        INSERT INTO builds (
                            id, workspace, site, code_family, source_revision, target_arch,
                            compiled_domain_params, build_fingerprint,
                            compatible_dataset_fingerprints, executable, dataset_id
                        )
                        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                        ON CONFLICT (id) DO UPDATE SET
                            compiled_domain_params = EXCLUDED.compiled_domain_params,
                            build_fingerprint = EXCLUDED.build_fingerprint,
                            compatible_dataset_fingerprints = EXCLUDED.compatible_dataset_fingerprints,
                            executable = EXCLUDED.executable
                        """,
                        (
                            bld["id"],
                            bld["workspace"],
                            bld["site"],
                            bld["code_family"],
                            self._Jsonb(bld.get("source_revision") or {}),
                            bld.get("target_arch"),
                            self._Jsonb(bld.get("compiled_domain_params") or {}),
                            bld["build_fingerprint"],
                            self._Jsonb(bld.get("compatible_dataset_fingerprints") or []),
                            self._Jsonb(bld.get("executable") or {}),
                            bld.get("dataset_id"),
                        ),
                    )
                counts["builds"] = len(bundle.get("builds") or [])

                for rec in bundle.get("archives") or []:
                    self._upsert_archive_row(cur, rec["dataset_id"], rec)
                counts["archives"] = len(bundle.get("archives") or [])

                for row in bundle.get("ensemble_defaults") or []:
                    cur.execute(
                        """
                        INSERT INTO ensemble_defaults (
                            dataset_id, command, variant, input_params, job_params, updated_at
                        )
                        VALUES (%s, %s, %s, %s, %s, %s)
                        ON CONFLICT (dataset_id, command, variant) DO UPDATE SET
                            input_params = EXCLUDED.input_params,
                            job_params = EXCLUDED.job_params,
                            updated_at = EXCLUDED.updated_at
                        """,
                        (
                            row["dataset_id"],
                            row["command"],
                            row["variant"],
                            self._Jsonb(row.get("input_params") or {}),
                            self._Jsonb(row.get("job_params") or {}),
                            row.get("updated_at") or _utc_now(),
                        ),
                    )
                counts["ensemble_defaults"] = len(bundle.get("ensemble_defaults") or [])

                for op in bundle.get("operations") or []:
                    cur.execute(
                        """
                        INSERT INTO operations (
                            operation_id, dataset_id, local_number, ensemble_directory,
                            operation_type, status, slurm_job_id, timing, slurm,
                            execution, chain, params
                        )
                        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                        ON CONFLICT (operation_id) DO UPDATE SET
                            status = EXCLUDED.status,
                            slurm_job_id = EXCLUDED.slurm_job_id,
                            timing = EXCLUDED.timing,
                            slurm = EXCLUDED.slurm,
                            execution = EXCLUDED.execution,
                            chain = EXCLUDED.chain,
                            params = EXCLUDED.params
                        """,
                        (
                            op["operation_id"],
                            op["dataset_id"],
                            op["local_number"],
                            op.get("ensemble_directory"),
                            op["operation_type"],
                            op["status"],
                            op.get("slurm_job_id"),
                            self._Jsonb(op.get("timing") or {}),
                            self._Jsonb(op.get("slurm") or {}),
                            self._Jsonb(op.get("execution") or {}),
                            self._Jsonb(op.get("chain") or {}),
                            self._Jsonb(op.get("params") or {}),
                        ),
                    )
                counts["operations"] = len(bundle.get("operations") or [])

                for art in bundle.get("artifacts") or []:
                    cur.execute(
                        """
                        INSERT INTO artifacts (
                            id, dataset_id, workspace, artifact_type, variant,
                            schema_ref, producer_build_id, covered_samples,
                            inline_scalars, storage_replicas, updated_at
                        )
                        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                        ON CONFLICT (dataset_id, artifact_type) DO UPDATE SET
                            covered_samples = EXCLUDED.covered_samples,
                            storage_replicas = EXCLUDED.storage_replicas,
                            updated_at = EXCLUDED.updated_at
                        """,
                        (
                            art["id"],
                            art["dataset_id"],
                            art["workspace"],
                            art["artifact_type"],
                            self._Jsonb(art.get("variant") or {}),
                            art.get("schema_ref"),
                            art.get("producer_build_id"),
                            self._Jsonb(art.get("covered_samples") or []),
                            self._Jsonb(art["inline_scalars"]) if art.get("inline_scalars") is not None else None,
                            self._Jsonb(art.get("storage_replicas") or []),
                            _utc_now(),
                        ),
                    )
                counts["artifacts"] = len(bundle.get("artifacts") or [])

                for smp in bundle.get("artifact_samples") or []:
                    cur.execute(
                        """
                        INSERT INTO artifact_samples (
                            dataset_id, artifact_type, sample_key, sample_id,
                            measured_at, data, metadata
                        )
                        VALUES (%s, %s, %s, %s, %s, %s, %s)
                        ON CONFLICT (dataset_id, artifact_type, sample_key) DO UPDATE SET
                            measured_at = EXCLUDED.measured_at,
                            data = EXCLUDED.data,
                            metadata = EXCLUDED.metadata
                        """,
                        (
                            smp["dataset_id"],
                            smp["artifact_type"],
                            smp["sample_key"],
                            smp["sample_id"],
                            smp.get("measured_at") or _utc_now(),
                            self._Jsonb(smp.get("data") or {}),
                            self._Jsonb(smp.get("metadata") or {}),
                        ),
                    )
                counts["artifact_samples"] = len(bundle.get("artifact_samples") or [])

                self._sync_identity_sequences(cur)

        return counts
