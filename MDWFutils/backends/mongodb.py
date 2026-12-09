"""MongoDB backend implementation."""

from __future__ import annotations

import time
from datetime import datetime
from typing import Dict, List, Optional, Sequence

from pymongo import ASCENDING, DESCENDING, MongoClient
from pymongo.errors import ConnectionFailure, DuplicateKeyError, PyMongoError

from ..exceptions import (
    DatabaseConnectionError,
    DatabaseError,
    EnsembleNotFoundError,
    ValidationError,
)
from ..schemas.validators import EnsembleCreate, PhysicsParams
from .base import DatabaseBackend


def retry_on_error(max_tries: int = 3, delay: float = 1.0):
    """Decorator for retrying transient MongoDB failures."""

    def decorator(func):
        def wrapper(*args, **kwargs):
            last_exc = None
            for attempt in range(max_tries):
                try:
                    return func(*args, **kwargs)
                except ConnectionFailure as exc:
                    last_exc = exc
                    if attempt == max_tries - 1:
                        raise DatabaseConnectionError(str(exc)) from exc
                    time.sleep(delay * (2**attempt))
                except PyMongoError as exc:
                    raise DatabaseError(str(exc)) from exc
            raise DatabaseConnectionError(str(last_exc)) from last_exc

        return wrapper

    return decorator


class MongoDBBackend(DatabaseBackend):
    """MongoDB-based implementation of the DatabaseBackend interface."""

    def __init__(
        self,
        connection_string: str,
        *,
        validate_connection: bool = True,
        ensure_indexes: bool = True,
    ):
        super().__init__(connection_string)
        self._closed = False
        self._indexes_ensured = False

        # Connect to MongoDB
        try:
            self.client = MongoClient(
                connection_string,
                maxPoolSize=50,
                serverSelectionTimeoutMS=5000,
                retryWrites=True,
            )
            if validate_connection:
                self.validate_connection()
        except ConnectionFailure as exc:
            raise DatabaseConnectionError(f"Cannot connect to MongoDB: {exc}") from exc

        self.db = self.client.get_database()

        self.ensembles = self.db.ensembles
        self.operations = self.db.operations
        self.measurements = self.db.measurements
        self.ensemble_defaults = self.db.ensemble_defaults
        if ensure_indexes:
            self.ensure_indexes()

    def close(self) -> None:
        """Close the underlying MongoClient once."""
        if self._closed:
            return
        self.client.close()
        self._closed = True

    def validate_connection(self) -> None:
        """Verify MongoDB connectivity."""
        self.client.server_info()

    def ensure_indexes(self) -> None:
        """Create required MongoDB indexes."""
        if self._indexes_ensured:
            return
        self._ensure_indexes()
        self._indexes_ensured = True

    def _ensure_indexes(self) -> None:
        """Create MongoDB indexes."""
        self.ensembles.create_index("directory", unique=True)
        self.ensembles.create_index("nickname", unique=True, sparse=True)
        self.ensembles.create_index("ensemble_id", unique=True)

        self.operations.create_index("ensemble_id")
        self.operations.create_index("operation_type")
        self.operations.create_index("status")
        self.operations.create_index("slurm.job_id", sparse=True)

        self.measurements.create_index(
            [
                ("ensemble_id", ASCENDING),
                ("config_number", ASCENDING),
                ("measurement_type", ASCENDING),
            ]
        )

        self.ensemble_defaults.create_index(
            [
                ("ensemble_id", ASCENDING),
                ("command", ASCENDING),
                ("variant", ASCENDING),
            ],
            unique=True,
        )

    # ------------------------------------------------------------------
    # Ensemble operations
    # ------------------------------------------------------------------
    @retry_on_error()
    def add_ensemble(self, directory: str, physics: Dict, **kwargs) -> int:
        self.ensure_indexes()
        from pathlib import Path
        resolved_dir = str(Path(directory).expanduser().resolve())

        validated = EnsembleCreate(
            directory=resolved_dir,
            physics=PhysicsParams(**physics),
            **kwargs,
        )

        pipeline = [
            {"$group": {"_id": None, "maxId": {"$max": "$ensemble_id"}}}
        ]
        result = list(self.ensembles.aggregate(pipeline))
        next_id = (result[0]["maxId"] + 1) if result else 1

        document = {
            "ensemble_id": next_id,
            "directory": validated.directory,
            "status": validated.status,
            "description": validated.description,
            "physics": validated.physics.model_dump(),
            "configurations": {},
            "hmc_paths": {},
            "grid_build": {},
            "default_params": {},
            "tags": [],
            "notes": None,
            "created_at": datetime.utcnow(),
        }
        if validated.nickname:
            document["nickname"] = validated.nickname

        try:
            self.ensembles.insert_one(document)
        except DuplicateKeyError as exc:
            err_msg = str(exc)
            if "directory" in err_msg:
                raise ValidationError(f"Ensemble directory already exists: {resolved_dir}") from exc
            if "nickname" in err_msg:
                raise ValidationError(f"Ensemble nickname already exists: {kwargs.get('nickname')}") from exc
            if "ensemble_id" in err_msg:
                raise ValidationError("Ensemble ID collision occurred. Database consistency issue.") from exc
            raise ValidationError(f"Ensemble already exists: {resolved_dir}") from exc

        return next_id

    @retry_on_error()
    def get_ensemble(self, ensemble_id: int) -> Optional[Dict]:
        doc = self.ensembles.find_one({"ensemble_id": ensemble_id})
        if not doc:
            return None
        doc.pop("_id", None)
        return doc

    def resolve_ensemble_identifier(self, identifier) -> tuple[int, Dict]:
        # Try integer ID
        try:
            ensemble_id = int(identifier)
            doc = self.get_ensemble(ensemble_id)
            if doc:
                return ensemble_id, doc
        except (TypeError, ValueError):
            pass

        if isinstance(identifier, str):
            from pathlib import Path

            abs_path = str(Path(identifier).expanduser().resolve())
            doc = self.ensembles.find_one({"directory": abs_path})
            if doc:
                doc.pop("_id", None)
                return doc["ensemble_id"], doc

            doc = self.ensembles.find_one({"nickname": identifier})
            if doc:
                doc.pop("_id", None)
                return doc["ensemble_id"], doc

        raise EnsembleNotFoundError(identifier)

    @retry_on_error()
    def update_ensemble(self, ensemble_id: int, **updates) -> bool:
        result = self.ensembles.update_one(
            {"ensemble_id": ensemble_id}, {"$set": updates}
        )
        return result.modified_count > 0

    @retry_on_error()
    def list_ensembles(self, detailed: bool = False) -> List[Dict]:
        projection = {"_id": 0}
        docs = []
        for doc in self.ensembles.find({}, projection).sort("ensemble_id", ASCENDING):
            entry = {
                "ensemble_id": doc.get("ensemble_id"),
                "directory": doc.get("directory"),
                "status": doc.get("status"),
                "description": doc.get("description"),
                "nickname": doc.get("nickname"),
            }
            if detailed:
                entry["physics"] = doc.get("physics", {})
                entry["configurations"] = doc.get("configurations", {})
                entry["hmc_paths"] = doc.get("hmc_paths", {})
                entry["grid_build"] = doc.get("grid_build", {})
                entry["tags"] = doc.get("tags", [])
                entry["default_params"] = doc.get("default_params", {})
                entry["archives"] = doc.get("archives", [])
            docs.append(entry)
        return docs

    @retry_on_error()
    def delete_ensemble(self, ensemble_id: int) -> bool:
        ens_result = self.ensembles.delete_one({"ensemble_id": ensemble_id})
        self.operations.delete_many({"ensemble_id": ensemble_id})
        self.measurements.delete_many({"ensemble_id": ensemble_id})
        return ens_result.deleted_count > 0

    # ------------------------------------------------------------------
    # Legacy default parameter operations (read-only compatibility)
    # ------------------------------------------------------------------
    @retry_on_error()
    def get_legacy_default_params(
        self,
        ensemble_id: int,
        command: str,
        variant: str,
    ) -> Dict[str, str]:
        """Fetch legacy nested default parameters stored in ensemble document."""
        ensemble = self.get_ensemble(ensemble_id)
        if not ensemble:
            raise EnsembleNotFoundError(ensemble_id)

        defaults = ensemble.get("default_params", {}).get(command, {}).get(variant, {})
        return {
            "input_params": defaults.get("input_params", ""),
            "job_params": defaults.get("job_params", ""),
        }

    # ------------------------------------------------------------------
    # Ensemble defaults (per-param, per-command storage)
    # ------------------------------------------------------------------
    @retry_on_error()
    def get_ensemble_defaults(
        self,
        ensemble_id: int,
        command: str,
        variant: str,
    ) -> Dict[str, Dict[str, str]]:
        """Fetch per-param defaults for a command/variant."""
        doc = self.ensemble_defaults.find_one(
            {"ensemble_id": ensemble_id, "command": command, "variant": variant}
        )
        if not doc:
            return {"input_params": {}, "job_params": {}}
        doc.pop("_id", None)
        return {
            "input_params": doc.get("input_params", {}),
            "job_params": doc.get("job_params", {}),
        }

    @retry_on_error()
    def set_ensemble_defaults(
        self,
        ensemble_id: int,
        command: str,
        variant: str,
        input_params: Dict[str, str],
        job_params: Dict[str, str],
    ) -> bool:
        """Upsert per-param defaults for a command/variant."""
        self.ensure_indexes()
        from datetime import datetime

        result = self.ensemble_defaults.replace_one(
            {"ensemble_id": ensemble_id, "command": command, "variant": variant},
            {
                "ensemble_id": ensemble_id,
                "command": command,
                "variant": variant,
                "input_params": input_params,
                "job_params": job_params,
                "updated_at": datetime.utcnow(),
            },
            upsert=True,
        )
        return result.upserted_id is not None or result.modified_count > 0

    @retry_on_error()
    def delete_ensemble_defaults(
        self,
        ensemble_id: int,
        command: str,
        variant: str,
    ) -> bool:
        """Remove defaults for a command/variant."""
        result = self.ensemble_defaults.delete_one(
            {"ensemble_id": ensemble_id, "command": command, "variant": variant}
        )
        return result.deleted_count > 0

    def list_ensemble_defaults(
        self,
        ensemble_id: int,
        command: Optional[str] = None,
    ) -> List[Dict]:
        """List all defaults for an ensemble, optionally filtered by command."""
        query: Dict = {"ensemble_id": ensemble_id}
        if command:
            query["command"] = command
        result = []
        for doc in self.ensemble_defaults.find(query).sort("command", ASCENDING):
            entry = {
                "command": doc.get("command"),
                "variant": doc.get("variant"),
                "input_params": doc.get("input_params", {}),
                "job_params": doc.get("job_params", {}),
                "updated_at": doc.get("updated_at"),
            }
            result.append(entry)
        return result

    # ------------------------------------------------------------------
    # Operation tracking
    # ------------------------------------------------------------------
    @retry_on_error()
    def add_operation(
        self,
        ensemble_id: int,
        operation_type: str,
        status: str,
        user: str,
        **params,
    ) -> int:
        doc = self.get_ensemble(ensemble_id)
        if not doc:
            raise EnsembleNotFoundError(ensemble_id)

        last = self.operations.find_one(sort=[("operation_id", DESCENDING)])
        next_id = (last["operation_id"] + 1) if last else 1

        operation_doc = {
            "operation_id": next_id,
            "ensemble_id": ensemble_id,
            "ensemble_directory": doc["directory"],
            "operation_type": operation_type,
            "status": status,
            "timing": {
                "creation_time": datetime.utcnow(),
                "start_time": None,
                "update_time": datetime.utcnow(),
                "end_time": None,
                "runtime_seconds": None,
            },
            "slurm": {
                "job_id": params.pop("slurm_job_id", None),
                "user": user,
                "host": params.pop("host", None),
                "batch_script": params.pop("batch_script", None),
                "output_log": params.pop("output_log", None),
                "error_log": params.pop("error_log", None),
                "exit_code": params.pop("exit_code", None),
                "slurm_status": params.pop("slurm_status", None),
            },
            "execution": {
                "run_dir": params.pop("run_dir", None),
                "config_start": params.pop("config_start", None),
                "config_end": params.pop("config_end", None),
                "config_increment": params.pop("config_increment", None),
            },
            "chain": {
                "parent_operation_id": params.pop("parent_operation_id", None),
                "attempt_number": params.pop("attempt_number", 1),
                "is_chain_member": params.pop("is_chain_member", False),
            },
            "params": params,
        }

        self.operations.insert_one(operation_doc)
        return next_id

    @retry_on_error()
    def update_operation_by_id(
        self,
        operation_id: int,
        status: str,
        **updates,
    ) -> bool:
        set_doc = {"status": status, "timing.update_time": datetime.utcnow()}
        for key, value in updates.items():
            set_doc[key] = value
        result = self.operations.update_one(
            {"operation_id": operation_id}, {"$set": set_doc}
        )
        return result.modified_count > 0

    @retry_on_error()
    def update_operation_by_slurm_id(
        self,
        slurm_job_id: str,
        status: str,
        ensemble_id: int,
        operation_type: str,
        **updates,
    ) -> bool:
        set_doc = {"status": status, "timing.update_time": datetime.utcnow()}
        for key, value in updates.items():
            set_doc[key] = value

        # Match by slurm_job_id, ensemble_id, and operation_type
        query = {
            "slurm.job_id": slurm_job_id,
            "ensemble_id": ensemble_id,
            "operation_type": operation_type,
        }

        result = self.operations.update_one(query, {"$set": set_doc})
        return result.modified_count > 0

    @retry_on_error()
    def clear_ensemble_history(self, ensemble_id: int) -> int:
        result = self.operations.delete_many({"ensemble_id": ensemble_id})
        return result.deleted_count

    @retry_on_error()
    def list_operations(self, ensemble_id: int) -> List[Dict]:
        projection = {"_id": 0}
        rows = []
        for doc in self.operations.find({"ensemble_id": ensemble_id}, projection).sort(
            "operation_id", ASCENDING
        ):
            rows.append(doc)
        return rows

    @retry_on_error()
    def get_operation(self, ensemble_id: int, operation_id: int) -> Optional[Dict]:
        """Get a single operation by ensemble_id and operation_id."""
        projection = {"_id": 0}
        doc = self.operations.find_one(
            {"ensemble_id": ensemble_id, "operation_id": operation_id}, projection
        )
        return doc

    # ------------------------------------------------------------------
    # Measurements
    # ------------------------------------------------------------------
    @retry_on_error()
    def add_measurement(
        self,
        ensemble_id: int,
        config_number: int,
        measurement_type: str,
        data: Dict,
        metadata: Optional[Dict] = None,
    ) -> str:
        document = {
            "ensemble_id": ensemble_id,
            "config_number": config_number,
            "measurement_type": measurement_type,
            "measurement_time": datetime.utcnow(),
            "data": data,
            "metadata": metadata or {},
        }
        result = self.measurements.insert_one(document)
        return str(result.inserted_id)

    @retry_on_error()
    def query_measurements(
        self,
        ensemble_id: int,
        measurement_type: str,
        config_start: Optional[int] = None,
        config_end: Optional[int] = None,
        config_numbers: Optional[Sequence[int]] = None,
    ) -> List[Dict]:
        query = {"ensemble_id": ensemble_id, "measurement_type": measurement_type}
        if config_numbers is not None:
            if not config_numbers:
                return []
            query["config_number"] = {"$in": list(config_numbers)}
        elif config_start is not None or config_end is not None:
            query["config_number"] = {}
            if config_start is not None:
                query["config_number"]["$gte"] = config_start
            if config_end is not None:
                query["config_number"]["$lte"] = config_end

        results = []
        for doc in self.measurements.find(query).sort("config_number", ASCENDING):
            doc["_id"] = str(doc["_id"])
            results.append(doc)
        return results

    @retry_on_error()
    def get_measured_configs(
        self,
        ensemble_id: int,
        measurement_type: str,
    ) -> List[int]:
        """Return config numbers that have measurements of given type.

        Uses distinct() for efficiency - returns only config numbers, not documents.
        """
        query = {"ensemble_id": ensemble_id, "measurement_type": measurement_type}
        configs = self.measurements.distinct("config_number", query)
        return sorted(configs)

    @retry_on_error()
    def list_measurement_types(self, ensemble_id: int) -> List[str]:
        """Return distinct measurement type strings stored for an ensemble."""
        return sorted(self.measurements.distinct("measurement_type", {"ensemble_id": ensemble_id}))

    @retry_on_error()
    def upsert_measurement(
        self,
        ensemble_id: int,
        config_number: int,
        measurement_type: str,
        data: Dict,
        metadata: Optional[Dict] = None,
    ) -> str:
        """Insert or replace a measurement document. Returns measurement ID."""
        filter_query = {
            "ensemble_id": ensemble_id,
            "config_number": config_number,
            "measurement_type": measurement_type,
        }
        document = {
            "ensemble_id": ensemble_id,
            "config_number": config_number,
            "measurement_type": measurement_type,
            "measurement_time": datetime.utcnow(),
            "data": data,
            "metadata": metadata or {},
        }
        result = self.measurements.replace_one(filter_query, document, upsert=True)
        if result.upserted_id:
            return str(result.upserted_id)
        # If it was an update, find the existing document to return its ID
        doc = self.measurements.find_one(filter_query)
        return str(doc["_id"])

    @retry_on_error()
    def delete_measurements(
        self,
        ensemble_id: int,
        measurement_type: str,
    ) -> int:
        """Delete all measurements of given type for an ensemble.

        Returns:
            Number of documents deleted
        """
        query = {
            "ensemble_id": ensemble_id,
            "measurement_type": measurement_type,
        }
        result = self.measurements.delete_many(query)
        return result.deleted_count

    # ------------------------------------------------------------------
    # Read-only snapshot export (for PostgreSQL migration)
    # ------------------------------------------------------------------
    @staticmethod
    def _json_safe(value):
        if isinstance(value, datetime):
            return value.isoformat() + ("Z" if value.tzinfo is None else "")
        if isinstance(value, dict):
            return {k: MongoDBBackend._json_safe(v) for k, v in value.items()}
        if isinstance(value, list):
            return [MongoDBBackend._json_safe(v) for v in value]
        if hasattr(value, "__class__") and value.__class__.__name__ == "ObjectId":
            return str(value)
        return value

    def export_v1_snapshot(self) -> Dict[str, List[Dict]]:
        """Read all v1 collections into JSON-serializable lists (strictly read-only)."""
        def _dump(coll, sort_spec):
            rows = []
            for raw in coll.find({}).sort(sort_spec):
                doc = self._json_safe(raw)
                doc.pop("_id", None)
                rows.append(doc)
            return rows

        return {
            "ensembles": _dump(self.ensembles, [("ensemble_id", ASCENDING)]),
            "ensemble_defaults": _dump(
                self.ensemble_defaults,
                [("ensemble_id", ASCENDING), ("command", ASCENDING), ("variant", ASCENDING)],
            ),
            "operations": _dump(self.operations, [("operation_id", ASCENDING)]),
            "measurements": _dump(
                self.measurements,
                [
                    ("ensemble_id", ASCENDING),
                    ("measurement_type", ASCENDING),
                    ("config_number", ASCENDING),
                ],
            ),
        }
