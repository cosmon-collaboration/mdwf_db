"""MongoDB Community adapter for CFO CatalogRepository (additive cfo_* collections)."""

from __future__ import annotations

import os
from collections.abc import Sequence
from datetime import datetime, timedelta, timezone
from typing import Any, Literal, Optional

from pymongo import ASCENDING, DESCENDING, TEXT, MongoClient, ReturnDocument
from pymongo.errors import DuplicateKeyError, PyMongoError

from ..cfo.catalog import (
    BenchmarkRecord,
    BuildRecord,
    DatasetRecord,
    DefaultsRecord,
    EventRecord,
    LogEntryRecord,
    OperationRecord,
)
from ..cfo.exceptions import CFOError, CatalogConflictError
from ..cfo.jobs import JobState

_UTC_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


def _utc_epoch_micros(value: datetime) -> int:
    """Return exact integer microseconds since the UTC epoch without float rounding."""
    delta = value.astimezone(timezone.utc) - _UTC_EPOCH
    return (delta.days * 86_400 + delta.seconds) * 1_000_000 + delta.microseconds


def _datetime_from_epoch_micros(micros: int) -> datetime:
    """Reconstruct an exact microsecond-precision UTC datetime from epoch microseconds."""
    return _UTC_EPOCH + timedelta(microseconds=micros)


def _restore_micros(doc: dict[str, Any], field: str, micros_field: str) -> None:
    micros = doc.pop(micros_field, None)
    if isinstance(micros, int):
        doc[field] = _datetime_from_epoch_micros(micros)


class MongoCatalogRepository:
    """MongoDB-backed CatalogRepository keeping pymongo isolated inside MDWFutils/backends/."""

    backend_name = "mongodb"

    def __init__(
        self,
        connection_string: str,
        *,
        database_name: Optional[str] = None,
        ensure_indexes: bool = True,
        server_selection_timeout_ms: int = 5000,
    ) -> None:
        self._closed = False
        try:
            self.client: MongoClient = MongoClient(
                connection_string,
                serverSelectionTimeoutMS=server_selection_timeout_ms,
                retryWrites=True,
                tz_aware=True,
            )
            self.db = self.client[database_name] if database_name else self.client.get_database()
            if ensure_indexes:
                self.ensure_indexes()
        except PyMongoError as exc:
            raise CFOError(f"Failed to initialize MongoCatalogRepository: {exc}") from exc

    @property
    def cfo_events(self) -> Any:
        return self.db.cfo_events

    @property
    def cfo_datasets(self) -> Any:
        return self.db.cfo_datasets

    @property
    def cfo_builds(self) -> Any:
        return self.db.cfo_builds

    @property
    def cfo_operations(self) -> Any:
        return self.db.cfo_operations

    @property
    def cfo_benchmarks(self) -> Any:
        return self.db.cfo_benchmarks

    @property
    def cfo_log_entries(self) -> Any:
        return self.db.cfo_log_entries

    @property
    def cfo_defaults(self) -> Any:
        return self.db.cfo_defaults

    def ensure_indexes(self) -> None:
        """Ensure additive CFO collection indexes exist."""
        try:
            self.cfo_events.create_index("event_id", unique=True)
            self.cfo_events.create_index(
                [("source", ASCENDING), ("created_at_us", DESCENDING), ("event_id", DESCENDING)]
            )

            self.cfo_datasets.create_index("dataset_id", unique=True)
            self.cfo_datasets.create_index([("workspace", ASCENDING), ("visibility", ASCENDING)])
            self.cfo_datasets.create_index([("locations.site_id", ASCENDING)])

            self.cfo_builds.create_index("build_id", unique=True)
            self.cfo_builds.create_index(
                [
                    ("site_id", ASCENDING),
                    ("software_name", ASCENDING),
                    ("compatibility_fingerprint", ASCENDING),
                ]
            )

            self.cfo_operations.create_index("operation_id", unique=True)
            self.cfo_operations.create_index("idempotency_key", unique=True)
            self.cfo_operations.create_index(
                [("site_id", ASCENDING), ("facility_job_id", ASCENDING)],
                unique=True,
                partialFilterExpression={"facility_job_id": {"$type": "string"}},
            )
            self.cfo_operations.create_index([("plan.plan_id", ASCENDING)])
            self.cfo_operations.create_index(
                [("site_id", ASCENDING), ("state", ASCENDING), ("updated_at_us", DESCENDING)]
            )

            benchmarks_col = getattr(self.db, "cfo_benchmarks", None)
            if benchmarks_col is not None:
                benchmarks_col.create_index("benchmark_id", unique=True)
                benchmarks_col.create_index(
                    [("code_name", ASCENDING), ("site_id", ASCENDING), ("recorded_at_us", DESCENDING)]
                )

            logs_col = getattr(self.db, "cfo_log_entries", None)
            if logs_col is not None:
                logs_col.create_index("log_id", unique=True)
                logs_col.create_index([("operation_id", ASCENDING), ("error_class", ASCENDING)])
                logs_col.create_index(
                    [("summary", TEXT), ("excerpt", TEXT), ("suggested_fix", TEXT)]
                )
                raw_ttl_days = os.getenv("CFO_LOG_TTL_DAYS", "90").strip()
                try:
                    ttl_days = int(raw_ttl_days) if raw_ttl_days else 90
                except ValueError:
                    ttl_days = 90
                if ttl_days > 0:
                    logs_col.create_index("created_at", expireAfterSeconds=ttl_days * 86400)

            defaults_col = getattr(self.db, "cfo_defaults", None)
            if defaults_col is not None:
                defaults_col.create_index(
                    [("scope_key", ASCENDING), ("version", ASCENDING)],
                    unique=True,
                )
                defaults_col.create_index([("scope_key", ASCENDING), ("is_active", ASCENDING)])
        except PyMongoError as exc:
            raise CFOError(f"Failed to ensure MongoDB CFO indexes: {exc}") from exc

    def ping(self) -> bool:
        """Verify MongoDB server reachability."""
        try:
            self.client.admin.command("ping")
            return True
        except PyMongoError as exc:
            raise CFOError(f"MongoDB ping failed: {exc}") from exc

    def ingest_events(self, events: Sequence[EventRecord]) -> int:
        """Insert events idempotently using unique event_id deduplication."""
        inserted = 0
        for event in events:
            doc = event.model_dump(mode="json")
            # Keep native BSON UTC datetime plus exact integer epoch microseconds
            # so sub-millisecond ordering matches Python/FakeCatalogRepository.
            doc["created_at"] = event.created_at
            doc["created_at_us"] = _utc_epoch_micros(event.created_at)
            try:
                self.cfo_events.insert_one(doc)
                inserted += 1
            except DuplicateKeyError:
                continue
            except PyMongoError as exc:
                raise CFOError(f"Failed to ingest CFO event {event.event_id!r}: {exc}") from exc
        return inserted

    def list_events(
        self,
        source: Optional[Literal["spool", "mcp"]] = None,
        operation_id: Optional[str] = None,
        limit: int = 50,
    ) -> list[EventRecord]:
        """List stored CFO events ordered newest-first."""
        if limit <= 0:
            return []
        query: dict[str, str] = {}
        if source is not None:
            query["source"] = source
        if operation_id is not None:
            query["operation_id"] = operation_id
        try:
            cursor = (
                self.cfo_events.find(query, {"_id": 0})
                .sort([("created_at_us", DESCENDING), ("event_id", DESCENDING)])
                .limit(limit)
            )
            results: list[EventRecord] = []
            for raw_doc in cursor:
                doc = dict(raw_doc)
                _restore_micros(doc, "created_at", "created_at_us")
                results.append(EventRecord.model_validate(doc))
            return results
        except PyMongoError as exc:
            raise CFOError(f"Failed to query CFO events: {exc}") from exc

    def _decode_dataset(self, raw_doc: dict[str, Any]) -> DatasetRecord:
        doc = dict(raw_doc)
        _restore_micros(doc, "created_at", "created_at_us")
        _restore_micros(doc, "updated_at", "updated_at_us")
        return DatasetRecord.model_validate(doc)

    def upsert_dataset(self, record: DatasetRecord) -> DatasetRecord:
        """Insert or replace a DatasetRecord in cfo_datasets."""
        doc = record.model_dump(mode="json")
        doc["created_at"] = record.created_at
        doc["created_at_us"] = _utc_epoch_micros(record.created_at)
        doc["updated_at"] = record.updated_at
        doc["updated_at_us"] = _utc_epoch_micros(record.updated_at)
        try:
            self.cfo_datasets.replace_one({"dataset_id": record.dataset_id}, doc, upsert=True)
            return record
        except DuplicateKeyError as exc:
            raise CatalogConflictError(f"Dataset conflict for {record.dataset_id!r}: {exc}") from exc
        except PyMongoError as exc:
            raise CFOError(f"Failed to upsert dataset {record.dataset_id!r}: {exc}") from exc

    def get_dataset(self, dataset_id: str) -> Optional[DatasetRecord]:
        """Fetch a DatasetRecord by dataset_id."""
        try:
            raw = self.cfo_datasets.find_one({"dataset_id": dataset_id}, {"_id": 0})
            return self._decode_dataset(raw) if raw is not None else None
        except PyMongoError as exc:
            raise CFOError(f"Failed to get dataset {dataset_id!r}: {exc}") from exc

    def list_datasets(
        self,
        workspace: Optional[str] = None,
        site_id: Optional[str] = None,
    ) -> list[DatasetRecord]:
        """List DatasetRecords filtered optionally by workspace and site_id."""
        query: dict[str, Any] = {}
        if workspace is not None:
            query["workspace"] = workspace
        if site_id is not None:
            query["locations.site_id"] = site_id
        try:
            cursor = self.cfo_datasets.find(query, {"_id": 0}).sort(
                [("updated_at_us", DESCENDING), ("dataset_id", DESCENDING)]
            )
            return [self._decode_dataset(raw) for raw in cursor]
        except PyMongoError as exc:
            raise CFOError(f"Failed to list datasets: {exc}") from exc

    def promote_visibility(
        self,
        dataset_id: str,
        visibility: Literal["private", "collaboration", "public"],
    ) -> DatasetRecord:
        """Update dataset visibility or raise CatalogConflictError when missing."""
        now = datetime.now(timezone.utc)
        try:
            updated = self.cfo_datasets.find_one_and_update(
                {"dataset_id": dataset_id},
                {
                    "$set": {
                        "visibility": visibility,
                        "updated_at": now,
                        "updated_at_us": _utc_epoch_micros(now),
                    }
                },
                projection={"_id": 0},
                return_document=ReturnDocument.AFTER,
            )
            if updated is None:
                raise CatalogConflictError(f"Dataset {dataset_id!r} does not exist.")
            return self._decode_dataset(updated)
        except PyMongoError as exc:
            raise CFOError(f"Failed to promote visibility for {dataset_id!r}: {exc}") from exc

    def _decode_build(self, raw_doc: dict[str, Any]) -> BuildRecord:
        doc = dict(raw_doc)
        _restore_micros(doc, "created_at", "created_at_us")
        return BuildRecord.model_validate(doc)

    def upsert_build(self, record: BuildRecord) -> BuildRecord:
        """Insert or replace a BuildRecord in cfo_builds."""
        doc = record.model_dump(mode="json")
        doc["created_at"] = record.created_at
        doc["created_at_us"] = _utc_epoch_micros(record.created_at)
        try:
            self.cfo_builds.replace_one({"build_id": record.build_id}, doc, upsert=True)
            return record
        except DuplicateKeyError as exc:
            raise CatalogConflictError(f"Build conflict for {record.build_id!r}: {exc}") from exc
        except PyMongoError as exc:
            raise CFOError(f"Failed to upsert build {record.build_id!r}: {exc}") from exc

    def get_build(self, build_id: str) -> Optional[BuildRecord]:
        """Fetch a BuildRecord by build_id."""
        try:
            raw = self.cfo_builds.find_one({"build_id": build_id}, {"_id": 0})
            return self._decode_build(raw) if raw is not None else None
        except PyMongoError as exc:
            raise CFOError(f"Failed to get build {build_id!r}: {exc}") from exc

    def find_compatible_builds(
        self,
        site_id: str,
        software_name: Optional[str] = None,
        compatibility_fingerprint: Optional[str] = None,
    ) -> list[BuildRecord]:
        """Find ready BuildRecords for a site matching optional software and fingerprint."""
        query: dict[str, Any] = {"site_id": site_id, "status": "ready"}
        if software_name is not None:
            query["software_name"] = software_name
        if compatibility_fingerprint is not None:
            query["compatibility_fingerprint"] = compatibility_fingerprint
        try:
            cursor = self.cfo_builds.find(query, {"_id": 0}).sort(
                [("created_at_us", DESCENDING), ("build_id", DESCENDING)]
            )
            return [self._decode_build(raw) for raw in cursor]
        except PyMongoError as exc:
            raise CFOError(f"Failed to query compatible builds: {exc}") from exc

    def _decode_operation(self, raw_doc: dict[str, Any]) -> OperationRecord:
        doc = dict(raw_doc)
        _restore_micros(doc, "created_at", "created_at_us")
        _restore_micros(doc, "updated_at", "updated_at_us")
        _restore_micros(doc, "submitted_at", "submitted_at_us")
        _restore_micros(doc, "started_at", "started_at_us")
        _restore_micros(doc, "ended_at", "ended_at_us")
        return OperationRecord.model_validate(doc)

    def upsert_operation(self, record: OperationRecord) -> OperationRecord:
        """Insert or replace an OperationRecord enforcing partial-unique facility_job_id."""
        doc = record.model_dump(mode="json")
        doc["created_at"] = record.created_at
        doc["created_at_us"] = _utc_epoch_micros(record.created_at)
        doc["updated_at"] = record.updated_at
        doc["updated_at_us"] = _utc_epoch_micros(record.updated_at)
        if record.submitted_at is not None:
            doc["submitted_at"] = record.submitted_at
            doc["submitted_at_us"] = _utc_epoch_micros(record.submitted_at)
        if record.started_at is not None:
            doc["started_at"] = record.started_at
            doc["started_at_us"] = _utc_epoch_micros(record.started_at)
        if record.ended_at is not None:
            doc["ended_at"] = record.ended_at
            doc["ended_at_us"] = _utc_epoch_micros(record.ended_at)
        try:
            self.cfo_operations.replace_one(
                {"operation_id": record.operation_id},
                doc,
                upsert=True,
            )
            return record
        except DuplicateKeyError as exc:
            raise CatalogConflictError(
                f"Operation uniqueness conflict for {record.operation_id!r}: {exc}"
            ) from exc
        except PyMongoError as exc:
            raise CFOError(f"Failed to upsert operation {record.operation_id!r}: {exc}") from exc

    def get_operation(self, operation_id: str) -> Optional[OperationRecord]:
        """Fetch an OperationRecord by operation_id."""
        try:
            raw = self.cfo_operations.find_one({"operation_id": operation_id}, {"_id": 0})
            return self._decode_operation(raw) if raw is not None else None
        except PyMongoError as exc:
            raise CFOError(f"Failed to get operation {operation_id!r}: {exc}") from exc

    def get_operation_by_facility_id(
        self,
        site_id: str,
        facility_job_id: str,
    ) -> Optional[OperationRecord]:
        """Fetch an OperationRecord by (site_id, facility_job_id)."""
        try:
            raw = self.cfo_operations.find_one(
                {"site_id": site_id, "facility_job_id": facility_job_id},
                {"_id": 0},
            )
            return self._decode_operation(raw) if raw is not None else None
        except PyMongoError as exc:
            raise CFOError(
                f"Failed to get operation by facility id ({site_id!r}, {facility_job_id!r}): {exc}"
            ) from exc

    def get_operation_by_idempotency_key(
        self,
        idempotency_key: str,
    ) -> Optional[OperationRecord]:
        """Fetch an OperationRecord by idempotency_key."""
        try:
            raw = self.cfo_operations.find_one(
                {"idempotency_key": idempotency_key},
                {"_id": 0},
            )
            return self._decode_operation(raw) if raw is not None else None
        except PyMongoError as exc:
            raise CFOError(
                f"Failed to get operation by idempotency_key {idempotency_key!r}: {exc}"
            ) from exc

    def list_operations(
        self,
        site_id: Optional[str] = None,
        state: Optional[JobState | str] = None,
        dataset_id: Optional[str] = None,
        limit: int = 100,
    ) -> list[OperationRecord]:
        """List OperationRecords ordered newest-updated first."""
        if limit <= 0:
            return []
        query: dict[str, Any] = {}
        if site_id is not None:
            query["site_id"] = site_id
        if state is not None:
            query["state"] = state.value if isinstance(state, JobState) else str(state)
        if dataset_id is not None:
            query["dataset_id"] = dataset_id
        try:
            cursor = (
                self.cfo_operations.find(query, {"_id": 0})
                .sort([("updated_at_us", DESCENDING), ("operation_id", DESCENDING)])
                .limit(limit)
            )
            return [self._decode_operation(raw) for raw in cursor]
        except PyMongoError as exc:
            raise CFOError(f"Failed to list operations: {exc}") from exc

    def claim_planned_operation(self, plan_id: str) -> Optional[OperationRecord]:
        """Atomically transition a PLANNED operation for plan_id to PENDING."""
        now = datetime.now(timezone.utc)
        try:
            raw = self.cfo_operations.find_one_and_update(
                {"plan.plan_id": plan_id, "state": JobState.PLANNED.value},
                {
                    "$set": {
                        "state": JobState.PENDING.value,
                        "updated_at": now,
                        "updated_at_us": _utc_epoch_micros(now),
                    }
                },
                projection={"_id": 0},
                return_document=ReturnDocument.AFTER,
            )
            return self._decode_operation(raw) if raw is not None else None
        except PyMongoError as exc:
            raise CFOError(f"Failed to claim planned operation {plan_id!r}: {exc}") from exc

    def _decode_benchmark(self, raw_doc: dict[str, Any]) -> BenchmarkRecord:
        doc = dict(raw_doc)
        _restore_micros(doc, "recorded_at", "recorded_at_us")
        return BenchmarkRecord.model_validate(doc)

    def upsert_benchmark(self, record: BenchmarkRecord) -> BenchmarkRecord:
        """Insert or replace a BenchmarkRecord in cfo_benchmarks."""
        doc = record.model_dump(mode="json")
        doc["recorded_at"] = record.recorded_at
        doc["recorded_at_us"] = _utc_epoch_micros(record.recorded_at)
        try:
            self.cfo_benchmarks.replace_one(
                {"benchmark_id": record.benchmark_id},
                doc,
                upsert=True,
            )
            return record
        except DuplicateKeyError as exc:
            raise CatalogConflictError(
                f"Benchmark conflict for {record.benchmark_id!r}: {exc}"
            ) from exc
        except PyMongoError as exc:
            raise CFOError(f"Failed to upsert benchmark {record.benchmark_id!r}: {exc}") from exc

    def get_benchmark(self, benchmark_id: str) -> Optional[BenchmarkRecord]:
        """Fetch a BenchmarkRecord by benchmark_id."""
        try:
            raw = self.cfo_benchmarks.find_one({"benchmark_id": benchmark_id}, {"_id": 0})
            return self._decode_benchmark(raw) if raw is not None else None
        except PyMongoError as exc:
            raise CFOError(f"Failed to get benchmark {benchmark_id!r}: {exc}") from exc

    def list_benchmarks(
        self,
        code_name: Optional[str] = None,
        site_id: Optional[str] = None,
        limit: int = 50,
    ) -> list[BenchmarkRecord]:
        """List BenchmarkRecords ordered newest-first."""
        if limit <= 0:
            return []
        query: dict[str, Any] = {}
        if code_name is not None:
            query["code_name"] = code_name
        if site_id is not None:
            query["site_id"] = site_id
        try:
            cursor = (
                self.cfo_benchmarks.find(query, {"_id": 0})
                .sort([("recorded_at_us", DESCENDING), ("benchmark_id", DESCENDING)])
                .limit(limit)
            )
            return [self._decode_benchmark(raw) for raw in cursor]
        except PyMongoError as exc:
            raise CFOError(f"Failed to list benchmarks: {exc}") from exc

    def _decode_log_entry(self, raw_doc: dict[str, Any]) -> LogEntryRecord:
        doc = dict(raw_doc)
        doc.pop("score", None)
        _restore_micros(doc, "created_at", "created_at_us")
        return LogEntryRecord.model_validate(doc)

    def upsert_log_entry(self, record: LogEntryRecord) -> LogEntryRecord:
        """Insert or replace a LogEntryRecord in cfo_log_entries."""
        doc = record.model_dump(mode="json")
        doc["created_at"] = record.created_at
        doc["created_at_us"] = _utc_epoch_micros(record.created_at)
        try:
            self.cfo_log_entries.replace_one({"log_id": record.log_id}, doc, upsert=True)
            return record
        except DuplicateKeyError as exc:
            raise CatalogConflictError(f"Log entry conflict for {record.log_id!r}: {exc}") from exc
        except PyMongoError as exc:
            raise CFOError(f"Failed to upsert log entry {record.log_id!r}: {exc}") from exc

    def get_log_entry(self, log_id: str) -> Optional[LogEntryRecord]:
        """Fetch a LogEntryRecord by log_id."""
        try:
            raw = self.cfo_log_entries.find_one({"log_id": log_id}, {"_id": 0})
            return self._decode_log_entry(raw) if raw is not None else None
        except PyMongoError as exc:
            raise CFOError(f"Failed to get log entry {log_id!r}: {exc}") from exc

    def search_logs(
        self,
        query: Optional[str] = None,
        error_class: Optional[str] = None,
        operation_id: Optional[str] = None,
        limit: int = 20,
    ) -> list[LogEntryRecord]:
        """Search cfo_log_entries using MongoDB $text search when query is provided."""
        if limit <= 0:
            return []
        mongo_query: dict[str, Any] = {}
        if error_class is not None:
            mongo_query["error_class"] = error_class
        if operation_id is not None:
            mongo_query["operation_id"] = operation_id
        cleaned_query = query.strip() if isinstance(query, str) else ""
        try:
            if cleaned_query:
                mongo_query["$text"] = {"$search": cleaned_query}
                cursor = (
                    self.cfo_log_entries.find(
                        mongo_query,
                        {"_id": 0, "score": {"$meta": "textScore"}},
                    )
                    .sort(
                        [
                            ("score", {"$meta": "textScore"}),
                            ("created_at_us", DESCENDING),
                            ("log_id", DESCENDING),
                        ]
                    )
                    .limit(limit)
                )
            else:
                cursor = (
                    self.cfo_log_entries.find(mongo_query, {"_id": 0})
                    .sort([("created_at_us", DESCENDING), ("log_id", DESCENDING)])
                    .limit(limit)
                )
            return [self._decode_log_entry(raw) for raw in cursor]
        except PyMongoError as exc:
            raise CFOError(f"Failed to search log entries: {exc}") from exc

    def _decode_defaults(self, raw_doc: dict[str, Any]) -> DefaultsRecord:
        doc = dict(raw_doc)
        _restore_micros(doc, "promoted_at", "promoted_at_us")
        return DefaultsRecord.model_validate(doc)

    def get_active_defaults(self, scope_key: str) -> Optional[DefaultsRecord]:
        """Fetch the active DefaultsRecord for scope_key."""
        try:
            raw = self.cfo_defaults.find_one(
                {"scope_key": scope_key, "is_active": True},
                {"_id": 0},
                sort=[("version", DESCENDING)],
            )
            return self._decode_defaults(raw) if raw is not None else None
        except PyMongoError as exc:
            raise CFOError(f"Failed to get active defaults for {scope_key!r}: {exc}") from exc

    def list_defaults(self, scope_key: Optional[str] = None) -> list[DefaultsRecord]:
        """List DefaultsRecords ordered newest-promoted first."""
        query: dict[str, Any] = {}
        if scope_key is not None:
            query["scope_key"] = scope_key
        try:
            cursor = self.cfo_defaults.find(query, {"_id": 0}).sort(
                [("promoted_at_us", DESCENDING), ("version", DESCENDING), ("scope_key", DESCENDING)]
            )
            return [self._decode_defaults(raw) for raw in cursor]
        except PyMongoError as exc:
            raise CFOError(f"Failed to list defaults: {exc}") from exc

    def promote_defaults_record(
        self,
        scope_key: str,
        params: dict[str, Any],
        source_benchmark_id: str,
        source_operation_id: str,
        source_validation_id: str,
        rationale: str,
    ) -> DefaultsRecord:
        """Deactivate prior active version for scope_key and insert version = prev + 1."""
        try:
            latest = self.cfo_defaults.find_one(
                {"scope_key": scope_key},
                {"_id": 0},
                sort=[("version", DESCENDING)],
            )
            active = self.cfo_defaults.find_one(
                {"scope_key": scope_key, "is_active": True},
                {"_id": 0},
                sort=[("version", DESCENDING)],
            )
            max_version = int(latest["version"]) if latest is not None else 0
            if active is not None:
                previous_version: Optional[int] = int(active["version"])
            elif max_version > 0:
                previous_version = max_version
            else:
                previous_version = None

            self.cfo_defaults.update_many(
                {"scope_key": scope_key, "is_active": True},
                {"$set": {"is_active": False}},
            )

            now = datetime.now(timezone.utc)
            promoted = DefaultsRecord(
                scope_key=scope_key,
                version=max_version + 1,
                is_active=True,
                params=dict(params),
                source_benchmark_id=source_benchmark_id,
                source_operation_id=source_operation_id,
                source_validation_id=source_validation_id,
                previous_version=previous_version,
                rationale=rationale,
                promoted_at=now,
            )
            doc = promoted.model_dump(mode="json")
            doc["promoted_at"] = promoted.promoted_at
            doc["promoted_at_us"] = _utc_epoch_micros(promoted.promoted_at)
            self.cfo_defaults.insert_one(doc)
            return promoted
        except DuplicateKeyError as exc:
            raise CatalogConflictError(
                f"Defaults version conflict for {scope_key!r}: {exc}"
            ) from exc
        except PyMongoError as exc:
            raise CFOError(f"Failed to promote defaults for {scope_key!r}: {exc}") from exc

    def close(self) -> None:
        """Close the underlying MongoClient once."""
        if self._closed:
            return
        self.client.close()
        self._closed = True
