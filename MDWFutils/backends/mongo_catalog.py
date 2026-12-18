"""MongoDB Community adapter for CFO CatalogRepository (additive cfo_* collections)."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime, timedelta, timezone
from typing import Any, Literal, Optional

from pymongo import ASCENDING, DESCENDING, MongoClient, ReturnDocument
from pymongo.errors import DuplicateKeyError, PyMongoError

from ..cfo.catalog import BuildRecord, DatasetRecord, EventRecord, OperationRecord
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

    def close(self) -> None:
        """Close the underlying MongoClient once."""
        if self._closed:
            return
        self.client.close()
        self._closed = True
