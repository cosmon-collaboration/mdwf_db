"""MongoDB Community adapter for CFO CatalogRepository (additive cfo_* collections)."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime, timedelta, timezone
from typing import Literal, Optional

from pymongo import ASCENDING, DESCENDING, MongoClient
from pymongo.errors import DuplicateKeyError, PyMongoError

from ..cfo.catalog import EventRecord
from ..cfo.exceptions import CFOError

_UTC_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


def _utc_epoch_micros(value: datetime) -> int:
    """Return exact integer microseconds since the UTC epoch without float rounding."""
    delta = value.astimezone(timezone.utc) - _UTC_EPOCH
    return (delta.days * 86_400 + delta.seconds) * 1_000_000 + delta.microseconds


def _datetime_from_epoch_micros(micros: int) -> datetime:
    """Reconstruct an exact microsecond-precision UTC datetime from epoch microseconds."""
    return _UTC_EPOCH + timedelta(microseconds=micros)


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
            self.cfo_events = self.db.cfo_events
            if ensure_indexes:
                self.ensure_indexes()
        except PyMongoError as exc:
            raise CFOError(f"Failed to initialize MongoCatalogRepository: {exc}") from exc

    def ensure_indexes(self) -> None:
        """Ensure additive Slice 0 CFO collection indexes exist."""
        try:
            self.cfo_events.create_index("event_id", unique=True)
            self.cfo_events.create_index(
                [("source", ASCENDING), ("created_at_us", DESCENDING), ("event_id", DESCENDING)]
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
            # Keep native BSON UTC datetime (for MongoDB TTL/date queries) plus exact integer
            # epoch microseconds so sub-millisecond ordering matches Python/FakeCatalogRepository.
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
                micros = doc.pop("created_at_us", None)
                if isinstance(micros, int):
                    doc["created_at"] = _datetime_from_epoch_micros(micros)
                results.append(EventRecord.model_validate(doc))
            return results
        except PyMongoError as exc:
            raise CFOError(f"Failed to query CFO events: {exc}") from exc

    def close(self) -> None:
        """Close the underlying MongoClient once."""
        if self._closed:
            return
        self.client.close()
        self._closed = True
