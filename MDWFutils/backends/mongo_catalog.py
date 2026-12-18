"""MongoDB Community adapter for CFO CatalogRepository (additive cfo_* collections)."""

from __future__ import annotations

from collections.abc import Sequence
from typing import Literal, Optional

from pymongo import ASCENDING, DESCENDING, MongoClient
from pymongo.errors import DuplicateKeyError, PyMongoError

from ..cfo.catalog import EventRecord
from ..cfo.exceptions import CFOError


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
            self.cfo_events.create_index([("source", ASCENDING), ("created_at", DESCENDING)])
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
            # Store native UTC datetime so MongoDB sorts chronologically identically to Python.
            doc["created_at"] = event.created_at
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
                .sort([("created_at", DESCENDING), ("event_id", DESCENDING)])
                .limit(limit)
            )
            return [EventRecord.model_validate(doc) for doc in cursor]
        except PyMongoError as exc:
            raise CFOError(f"Failed to query CFO events: {exc}") from exc

    def close(self) -> None:
        """Close the underlying MongoClient once."""
        if self._closed:
            return
        self.client.close()
        self._closed = True
