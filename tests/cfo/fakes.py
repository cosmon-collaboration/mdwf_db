"""In-memory fake CatalogRepository and offline fixtures for CFO tests."""

from __future__ import annotations

from collections.abc import Sequence
from typing import Literal, Optional

from MDWFutils.cfo.catalog import EventRecord


class FakeCatalogRepository:
    """Deterministic offline CatalogRepository matching MongoCatalogRepository semantics."""

    backend_name = "fake"

    def __init__(self) -> None:
        self._events: dict[str, EventRecord] = {}

    def ping(self) -> bool:
        return True

    def ingest_events(self, events: Sequence[EventRecord]) -> int:
        inserted = 0
        for event in events:
            if event.event_id in self._events:
                continue
            self._events[event.event_id] = event
            inserted += 1
        return inserted

    def list_events(
        self,
        source: Optional[Literal["spool", "mcp"]] = None,
        operation_id: Optional[str] = None,
        limit: int = 50,
    ) -> list[EventRecord]:
        if limit <= 0:
            return []
        filtered = [
            ev
            for ev in self._events.values()
            if (source is None or ev.source == source)
            and (operation_id is None or ev.operation_id == operation_id)
        ]
        filtered.sort(key=lambda ev: (ev.created_at, ev.event_id), reverse=True)
        return filtered[:limit]
