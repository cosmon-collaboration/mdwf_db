"""Backend-agnostic CFO catalog models and repository protocol (Slice 0)."""

from __future__ import annotations

import uuid
from collections.abc import Sequence
from datetime import datetime, timezone
from typing import Any, Literal, Optional, Protocol

from pydantic import BaseModel, ConfigDict, Field, field_validator


def ensure_utc_datetime(value: datetime) -> datetime:
    """Enforce timezone-aware timestamps and normalize non-UTC offsets to UTC."""
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("Timestamp must be timezone-aware (UTC); naive datetimes are not allowed.")
    return value.astimezone(timezone.utc)


class EventRecord(BaseModel):
    """Unified activity/telemetry event persisted in cfo_events."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    event_id: str = Field(default_factory=lambda: str(uuid.uuid4()), min_length=1)
    source: Literal["spool", "mcp"]
    event_type: str = Field(..., min_length=1)
    site_id: Optional[str] = None
    operation_id: Optional[str] = None
    payload: dict[str, Any] = Field(default_factory=dict)
    created_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))

    @field_validator("created_at")
    @classmethod
    def _validate_created_at(cls, value: datetime) -> datetime:
        return ensure_utc_datetime(value)


class CatalogRepository(Protocol):
    """Storage-agnostic metadata contract implemented by Mongo and fake adapters."""

    @property
    def backend_name(self) -> str: ...

    def ping(self) -> bool: ...

    def ingest_events(self, events: Sequence[EventRecord]) -> int: ...

    def list_events(
        self,
        source: Optional[Literal["spool", "mcp"]] = None,
        operation_id: Optional[str] = None,
        limit: int = 50,
    ) -> list[EventRecord]: ...


class InMemoryCatalogRepository:
    """Ephemeral in-memory CatalogRepository for --offline-mock CLI demos."""

    def __init__(self, *, backend_name: str = "memory") -> None:
        self._backend_name = backend_name
        self._events: dict[str, EventRecord] = {}

    @property
    def backend_name(self) -> str:
        return self._backend_name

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
