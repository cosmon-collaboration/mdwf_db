"""Backend-agnostic CFO catalog models and repository protocol."""

from __future__ import annotations

import re
import threading
import uuid
from collections.abc import Sequence
from datetime import datetime, timezone
from typing import Any, Literal, Optional, Protocol

from pydantic import BaseModel, ConfigDict, Field, field_validator

from .exceptions import CatalogConflictError
from .jobs import JobPlan, JobState
from .storage import StorageLocation, ensure_utc_datetime

__all__ = [
    "BenchmarkRecord",
    "BuildRecord",
    "CatalogRepository",
    "DatasetRecord",
    "DefaultsRecord",
    "EventRecord",
    "InMemoryCatalogRepository",
    "LogEntryRecord",
    "OperationRecord",
    "ValidationCheck",
    "ValidationReport",
    "ensure_utc_datetime",
]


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


class DatasetRecord(BaseModel):
    """Cross-facility physics dataset or ensemble projection in cfo_datasets."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    dataset_id: str = Field(..., min_length=1)
    name: str = Field(..., min_length=1)
    workspace: str = Field(..., min_length=1)
    visibility: Literal["private", "collaboration", "public"] = "private"
    domain_scheme: str = Field(default="lattice.qcd", min_length=1)
    pack_schema: str = Field(..., min_length=1)
    compatibility_fingerprint: str = Field(..., min_length=1)
    domain_metadata: dict[str, Any] = Field(default_factory=dict)
    locations: list[StorageLocation] = Field(default_factory=list)
    legacy_ensemble_id: Optional[int] = None
    created_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    updated_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))

    @field_validator("created_at", "updated_at")
    @classmethod
    def _validate_timestamps(cls, value: datetime) -> datetime:
        return ensure_utc_datetime(value)


class BuildRecord(BaseModel):
    """Site-specific software build lineage record in cfo_builds."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    build_id: str = Field(..., min_length=1)
    site_id: str = Field(..., min_length=1)
    software_name: str = Field(..., min_length=1)
    compatibility_fingerprint: str = Field(..., min_length=1)
    git_commit: str = Field(default="unknown", min_length=1)
    compiler_flags: list[str] = Field(default_factory=list)
    gpu_arch: str = Field(..., min_length=1)
    binary_path: str = Field(..., min_length=1)
    status: Literal["ready", "building", "failed", "deprecated"] = "ready"
    created_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))

    @field_validator("created_at")
    @classmethod
    def _validate_created_at(cls, value: datetime) -> datetime:
        return ensure_utc_datetime(value)


class ValidationCheck(BaseModel):
    """Single validation gate check result."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    name: str = Field(..., min_length=1)
    passed: bool
    observed: Any
    threshold: Any
    message: str


class ValidationReport(BaseModel):
    """Validation report embedded on OperationRecord.validation."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    validation_id: str = Field(..., min_length=1)
    operation_id: str = Field(..., min_length=1)
    dataset_id: Optional[str] = None
    passed: bool
    checks: list[ValidationCheck] = Field(default_factory=list)
    created_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))

    @field_validator("created_at")
    @classmethod
    def _validate_created_at(cls, value: datetime) -> datetime:
        return ensure_utc_datetime(value)


class BenchmarkRecord(BaseModel):
    """Structured cross-facility benchmark telemetry record in cfo_benchmarks."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    benchmark_id: str = Field(..., min_length=1)
    operation_id: str = Field(..., min_length=1)
    site_id: str = Field(..., min_length=1)
    build_id: Optional[str] = None
    code_name: str = Field(..., min_length=1)
    problem_size: str = Field(..., min_length=1)
    node_count: int = Field(..., ge=1)
    gpu_count: int = Field(..., ge=0)
    wall_seconds: float
    throughput_gflops: float
    time_to_solution_s: float
    memory_hwm_gb: float
    solver_iterations: int = Field(default=0, ge=0)
    params_used: dict[str, Any] = Field(default_factory=dict)
    metrics_json: dict[str, Any] = Field(default_factory=dict)
    recorded_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))

    @field_validator("recorded_at")
    @classmethod
    def _validate_recorded_at(cls, value: datetime) -> datetime:
        return ensure_utc_datetime(value)


class LogEntryRecord(BaseModel):
    """Classified HPC job failure log and remediation record in cfo_log_entries."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    log_id: str = Field(..., min_length=1)
    operation_id: str = Field(..., min_length=1)
    site_id: str = Field(..., min_length=1)
    stream: Literal["stdout", "stderr", "solver"] = "stderr"
    error_class: str = Field(..., min_length=1)
    severity: Literal["info", "warn", "error", "fatal"] = "error"
    summary: str = Field(..., min_length=1)
    excerpt: str = ""
    suggested_fix: str = ""
    suggested_patch: dict[str, Any] = Field(default_factory=dict)
    created_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))

    @field_validator("created_at")
    @classmethod
    def _validate_created_at(cls, value: datetime) -> datetime:
        return ensure_utc_datetime(value)


class DefaultsRecord(BaseModel):
    """Run-bound versioned parameter defaults record in cfo_defaults."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    scope_key: str = Field(..., min_length=1)
    version: int = Field(..., ge=1)
    is_active: bool = True
    params: dict[str, Any] = Field(default_factory=dict)
    source_benchmark_id: str = Field(..., min_length=1)
    source_operation_id: str = Field(..., min_length=1)
    source_validation_id: str = Field(..., min_length=1)
    previous_version: Optional[int] = None
    rationale: str = ""
    promoted_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))

    @field_validator("promoted_at")
    @classmethod
    def _validate_promoted_at(cls, value: datetime) -> datetime:
        return ensure_utc_datetime(value)


class OperationRecord(BaseModel):
    """Cross-facility job operation record persisted in cfo_operations."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    operation_id: str = Field(..., min_length=1)
    site_id: str = Field(..., min_length=1)
    resource_id: str = Field(..., min_length=1)
    job_kind: str = Field(default="benchmark", min_length=1)
    pack_name: str = Field(..., min_length=1)
    state: JobState = JobState.PLANNED
    idempotency_key: str = Field(..., min_length=1)
    facility_job_id: Optional[str] = None
    dataset_id: Optional[str] = None
    build_id: Optional[str] = None
    plan: Optional[JobPlan] = None
    validation: Optional[ValidationReport] = None
    diagnosis_id: Optional[str] = None
    result_summary: dict[str, Any] = Field(default_factory=dict)
    error: Optional[str] = None
    native_state: Optional[str] = None
    exit_code: Optional[int] = None
    submitted_at: Optional[datetime] = None
    started_at: Optional[datetime] = None
    ended_at: Optional[datetime] = None
    created_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    updated_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))

    @field_validator("created_at", "updated_at")
    @classmethod
    def _validate_required_timestamps(cls, value: datetime) -> datetime:
        return ensure_utc_datetime(value)

    @field_validator("submitted_at", "started_at", "ended_at")
    @classmethod
    def _validate_optional_timestamps(cls, value: Optional[datetime]) -> Optional[datetime]:
        return ensure_utc_datetime(value) if value is not None else None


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

    def upsert_dataset(self, record: DatasetRecord) -> DatasetRecord: ...

    def get_dataset(self, dataset_id: str) -> Optional[DatasetRecord]: ...

    def list_datasets(
        self,
        workspace: Optional[str] = None,
        site_id: Optional[str] = None,
    ) -> list[DatasetRecord]: ...

    def promote_visibility(
        self,
        dataset_id: str,
        visibility: Literal["private", "collaboration", "public"],
    ) -> DatasetRecord: ...

    def upsert_build(self, record: BuildRecord) -> BuildRecord: ...

    def get_build(self, build_id: str) -> Optional[BuildRecord]: ...

    def find_compatible_builds(
        self,
        site_id: str,
        software_name: Optional[str] = None,
        compatibility_fingerprint: Optional[str] = None,
    ) -> list[BuildRecord]: ...

    def upsert_operation(self, record: OperationRecord) -> OperationRecord: ...

    def get_operation(self, operation_id: str) -> Optional[OperationRecord]: ...

    def get_operation_by_facility_id(
        self,
        site_id: str,
        facility_job_id: str,
    ) -> Optional[OperationRecord]: ...

    def get_operation_by_idempotency_key(
        self,
        idempotency_key: str,
    ) -> Optional[OperationRecord]: ...

    def list_operations(
        self,
        site_id: Optional[str] = None,
        state: Optional[JobState | str] = None,
        dataset_id: Optional[str] = None,
        limit: int = 100,
    ) -> list[OperationRecord]: ...

    def claim_planned_operation(self, plan_id: str) -> Optional[OperationRecord]: ...

    def upsert_benchmark(self, record: BenchmarkRecord) -> BenchmarkRecord: ...

    def get_benchmark(self, benchmark_id: str) -> Optional[BenchmarkRecord]: ...

    def list_benchmarks(
        self,
        code_name: Optional[str] = None,
        site_id: Optional[str] = None,
        limit: int = 50,
    ) -> list[BenchmarkRecord]: ...

    def upsert_log_entry(self, record: LogEntryRecord) -> LogEntryRecord: ...

    def get_log_entry(self, log_id: str) -> Optional[LogEntryRecord]: ...

    def search_logs(
        self,
        query: Optional[str] = None,
        error_class: Optional[str] = None,
        operation_id: Optional[str] = None,
        limit: int = 20,
    ) -> list[LogEntryRecord]: ...

    def get_active_defaults(self, scope_key: str) -> Optional[DefaultsRecord]: ...

    def list_defaults(self, scope_key: Optional[str] = None) -> list[DefaultsRecord]: ...

    def promote_defaults_record(
        self,
        scope_key: str,
        params: dict[str, Any],
        source_benchmark_id: str,
        source_operation_id: str,
        source_validation_id: str,
        rationale: str,
    ) -> DefaultsRecord: ...


_TEXT_STOPWORDS = frozenset(
    {"a", "an", "and", "as", "at", "by", "for", "in", "is", "of", "on", "or", "the", "to", "with"}
)


def _score_log_entry(entry: LogEntryRecord, query: str) -> int:
    q_clean = query.strip().lower()
    if not q_clean:
        return 1
    raw_tokens = re.findall(r"[a-z0-9_]+", q_clean)
    tokens = [tok for tok in raw_tokens if len(tok) >= 2 and tok not in _TEXT_STOPWORDS]
    if not tokens:
        tokens = [tok for tok in raw_tokens if tok] or q_clean.split()

    summary_l = entry.summary.lower()
    fix_l = entry.suggested_fix.lower()
    excerpt_l = entry.excerpt.lower()
    err_l = entry.error_class.lower()

    summary_words = set(re.findall(r"[a-z0-9_]+", summary_l))
    fix_words = set(re.findall(r"[a-z0-9_]+", fix_l))
    excerpt_words = set(re.findall(r"[a-z0-9_]+", excerpt_l))
    err_words = set(re.findall(r"[a-z0-9_]+", err_l))

    score = 0
    for tok in set(tokens):
        if tok in summary_words:
            score += 4
        if tok in fix_words:
            score += 3
        if tok in err_words:
            score += 3
        if tok in excerpt_words:
            score += 1
    if q_clean in summary_l or q_clean in fix_l:
        score += 5
    return score


class InMemoryCatalogRepository:
    """Thread-safe in-memory CatalogRepository for --offline-mock CLI and tests."""

    def __init__(self, *, backend_name: str = "memory") -> None:
        self._backend_name = backend_name
        self._lock = threading.Lock()
        self._events: dict[str, EventRecord] = {}
        self._datasets: dict[str, DatasetRecord] = {}
        self._builds: dict[str, BuildRecord] = {}
        self._operations: dict[str, OperationRecord] = {}
        self._benchmarks: dict[str, BenchmarkRecord] = {}
        self._log_entries: dict[str, LogEntryRecord] = {}
        self._defaults: dict[tuple[str, int], DefaultsRecord] = {}

    @property
    def backend_name(self) -> str:
        return self._backend_name

    def ping(self) -> bool:
        return True

    def ingest_events(self, events: Sequence[EventRecord]) -> int:
        with self._lock:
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
        with self._lock:
            filtered = [
                ev
                for ev in self._events.values()
                if (source is None or ev.source == source)
                and (operation_id is None or ev.operation_id == operation_id)
            ]
        filtered.sort(key=lambda ev: (ev.created_at, ev.event_id), reverse=True)
        return filtered[:limit]

    def upsert_dataset(self, record: DatasetRecord) -> DatasetRecord:
        with self._lock:
            self._datasets[record.dataset_id] = record
            return record

    def get_dataset(self, dataset_id: str) -> Optional[DatasetRecord]:
        with self._lock:
            return self._datasets.get(dataset_id)

    def list_datasets(
        self,
        workspace: Optional[str] = None,
        site_id: Optional[str] = None,
    ) -> list[DatasetRecord]:
        with self._lock:
            items = [
                ds
                for ds in self._datasets.values()
                if (workspace is None or ds.workspace == workspace)
                and (site_id is None or any(loc.site_id == site_id for loc in ds.locations))
            ]
        items.sort(key=lambda ds: (ds.updated_at, ds.dataset_id), reverse=True)
        return items

    def promote_visibility(
        self,
        dataset_id: str,
        visibility: Literal["private", "collaboration", "public"],
    ) -> DatasetRecord:
        with self._lock:
            existing = self._datasets.get(dataset_id)
            if existing is None:
                raise CatalogConflictError(f"Dataset {dataset_id!r} does not exist.")
            updated = existing.model_copy(
                update={
                    "visibility": visibility,
                    "updated_at": datetime.now(timezone.utc),
                }
            )
            self._datasets[dataset_id] = updated
            return updated

    def upsert_build(self, record: BuildRecord) -> BuildRecord:
        with self._lock:
            self._builds[record.build_id] = record
            return record

    def get_build(self, build_id: str) -> Optional[BuildRecord]:
        with self._lock:
            return self._builds.get(build_id)

    def find_compatible_builds(
        self,
        site_id: str,
        software_name: Optional[str] = None,
        compatibility_fingerprint: Optional[str] = None,
    ) -> list[BuildRecord]:
        with self._lock:
            items = [
                b
                for b in self._builds.values()
                if b.site_id == site_id
                and b.status == "ready"
                and (software_name is None or b.software_name == software_name)
                and (
                    compatibility_fingerprint is None
                    or b.compatibility_fingerprint == compatibility_fingerprint
                )
            ]
        items.sort(key=lambda b: (b.created_at, b.build_id), reverse=True)
        return items

    def upsert_operation(self, record: OperationRecord) -> OperationRecord:
        with self._lock:
            for existing_id, existing in self._operations.items():
                if existing_id == record.operation_id:
                    continue
                if existing.idempotency_key == record.idempotency_key:
                    raise CatalogConflictError(
                        f"Duplicate idempotency_key {record.idempotency_key!r} across operations."
                    )
                # Mirror MongoDB partialFilterExpression={"facility_job_id": {"$type": "string"}}
                if (
                    isinstance(record.facility_job_id, str)
                    and isinstance(existing.facility_job_id, str)
                    and existing.site_id == record.site_id
                    and existing.facility_job_id == record.facility_job_id
                ):
                    raise CatalogConflictError(
                        f"Duplicate (site_id={record.site_id!r}, "
                        f"facility_job_id={record.facility_job_id!r})."
                    )
            self._operations[record.operation_id] = record
            return record

    def get_operation(self, operation_id: str) -> Optional[OperationRecord]:
        with self._lock:
            return self._operations.get(operation_id)

    def get_operation_by_facility_id(
        self,
        site_id: str,
        facility_job_id: str,
    ) -> Optional[OperationRecord]:
        with self._lock:
            for op in self._operations.values():
                if op.site_id == site_id and op.facility_job_id == facility_job_id:
                    return op
            return None

    def get_operation_by_idempotency_key(
        self,
        idempotency_key: str,
    ) -> Optional[OperationRecord]:
        with self._lock:
            for op in self._operations.values():
                if op.idempotency_key == idempotency_key:
                    return op
            return None

    def list_operations(
        self,
        site_id: Optional[str] = None,
        state: Optional[JobState | str] = None,
        dataset_id: Optional[str] = None,
        limit: int = 100,
    ) -> list[OperationRecord]:
        if limit <= 0:
            return []
        target_state = JobState(state) if isinstance(state, str) else state
        with self._lock:
            items = [
                op
                for op in self._operations.values()
                if (site_id is None or op.site_id == site_id)
                and (target_state is None or op.state == target_state)
                and (dataset_id is None or op.dataset_id == dataset_id)
            ]
        items.sort(key=lambda op: (op.updated_at, op.operation_id), reverse=True)
        return items[:limit]

    def claim_planned_operation(self, plan_id: str) -> Optional[OperationRecord]:
        with self._lock:
            for op_id, op in self._operations.items():
                if op.plan is not None and op.plan.plan_id == plan_id and op.state == JobState.PLANNED:
                    claimed = op.model_copy(
                        update={
                            "state": JobState.PENDING,
                            "updated_at": datetime.now(timezone.utc),
                        }
                    )
                    self._operations[op_id] = claimed
                    return claimed
            return None

    def upsert_benchmark(self, record: BenchmarkRecord) -> BenchmarkRecord:
        with self._lock:
            self._benchmarks[record.benchmark_id] = record
            return record

    def get_benchmark(self, benchmark_id: str) -> Optional[BenchmarkRecord]:
        with self._lock:
            return self._benchmarks.get(benchmark_id)

    def list_benchmarks(
        self,
        code_name: Optional[str] = None,
        site_id: Optional[str] = None,
        limit: int = 50,
    ) -> list[BenchmarkRecord]:
        if limit <= 0:
            return []
        with self._lock:
            items = [
                bm
                for bm in self._benchmarks.values()
                if (code_name is None or bm.code_name == code_name)
                and (site_id is None or bm.site_id == site_id)
            ]
        items.sort(key=lambda bm: (bm.recorded_at, bm.benchmark_id), reverse=True)
        return items[:limit]

    def upsert_log_entry(self, record: LogEntryRecord) -> LogEntryRecord:
        with self._lock:
            self._log_entries[record.log_id] = record
            return record

    def get_log_entry(self, log_id: str) -> Optional[LogEntryRecord]:
        with self._lock:
            return self._log_entries.get(log_id)

    def search_logs(
        self,
        query: Optional[str] = None,
        error_class: Optional[str] = None,
        operation_id: Optional[str] = None,
        limit: int = 20,
    ) -> list[LogEntryRecord]:
        if limit <= 0:
            return []
        with self._lock:
            candidates = [
                entry
                for entry in self._log_entries.values()
                if (error_class is None or entry.error_class == error_class)
                and (operation_id is None or entry.operation_id == operation_id)
            ]
        if query is not None and query.strip():
            scored: list[tuple[int, LogEntryRecord]] = []
            for entry in candidates:
                score = _score_log_entry(entry, query)
                if score > 0:
                    scored.append((score, entry))
            scored.sort(
                key=lambda item: (item[0], item[1].created_at, item[1].log_id),
                reverse=True,
            )
            return [entry for _, entry in scored[:limit]]

        candidates.sort(key=lambda entry: (entry.created_at, entry.log_id), reverse=True)
        return candidates[:limit]

    def get_active_defaults(self, scope_key: str) -> Optional[DefaultsRecord]:
        with self._lock:
            active = [
                rec
                for rec in self._defaults.values()
                if rec.scope_key == scope_key and rec.is_active
            ]
        if not active:
            return None
        active.sort(key=lambda rec: (rec.version, rec.promoted_at), reverse=True)
        return active[0]

    def list_defaults(self, scope_key: Optional[str] = None) -> list[DefaultsRecord]:
        with self._lock:
            items = [
                rec
                for rec in self._defaults.values()
                if scope_key is None or rec.scope_key == scope_key
            ]
        items.sort(key=lambda rec: (rec.promoted_at, rec.version, rec.scope_key), reverse=True)
        return items

    def promote_defaults_record(
        self,
        scope_key: str,
        params: dict[str, Any],
        source_benchmark_id: str,
        source_operation_id: str,
        source_validation_id: str,
        rationale: str,
    ) -> DefaultsRecord:
        with self._lock:
            scope_records = [
                (key, rec)
                for key, rec in self._defaults.items()
                if rec.scope_key == scope_key
            ]
            max_version = max((rec.version for _, rec in scope_records), default=0)
            active_records = [rec for _, rec in scope_records if rec.is_active]
            previous_version: Optional[int]
            if active_records:
                previous_version = max(rec.version for rec in active_records)
            elif max_version > 0:
                previous_version = max_version
            else:
                previous_version = None

            for key, rec in scope_records:
                if rec.is_active:
                    self._defaults[key] = rec.model_copy(update={"is_active": False})

            next_version = max_version + 1
            promoted = DefaultsRecord(
                scope_key=scope_key,
                version=next_version,
                is_active=True,
                params=dict(params),
                source_benchmark_id=source_benchmark_id,
                source_operation_id=source_operation_id,
                source_validation_id=source_validation_id,
                previous_version=previous_version,
                rationale=rationale,
                promoted_at=datetime.now(timezone.utc),
            )
            self._defaults[(scope_key, next_version)] = promoted
            return promoted
