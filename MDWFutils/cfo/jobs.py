"""Scheduler-agnostic canonical job models and workflow pack protocol for CFO."""

from __future__ import annotations

import hashlib
import json
from datetime import datetime, timezone
from enum import Enum
from typing import TYPE_CHECKING, Any, Literal, Optional, Protocol

from pydantic import BaseModel, ConfigDict, Field, field_validator

from .storage import StageItem, StagingPlan, ensure_utc_datetime

if TYPE_CHECKING:
    from .catalog import BuildRecord, DatasetRecord
    from .site import SiteProfile


class JobState(str, Enum):
    """Normalized cross-facility job lifecycle states."""

    PLANNED = "PLANNED"
    PENDING = "PENDING"
    QUEUED = "QUEUED"
    RUNNING = "RUNNING"
    COMPLETING = "COMPLETING"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"
    CANCELLED = "CANCELLED"
    TIMEOUT = "TIMEOUT"
    UNKNOWN = "UNKNOWN"


ACTIVE_JOB_STATES = frozenset(
    {
        JobState.PENDING,
        JobState.QUEUED,
        JobState.RUNNING,
        JobState.COMPLETING,
    }
)

TERMINAL_JOB_STATES = frozenset(
    {
        JobState.COMPLETED,
        JobState.FAILED,
        JobState.CANCELLED,
        JobState.TIMEOUT,
    }
)


class ResourceRequest(BaseModel):
    """Scheduler-agnostic compute resource envelope."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    nodes: int = Field(..., ge=1)
    gpus_per_node: int = Field(default=0, ge=0)
    cpus_per_task: int = Field(default=1, ge=1)
    walltime_minutes: int = Field(..., ge=1)
    queue_or_qos: str = Field(..., min_length=1)
    account: str = Field(..., min_length=1)
    constraint: Optional[str] = None


class CanonicalJobSpec(BaseModel):
    """Portable execution specification compiled to IRI v2 JobSpec by iri_mapping."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    job_kind: Literal["hmc", "measurement", "benchmark", "build", "validate", "archive", "custom"]
    pack_name: str = Field(..., min_length=1)
    site_id: str = Field(..., min_length=1)
    resource_id: Optional[str] = None
    dataset_id: Optional[str] = None
    build_id: Optional[str] = None
    executable: str = Field(..., min_length=1)
    arguments: list[str] = Field(default_factory=list)
    working_dir: str = Field(..., min_length=1)
    environment: dict[str, str] = Field(default_factory=dict)
    resources: ResourceRequest
    stdout_path: str = Field(..., min_length=1)
    stderr_path: str = Field(..., min_length=1)
    spool_dir: str = Field(..., min_length=1)
    metadata: dict[str, Any] = Field(default_factory=dict)


class JobHandle(BaseModel):
    """Facility job handle returned after IRI v2 job submission."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    operation_id: str = Field(..., min_length=1)
    site_id: str = Field(..., min_length=1)
    resource_id: str = Field(..., min_length=1)
    facility_job_id: str = Field(..., min_length=1)
    idempotency_key: str = Field(..., min_length=1)
    submitted_at: datetime

    @field_validator("submitted_at")
    @classmethod
    def _validate_submitted_at(cls, value: datetime) -> datetime:
        return ensure_utc_datetime(value)


class JobStatusSnapshot(BaseModel):
    """Normalized status poll snapshot for a submitted facility job."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    handle: JobHandle
    state: JobState
    exit_code: Optional[int] = None
    native_state: str = Field(..., min_length=1)
    started_at: Optional[datetime] = None
    ended_at: Optional[datetime] = None
    raw_payload: dict[str, Any] = Field(default_factory=dict)

    @field_validator("started_at", "ended_at")
    @classmethod
    def _validate_optional_timestamps(cls, value: Optional[datetime]) -> Optional[datetime]:
        return ensure_utc_datetime(value) if value is not None else None


class JobPlan(BaseModel):
    """Persisted dry-run execution plan awaiting explicit submission approval."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    plan_id: str = Field(..., min_length=1)
    operation_id: str = Field(..., min_length=1)
    site_id: str = Field(..., min_length=1)
    pack_name: str = Field(..., min_length=1)
    spec: CanonicalJobSpec
    staging_plan: StagingPlan
    idempotency_key: str = Field(..., min_length=1)
    compatibility_ok: bool = True
    compatibility_notes: list[str] = Field(default_factory=list)
    created_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))

    @field_validator("created_at")
    @classmethod
    def _validate_created_at(cls, value: datetime) -> datetime:
        return ensure_utc_datetime(value)


class WorkflowPack(Protocol):
    """Pluggable science workflow pack producing CanonicalJobSpec and staged files."""

    pack_name: str

    def parameter_schema(self) -> dict[str, Any]: ...

    def render_job(
        self,
        site: SiteProfile,
        params: dict[str, Any],
        dataset: Optional[DatasetRecord] = None,
        build: Optional[BuildRecord] = None,
    ) -> tuple[CanonicalJobSpec, list[StageItem]]: ...


def compute_idempotency_key(spec: CanonicalJobSpec, logical_nonce: str) -> str:
    """Compute a deterministic SHA-256 Idempotency-Key from canonical spec and logical nonce."""
    payload = {
        "spec": spec.model_dump(mode="json"),
        "logical_nonce": logical_nonce,
    }
    canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()
