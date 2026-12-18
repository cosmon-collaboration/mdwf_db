"""Site abstraction, IRI Facility API v2 client, and site registry."""

from __future__ import annotations

import base64
import os
import time
from collections.abc import Sequence
from datetime import datetime, timezone
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal, Optional, Protocol
from urllib.parse import urlsplit

import httpx
import yaml
from pydantic import BaseModel, ConfigDict, Field, ValidationError, field_validator

from .catalog import ensure_utc_datetime
from .exceptions import CFOError, IRIAuthError, IRIRequestError, IdempotencyConflictError, scrub_secrets
from .iri_mapping import (
    build_iri_job_payload,
    extract_project_entries,
    parse_allocations,
    parse_job_handle,
    parse_job_status,
    parse_resource_status,
    route_for,
)
from .jobs import ACTIVE_JOB_STATES, CanonicalJobSpec, JobHandle, JobStatusSnapshot

if TYPE_CHECKING:
    from .catalog import CatalogRepository

ALLOWED_CAPABILITIES = frozenset({"status", "account", "compute", "filesystem", "task"})
_RETRYABLE_STATUS_CODES = frozenset({429, 502, 503, 504})
_TERMINAL_TASK_STATES = frozenset({"completed", "succeeded", "done"})
_FAILED_TASK_STATES = frozenset({"failed", "error", "cancelled", "canceled"})


class ResourceLimits(BaseModel):
    """Declared compute resource ceilings for a facility site."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    max_nodes: int = Field(default=128, ge=1)
    max_gpus_per_node: int = Field(default=8, ge=0)
    max_walltime_minutes: int = Field(default=720, ge=1)
    allowed_queues: list[str] = Field(default_factory=list)


class SiteProfile(BaseModel):
    """Static facility configuration for a DOE IRI v2 site (never stores secrets)."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    site_id: str = Field(..., min_length=1)
    facility_name: str = Field(..., min_length=1)
    iri_base_url: str = Field(..., min_length=1)
    default_resource_id: str = Field(..., min_length=1)
    auth_provider: Literal["globus_env", "bearer_env", "none"] = "globus_env"
    auth_token_env: Optional[str] = None
    globus_scope: Optional[str] = None
    storage_roots: dict[str, str] = Field(default_factory=dict)
    toolchain_defaults: dict[str, Any] = Field(default_factory=dict)
    resource_limits: ResourceLimits = Field(default_factory=ResourceLimits)
    capabilities: frozenset[str] = Field(default_factory=lambda: frozenset({"status", "account"}))

    @field_validator("capabilities")
    @classmethod
    def _validate_capabilities(cls, value: frozenset[str]) -> frozenset[str]:
        invalid = value - ALLOWED_CAPABILITIES
        if invalid:
            raise ValueError(f"Unsupported site capabilities: {sorted(invalid)}")
        return value


class ResourceStatus(BaseModel):
    """Normalized availability status for an IRI v2 compute/facility resource."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    site_id: str = Field(..., min_length=1)
    resource_id: str = Field(..., min_length=1)
    state: Literal["up", "degraded", "down", "unknown"]
    incidents: list[str] = Field(default_factory=list)
    observed_at: datetime

    @field_validator("observed_at")
    @classmethod
    def _validate_observed_at(cls, value: datetime) -> datetime:
        return ensure_utc_datetime(value)


class AllocationSnapshot(BaseModel):
    """Normalized project allocation snapshot from IRI v2 account endpoints."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    site_id: str = Field(..., min_length=1)
    project_id: str = Field(..., min_length=1)
    balance_hours: Optional[float] = None
    allocated_hours: Optional[float] = None
    used_hours: Optional[float] = None
    unit: str = "gpu_node_hours"
    observed_at: datetime

    @field_validator("observed_at")
    @classmethod
    def _validate_observed_at(cls, value: datetime) -> datetime:
        return ensure_utc_datetime(value)


class SiteSummary(BaseModel):
    """Aggregated site profile, health status, and allocation view for Workbench APIs."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    profile: SiteProfile
    status: ResourceStatus
    allocations: list[AllocationSnapshot] = Field(default_factory=list)
    active_operations: int = Field(default=0, ge=0)
    error: Optional[str] = None


class SiteClient(Protocol):
    """Facility client contract spanning status, account, compute, filesystem, and tasks."""

    def get_profile(self) -> SiteProfile: ...

    def get_resource_status(self, resource_id: Optional[str] = None) -> ResourceStatus: ...

    def get_allocations(self, project_id: Optional[str] = None) -> list[AllocationSnapshot]: ...

    def submit_job(self, spec: CanonicalJobSpec, idempotency_key: str) -> JobHandle: ...

    def get_job_status(self, handle: JobHandle) -> JobStatusSnapshot: ...

    def cancel_job(self, handle: JobHandle) -> JobStatusSnapshot: ...

    def stage_file(self, remote_path: str, content: bytes, mode: str = "0644") -> str: ...

    def read_file_tail(self, remote_path: str, max_bytes: int = 65536) -> str: ...

    def list_dir(self, remote_path: str) -> list[dict[str, Any]]: ...

    def poll_task(self, task_id: str) -> dict[str, Any]: ...


class IRISiteClient:
    """Synchronous DOE IRI Facility API v2 client backed by httpx.Client."""

    def __init__(
        self,
        profile: SiteProfile,
        *,
        client: Optional[httpx.Client] = None,
        transport: Optional[httpx.BaseTransport] = None,
        timeout_seconds: float = 15.0,
        max_retries: int = 3,
        retry_backoff_seconds: float = 0.2,
    ) -> None:
        self.profile = profile
        self.timeout_seconds = timeout_seconds
        self.max_retries = max(1, max_retries)
        self.retry_backoff_seconds = max(0.0, retry_backoff_seconds)
        self._last_links: dict[str, Any] = {}
        if client is not None:
            self._client = client
            self._owns_client = False
        else:
            self._client = httpx.Client(
                base_url=profile.iri_base_url,
                transport=transport,
                timeout=timeout_seconds,
            )
            self._owns_client = True

    def __repr__(self) -> str:
        return (
            f"IRISiteClient(site_id={self.profile.site_id!r}, "
            f"iri_base_url={self.profile.iri_base_url!r})"
        )

    def close(self) -> None:
        if self._owns_client:
            self._client.close()

    def __enter__(self) -> IRISiteClient:
        return self

    def __exit__(self, *args: Any) -> None:
        self.close()

    def _validate_destination_origin(self, url: str, *, require_auth: bool) -> None:
        """Prevent authenticated requests from following cross-origin or scheme-downgraded HAL URLs."""
        if not require_auth:
            return
        parsed_target = urlsplit(url)
        if not parsed_target.scheme and not parsed_target.netloc:
            return
        parsed_base = urlsplit(self.profile.iri_base_url)
        target_origin = (parsed_target.scheme.lower(), parsed_target.netloc.lower())
        base_origin = (parsed_base.scheme.lower(), parsed_base.netloc.lower())
        if target_origin != base_origin:
            raise IRIAuthError(
                f"Refusing to send bearer token to untrusted destination origin for site {self.profile.site_id!r}.",
                status_code=None,
                url=url,
            )

    def _resolve_auth_headers(self, *, require_auth: bool, url: str) -> tuple[dict[str, str], Optional[str]]:
        if not require_auth or self.profile.auth_provider == "none":
            return {}, None
        env_name = self.profile.auth_token_env
        if not env_name:
            raise IRIAuthError(
                f"Site {self.profile.site_id!r} requires auth ({self.profile.auth_provider}) "
                "but auth_token_env is not configured.",
                status_code=None,
                url=url,
            )
        token = os.getenv(env_name, "").strip()
        if not token:
            raise IRIAuthError(
                f"Missing bearer token in environment variable {env_name!r} for site {self.profile.site_id!r}.",
                status_code=None,
                url=url,
            )
        return {"Authorization": f"Bearer {token}"}, token

    def request_json(
        self,
        method: str,
        url: str,
        *,
        require_auth: bool = False,
        headers: Optional[dict[str, str]] = None,
        json_body: Any = None,
    ) -> Any:
        """Perform an IRI v2 HTTP request with bounded transient retries and secret scrubbing."""
        self._validate_destination_origin(url, require_auth=require_auth)
        auth_headers, token = self._resolve_auth_headers(require_auth=require_auth, url=url)
        merged_headers = {"Accept": "application/json", **auth_headers, **(headers or {})}
        secrets = (token,) if token else ()

        for attempt in range(self.max_retries):
            try:
                response = self._client.request(
                    method,
                    url,
                    headers=merged_headers,
                    json=json_body,
                )
            except httpx.TransportError as exc:
                if attempt + 1 < self.max_retries:
                    if self.retry_backoff_seconds > 0:
                        time.sleep(self.retry_backoff_seconds * (2**attempt))
                    continue
                raise IRIRequestError(
                    f"Transport error calling IRI v2 {method} {url}: {scrub_secrets(str(exc), secrets)}",
                    status_code=None,
                    url=url,
                    secrets=secrets,
                ) from None

            status = response.status_code
            if status in _RETRYABLE_STATUS_CODES and attempt + 1 < self.max_retries:
                if self.retry_backoff_seconds > 0:
                    time.sleep(self.retry_backoff_seconds * (2**attempt))
                continue

            redacted_body = scrub_secrets(response.text, secrets)[:300]
            if status in (401, 403):
                raise IRIAuthError(
                    f"IRI v2 authentication failed (HTTP {status}) for {method} {url}: {redacted_body}",
                    status_code=status,
                    url=str(response.url),
                    secrets=secrets,
                )
            if status == 422:
                raise IdempotencyConflictError(
                    f"IRI v2 rejected request (HTTP 422) for {method} {url}: {redacted_body}",
                    status_code=status,
                    url=str(response.url),
                    secrets=secrets,
                )
            if status >= 400:
                raise IRIRequestError(
                    f"IRI v2 request failed (HTTP {status}) for {method} {url}: {redacted_body}",
                    status_code=status,
                    url=str(response.url),
                    secrets=secrets,
                )

            if not response.content:
                return {}
            try:
                return response.json()
            except ValueError:
                raise IRIRequestError(
                    f"Invalid JSON response from IRI v2 {method} {url}",
                    status_code=status,
                    url=str(response.url),
                    secrets=secrets,
                ) from None

        raise IRIRequestError(
            f"IRI v2 request exhausted retries for {method} {url}",
            status_code=None,
            url=url,
            secrets=secrets,
        )

    def get_profile(self) -> SiteProfile:
        return self.profile

    def get_raw_resource_status(self, resource_id: Optional[str] = None) -> dict[str, Any]:
        target_id = resource_id or self.profile.default_resource_id
        method, path = route_for("status_resource", resource_id=target_id)
        payload = self.request_json(method, path, require_auth=False)
        if not isinstance(payload, dict):
            raise IRIRequestError(
                f"Expected JSON object from {path}, got {type(payload).__name__}",
                url=path,
            )
        if isinstance(payload.get("_links"), dict):
            self._last_links = payload["_links"]
        return payload

    def get_resource_status(self, resource_id: Optional[str] = None) -> ResourceStatus:
        target_id = resource_id or self.profile.default_resource_id
        payload = self.get_raw_resource_status(target_id)
        return parse_resource_status(self.profile.site_id, target_id, payload)

    def get_raw_whoami(self) -> Any:
        method, path = route_for("account_whoami", links=self._last_links)
        return self.request_json(method, path, require_auth=True)

    def get_raw_projects(self) -> Any:
        method, path = route_for("account_projects", links=self._last_links)
        return self.request_json(method, path, require_auth=True)

    def get_raw_allocations(
        self,
        project_id: Optional[str] = None,
        *,
        projects_payload: Any = None,
    ) -> tuple[list[Any], list[AllocationSnapshot]]:
        """Fetch raw IRI v2 allocation payloads alongside normalized AllocationSnapshots."""
        if project_id is not None:
            method, path = route_for(
                "account_allocations",
                links=self._last_links,
                project_id=project_id,
            )
            payload = self.request_json(method, path, require_auth=True)
            return [payload], parse_allocations(self.profile.site_id, payload)

        raw_projects = projects_payload if projects_payload is not None else self.get_raw_projects()
        entries = extract_project_entries(raw_projects)

        raw_allocs: list[Any] = []
        snapshots: list[AllocationSnapshot] = []
        for pid, proj_links in entries:
            method, path = route_for(
                "account_allocations",
                links=proj_links or self._last_links,
                project_id=pid,
            )
            alloc_payload = self.request_json(method, path, require_auth=True)
            raw_allocs.append(alloc_payload)
            snapshots.extend(parse_allocations(self.profile.site_id, alloc_payload))
        return raw_allocs, snapshots

    def get_allocations(self, project_id: Optional[str] = None) -> list[AllocationSnapshot]:
        _, snapshots = self.get_raw_allocations(project_id=project_id)
        return snapshots

    def submit_job(
        self,
        spec: CanonicalJobSpec,
        idempotency_key: str,
        *,
        operation_id: Optional[str] = None,
    ) -> JobHandle:
        """Submit a CanonicalJobSpec to IRI v2 compute with Idempotency-Key protection."""
        target_resource = spec.resource_id or self.profile.default_resource_id
        method, path = route_for(
            "compute_submit",
            links=self._last_links,
            resource_id=target_resource,
        )
        body = build_iri_job_payload(spec)
        payload = self.request_json(
            method,
            path,
            require_auth=True,
            headers={"Idempotency-Key": idempotency_key},
            json_body=body,
        )
        if not isinstance(payload, dict):
            raise IRIRequestError(
                f"Expected JSON object from {path}, got {type(payload).__name__}",
                url=path,
            )
        resolved_op_id = (
            operation_id
            or str(spec.metadata.get("operation_id") or "").strip()
            or f"op-{idempotency_key[:12]}"
        )
        return parse_job_handle(
            self.profile.site_id,
            target_resource,
            resolved_op_id,
            idempotency_key,
            payload,
        )

    def get_job_status(self, handle: JobHandle) -> JobStatusSnapshot:
        """Poll single-job status from IRI v2 compute."""
        method, path = route_for(
            "compute_status",
            links=self._last_links,
            resource_id=handle.resource_id,
            job_id=handle.facility_job_id,
        )
        payload = self.request_json(method, path, require_auth=True)
        if not isinstance(payload, dict):
            raise IRIRequestError(
                f"Expected JSON object from {path}, got {type(payload).__name__}",
                url=path,
            )
        return parse_job_status(handle, payload)

    def get_batch_job_statuses(
        self,
        resource_id: Optional[str] = None,
        job_ids: Optional[Sequence[str]] = None,
    ) -> list[dict[str, Any]]:
        """Query batch job statuses via POST /api/v2/compute/status/{resource_id}."""
        target_resource = resource_id or self.profile.default_resource_id
        method, path = route_for(
            "compute_status_batch",
            links=self._last_links,
            resource_id=target_resource,
        )
        body = {"job_ids": list(job_ids)} if job_ids is not None else {}
        payload = self.request_json(method, path, require_auth=True, json_body=body)
        if isinstance(payload, list):
            return [dict(item) for item in payload if isinstance(item, dict)]
        if isinstance(payload, dict):
            jobs = payload.get("jobs") or payload.get("items") or payload.get("results") or []
            if isinstance(jobs, list):
                return [dict(item) for item in jobs if isinstance(item, dict)]
        return []

    def cancel_job(self, handle: JobHandle) -> JobStatusSnapshot:
        """Cancel a job via DELETE /api/v2/compute/cancel/{resource_id}/{job_id}."""
        method, path = route_for(
            "compute_cancel",
            links=self._last_links,
            resource_id=handle.resource_id,
            job_id=handle.facility_job_id,
        )
        payload = self.request_json(method, path, require_auth=True)
        if not isinstance(payload, dict) or not payload:
            payload = {"state": "CANCELLED"}
        return parse_job_status(handle, payload)

    def poll_task(
        self,
        task_id: str,
        *,
        max_polls: int = 20,
        poll_interval_seconds: Optional[float] = None,
    ) -> dict[str, Any]:
        """Poll GET /api/v2/task/{task_id} until the asynchronous IRI task settles."""
        delay = (
            min(0.05, self.retry_backoff_seconds)
            if poll_interval_seconds is None
            else max(0.0, poll_interval_seconds)
        )
        for attempt in range(max(1, max_polls)):
            method, path = route_for("task_status", links=self._last_links, task_id=task_id)
            payload = self.request_json(method, path, require_auth=True)
            if not isinstance(payload, dict):
                raise IRIRequestError(
                    f"Expected JSON object from {path}, got {type(payload).__name__}",
                    url=path,
                )
            status = str(payload.get("status") or payload.get("state") or "").strip().lower()
            if status in _TERMINAL_TASK_STATES or not status:
                return payload
            if status in _FAILED_TASK_STATES:
                raise IRIRequestError(
                    f"IRI filesystem task {task_id!r} failed (status={status}).",
                    url=path,
                )
            if attempt + 1 < max_polls and delay > 0:
                time.sleep(delay)
        raise IRIRequestError(
            f"IRI task {task_id!r} did not complete within {max_polls} polls.",
            url=f"/api/v2/task/{task_id}",
        )

    def _resolve_task_or_result(self, payload: Any, *, url: str) -> dict[str, Any]:
        if not isinstance(payload, dict):
            raise IRIRequestError(
                f"Expected JSON object from {url}, got {type(payload).__name__}",
                url=url,
            )
        task_id = payload.get("task_id")
        if task_id:
            status = str(payload.get("status") or payload.get("state") or "").strip().lower()
            if status in _TERMINAL_TASK_STATES:
                return payload
            if status in _FAILED_TASK_STATES:
                raise IRIRequestError(
                    f"IRI filesystem task {task_id!r} failed (status={status}).",
                    url=url,
                )
            return self.poll_task(str(task_id))
        return payload

    def stage_file(self, remote_path: str, content: bytes, mode: str = "0644") -> str:
        """Upload small file content via IRI v2 filesystem upload + task polling."""
        method, path = route_for(
            "filesystem_upload",
            links=self._last_links,
            resource_id=self.profile.default_resource_id,
        )
        body = {
            "path": remote_path,
            "content_base64": base64.b64encode(content).decode("ascii"),
            "mode": mode,
        }
        payload = self.request_json(method, path, require_auth=True, json_body=body)
        resolved = self._resolve_task_or_result(payload, url=path)
        result = resolved.get("result") if isinstance(resolved.get("result"), dict) else resolved
        return str(result.get("path") or remote_path)

    def read_file_tail(self, remote_path: str, max_bytes: int = 65536) -> str:
        """Read the trailing bytes of a remote file via IRI v2 filesystem tail + task polling."""
        method, path = route_for(
            "filesystem_tail",
            links=self._last_links,
            resource_id=self.profile.default_resource_id,
        )
        payload = self.request_json(
            method,
            path,
            require_auth=True,
            json_body={"path": remote_path, "max_bytes": max_bytes},
        )
        resolved = self._resolve_task_or_result(payload, url=path)
        result = resolved.get("result") if isinstance(resolved.get("result"), dict) else resolved
        content = result.get("content")
        if content is None:
            content = result.get("output", "")
        return str(content)

    def list_dir(self, remote_path: str) -> list[dict[str, Any]]:
        """List a remote directory via IRI v2 filesystem ls + task polling."""
        method, path = route_for(
            "filesystem_ls",
            links=self._last_links,
            resource_id=self.profile.default_resource_id,
        )
        payload = self.request_json(
            method,
            path,
            require_auth=True,
            json_body={"path": remote_path},
        )
        resolved = self._resolve_task_or_result(payload, url=path)
        result = resolved.get("result") if isinstance(resolved.get("result"), dict) else resolved
        entries = result.get("entries") or result.get("items") or []
        if not isinstance(entries, list):
            return []
        return [dict(item) for item in entries if isinstance(item, dict)]

    def stat_file(self, remote_path: str) -> dict[str, Any]:
        """Inspect remote file metadata via IRI v2 filesystem stat + task polling."""
        method, path = route_for(
            "filesystem_stat",
            links=self._last_links,
            resource_id=self.profile.default_resource_id,
        )
        payload = self.request_json(
            method,
            path,
            require_auth=True,
            json_body={"path": remote_path},
        )
        resolved = self._resolve_task_or_result(payload, url=path)
        result = resolved.get("result") if isinstance(resolved.get("result"), dict) else resolved
        return dict(result)

    def download_file(self, remote_path: str) -> bytes:
        """Download a small remote file via IRI v2 filesystem download + task polling."""
        method, path = route_for(
            "filesystem_download",
            links=self._last_links,
            resource_id=self.profile.default_resource_id,
        )
        payload = self.request_json(
            method,
            path,
            require_auth=True,
            json_body={"path": remote_path},
        )
        resolved = self._resolve_task_or_result(payload, url=path)
        result = resolved.get("result") if isinstance(resolved.get("result"), dict) else resolved
        encoded = result.get("content_base64")
        if isinstance(encoded, str):
            return base64.b64decode(encoded.encode("ascii"))
        text = result.get("content")
        if isinstance(text, str):
            return text.encode("utf-8")
        return b""


class SiteRegistry:
    """Registry of configured DOE IRI v2 sites and their SiteClient instances."""

    def __init__(
        self,
        profiles: Sequence[SiteProfile],
        *,
        clients: Optional[dict[str, SiteClient]] = None,
    ) -> None:
        self._profiles: dict[str, SiteProfile] = {}
        for profile in profiles:
            if profile.site_id in self._profiles:
                raise CFOError(f"Duplicate site_id in site registry: {profile.site_id!r}")
            self._profiles[profile.site_id] = profile
        self._clients: dict[str, SiteClient] = dict(clients or {})

    def list_profiles(self) -> list[SiteProfile]:
        return list(self._profiles.values())

    def get_profile(self, site_id: str) -> SiteProfile:
        if site_id not in self._profiles:
            raise CFOError(f"Unknown site_id: {site_id!r}")
        return self._profiles[site_id]

    def get_client(self, site_id: str) -> SiteClient:
        profile = self.get_profile(site_id)
        if site_id not in self._clients:
            self._clients[site_id] = IRISiteClient(profile)
        return self._clients[site_id]

    def register_client(self, site_id: str, client: SiteClient) -> None:
        self.get_profile(site_id)
        self._clients[site_id] = client

    @classmethod
    def from_yaml(cls, path: Path) -> SiteRegistry:
        if not path.is_file():
            raise CFOError(f"Site configuration file not found: {path}")
        try:
            raw = yaml.safe_load(path.read_text(encoding="utf-8"))
        except (OSError, yaml.YAMLError) as exc:
            raise CFOError(f"Failed to read site configuration {path}: {exc}") from exc
        if raw is None:
            return cls([])
        if isinstance(raw, dict):
            entries = raw.get("sites", [])
            if not isinstance(entries, list):
                raise CFOError(f"Expected 'sites' list in site configuration {path}")
        elif isinstance(raw, list):
            entries = raw
        else:
            raise CFOError(f"Invalid site configuration structure in {path}")
        try:
            profiles = [SiteProfile.model_validate(entry) for entry in entries]
        except ValidationError as exc:
            raise CFOError(f"Invalid site profile in {path}: {exc}") from exc
        return cls(profiles)

    @classmethod
    def from_env(cls, env_var: str = "CFO_SITE_CONFIG") -> SiteRegistry:
        cfg_path = os.getenv(env_var, "").strip()
        if not cfg_path:
            raise CFOError(
                f"Environment variable {env_var} is not set. "
                "Set it to a site YAML path or use --offline-mock."
            )
        return cls.from_yaml(Path(cfg_path))

    @classmethod
    def offline_mock(cls) -> SiteRegistry:
        """Return a dual-site mock registry (Perlmutter + Frontier) driven in-process via TestClient."""
        from fastapi.testclient import TestClient

        from .mock_iri import create_mock_iri_app

        perlmutter_profile = SiteProfile(
            site_id="nersc-perlmutter",
            facility_name="NERSC Perlmutter (Mock IRI v2)",
            iri_base_url="http://perlmutter-mock.local",
            default_resource_id="perlmutter",
            auth_provider="none",
            globus_scope="https://auth.globus.org/scopes/ed3e577d-f7f3-4639-b96e-ff5a8445d699/iri_api",
            storage_roots={
                "project": "/global/cfs/cdirs/m2986",
                "scratch": "/pscratch/sd/cosmon",
            },
            toolchain_defaults={
                "gpu_arch": "sm_80",
                "compiler_wrapper": "CC",
                "mpi_launcher": "srun",
            },
            resource_limits=ResourceLimits(
                max_nodes=128,
                max_gpus_per_node=4,
                max_walltime_minutes=720,
                allowed_queues=["regular", "debug", "shared", "premium", "preempt"],
            ),
            capabilities=frozenset({"status", "account", "compute", "filesystem", "task"}),
        )
        frontier_profile = SiteProfile(
            site_id="olcf-frontier-sim",
            facility_name="OLCF Frontier (Mock IRI v2)",
            iri_base_url="http://frontier-mock.local",
            default_resource_id="frontier",
            auth_provider="none",
            storage_roots={
                "project": "/lustre/orion/lgt104/proj-shared",
                "scratch": "/lustre/orion/lgt104/scratch/cosmon",
            },
            toolchain_defaults={
                "gpu_arch": "gfx90a",
                "compiler_wrapper": "hipcc",
                "mpi_launcher": "srun",
            },
            resource_limits=ResourceLimits(
                max_nodes=256,
                max_gpus_per_node=8,
                max_walltime_minutes=720,
                allowed_queues=["batch", "debug", "regular"],
            ),
            capabilities=frozenset({"status", "account", "compute", "filesystem", "task"}),
        )

        perlmutter_app = create_mock_iri_app("nersc-perlmutter", "perlmutter", require_auth=False)
        frontier_app = create_mock_iri_app("olcf-frontier-sim", "frontier", require_auth=False)

        clients: dict[str, SiteClient] = {
            "nersc-perlmutter": IRISiteClient(
                perlmutter_profile,
                client=TestClient(perlmutter_app),
                retry_backoff_seconds=0.0,
            ),
            "olcf-frontier-sim": IRISiteClient(
                frontier_profile,
                client=TestClient(frontier_app),
                retry_backoff_seconds=0.0,
            ),
        }
        return cls([perlmutter_profile, frontier_profile], clients=clients)


def collect_site_summaries(
    registry: SiteRegistry,
    *,
    include_status: bool = True,
    repo: Optional[CatalogRepository] = None,
) -> list[SiteSummary]:
    """Collect SiteSummary snapshots across all registered sites, isolating per-site failures."""
    active_counts: dict[str, int] = {}
    if repo is not None and hasattr(repo, "list_operations"):
        for op in repo.list_operations(limit=1000):
            if op.state in ACTIVE_JOB_STATES:
                active_counts[op.site_id] = active_counts.get(op.site_id, 0) + 1

    summaries: list[SiteSummary] = []
    for profile in registry.list_profiles():
        errors: list[str] = []
        status: Optional[ResourceStatus] = None
        allocations: list[AllocationSnapshot] = []
        client: Optional[SiteClient] = None
        try:
            client = registry.get_client(profile.site_id)
        except Exception as exc:  # noqa: BLE001 - isolate per-site client init errors cleanly
            errors.append(scrub_secrets(str(exc)))

        if client is not None and include_status:
            try:
                status = client.get_resource_status()
            except Exception as exc:  # noqa: BLE001 - isolate per-site probe errors cleanly
                errors.append(scrub_secrets(str(exc)))
        if status is None:
            status = ResourceStatus(
                site_id=profile.site_id,
                resource_id=profile.default_resource_id,
                state="unknown",
                incidents=[],
                observed_at=datetime.now(timezone.utc),
            )

        if client is not None:
            try:
                allocations = client.get_allocations()
            except Exception as exc:  # noqa: BLE001 - isolate per-site probe errors cleanly
                errors.append(scrub_secrets(str(exc)))

        summaries.append(
            SiteSummary(
                profile=profile,
                status=status,
                allocations=allocations,
                active_operations=active_counts.get(profile.site_id, 0),
                error="; ".join(errors) if errors else None,
            )
        )
    return summaries
