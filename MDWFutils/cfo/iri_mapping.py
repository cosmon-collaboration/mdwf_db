"""Pure IRI Facility API v2 route resolution, payload mapping, and schema scrubbing."""

from __future__ import annotations

import re
from datetime import datetime, timezone
from typing import TYPE_CHECKING, Any, Optional
from urllib.parse import quote

from .exceptions import IRIRequestError

if TYPE_CHECKING:
    from .jobs import CanonicalJobSpec, JobHandle, JobState, JobStatusSnapshot
    from .site import AllocationSnapshot, ResourceStatus

_CANONICAL_ROUTES: dict[str, tuple[str, str, tuple[str, ...]]] = {
    "status_resources": ("GET", "/api/v2/status/resources", ()),
    "status_resource": ("GET", "/api/v2/status/resources/{resource_id}", ("resource_id",)),
    "status_incidents": ("GET", "/api/v2/status/incidents", ()),
    "status_events": ("GET", "/api/v2/status/events", ()),
    "account_whoami": ("GET", "/api/v2/account/whoami", ()),
    "account_projects": ("GET", "/api/v2/account/projects", ()),
    "account_allocations": (
        "GET",
        "/api/v2/account/projects/{project_id}/project_allocations",
        ("project_id",),
    ),
    "compute_submit": ("POST", "/api/v2/compute/job/{resource_id}", ("resource_id",)),
    "compute_status": (
        "GET",
        "/api/v2/compute/status/{resource_id}/{job_id}",
        ("resource_id", "job_id"),
    ),
    "compute_status_batch": ("POST", "/api/v2/compute/status/{resource_id}", ("resource_id",)),
    "compute_cancel": (
        "DELETE",
        "/api/v2/compute/cancel/{resource_id}/{job_id}",
        ("resource_id", "job_id"),
    ),
    "filesystem_upload": ("POST", "/api/v2/filesystem/upload/{resource_id}", ("resource_id",)),
    "filesystem_tail": ("POST", "/api/v2/filesystem/tail/{resource_id}", ("resource_id",)),
    "filesystem_ls": ("POST", "/api/v2/filesystem/ls/{resource_id}", ("resource_id",)),
    "filesystem_stat": ("POST", "/api/v2/filesystem/stat/{resource_id}", ("resource_id",)),
    "filesystem_download": ("POST", "/api/v2/filesystem/download/{resource_id}", ("resource_id",)),
    "task_status": ("GET", "/api/v2/task/{task_id}", ("task_id",)),
}

_HAL_RELS: dict[str, tuple[str, ...]] = {
    "status_resources": (
        "iri:status-resources",
        "https://iri.science/rels/status-resources",
        "status_resources",
        "resources",
    ),
    "status_resource": (
        "iri:status-resource",
        "https://iri.science/rels/status-resource",
        "status_resource",
        "self",
    ),
    "status_incidents": (
        "iri:status-incidents",
        "https://iri.science/rels/status-incidents",
        "status_incidents",
        "incidents",
    ),
    "status_events": (
        "iri:status-events",
        "https://iri.science/rels/status-events",
        "status_events",
        "events",
    ),
    "account_whoami": (
        "iri:whoami",
        "https://iri.science/rels/whoami",
        "account_whoami",
        "whoami",
    ),
    "account_projects": (
        "iri:projects",
        "https://iri.science/rels/projects",
        "account_projects",
        "projects",
    ),
    "account_allocations": (
        "iri:project-allocations",
        "https://iri.science/rels/project-allocations",
        "iri:allocations",
        "https://iri.science/rels/allocations",
        "account_allocations",
        "project_allocations",
        "allocations",
    ),
    "compute_submit": (
        "iri:submit-job",
        "https://iri.science/rels/submit-job",
        "compute_submit",
    ),
    "compute_status": (
        "iri:job-status",
        "https://iri.science/rels/job-status",
        "compute_status",
    ),
    "compute_status_batch": (
        "iri:job-status-batch",
        "https://iri.science/rels/job-status-batch",
        "compute_status_batch",
    ),
    "compute_cancel": (
        "iri:cancel-job",
        "https://iri.science/rels/cancel-job",
        "compute_cancel",
    ),
    "filesystem_upload": (
        "iri:upload-file",
        "https://iri.science/rels/upload-file",
        "filesystem_upload",
    ),
    "filesystem_tail": (
        "iri:read-file-tail",
        "https://iri.science/rels/read-file-tail",
        "filesystem_tail",
    ),
    "filesystem_ls": (
        "iri:list-dir",
        "https://iri.science/rels/list-dir",
        "filesystem_ls",
    ),
    "filesystem_stat": (
        "iri:stat-file",
        "https://iri.science/rels/stat-file",
        "filesystem_stat",
    ),
    "filesystem_download": (
        "iri:download-file",
        "https://iri.science/rels/download-file",
        "filesystem_download",
    ),
    "task_status": (
        "iri:task",
        "https://iri.science/rels/task",
        "task_status",
    ),
}

_STATE_MAP: dict[str, str] = {
    "up": "up",
    "available": "up",
    "online": "up",
    "operational": "up",
    "active": "up",
    "degraded": "degraded",
    "partial": "degraded",
    "maintenance": "degraded",
    "down": "down",
    "unavailable": "down",
    "offline": "down",
    "outage": "down",
}

_JOB_STATE_MAP: dict[str, str] = {
    "planned": "PLANNED",
    "new": "PENDING",
    "pending": "PENDING",
    "pd": "PENDING",
    "submitted": "QUEUED",
    "queued": "QUEUED",
    "q": "QUEUED",
    "configuring": "QUEUED",
    "held": "QUEUED",
    "running": "RUNNING",
    "r": "RUNNING",
    "active": "RUNNING",
    "completing": "COMPLETING",
    "cg": "COMPLETING",
    "completed": "COMPLETED",
    "cd": "COMPLETED",
    "done": "COMPLETED",
    "succeeded": "COMPLETED",
    "success": "COMPLETED",
    "failed": "FAILED",
    "f": "FAILED",
    "error": "FAILED",
    "node_fail": "FAILED",
    "boot_fail": "FAILED",
    "cancelled": "CANCELLED",
    "canceled": "CANCELLED",
    "ca": "CANCELLED",
    "timeout": "TIMEOUT",
    "timed_out": "TIMEOUT",
    "to": "TIMEOUT",
}

_OPTIONAL_QUERY_RE = re.compile(r"\{\?[^}]+\}")
_TEMPLATE_VAR_RE = re.compile(r"\{([A-Za-z_][A-Za-z0-9_]*)\}")


def _expand_uri_template(template: str, params: dict[str, Any]) -> str:
    cleaned = _OPTIONAL_QUERY_RE.sub("", template)

    def _replace(match: re.Match[str]) -> str:
        key = match.group(1)
        if key not in params or params[key] is None:
            raise ValueError(f"Missing required route parameter {key!r} for template {template!r}")
        return quote(str(params[key]), safe="")

    return _TEMPLATE_VAR_RE.sub(_replace, cleaned)


def route_for(
    operation: str,
    *,
    links: Optional[dict[str, Any]] = None,
    **params: Any,
) -> tuple[str, str]:
    """Resolve an IRI v2 (method, path) pair, honoring HAL _links when present."""
    if operation not in _CANONICAL_ROUTES:
        raise ValueError(f"Unknown IRI v2 operation: {operation!r}")

    method, canonical_template, required_params = _CANONICAL_ROUTES[operation]
    for req in required_params:
        if req not in params or params[req] in (None, ""):
            raise ValueError(f"Missing required parameter {req!r} for operation {operation!r}")

    if links:
        source_links = links.get("_links") if isinstance(links.get("_links"), dict) else links
        for rel in _HAL_RELS.get(operation, ()):
            entry = source_links.get(rel)
            href: Optional[str] = None
            if isinstance(entry, dict) and entry.get("href"):
                href = str(entry["href"])
            elif isinstance(entry, str) and entry:
                href = entry
            if href:
                return method, _expand_uri_template(href, params)

    return method, _expand_uri_template(canonical_template, params)


def _parse_utc_datetime(value: Any) -> datetime:
    if isinstance(value, datetime):
        return value.astimezone(timezone.utc) if value.tzinfo else value.replace(tzinfo=timezone.utc)
    if isinstance(value, str) and value.strip():
        raw = value.strip()
        if raw.endswith("Z"):
            raw = raw[:-1] + "+00:00"
        try:
            parsed = datetime.fromisoformat(raw)
        except ValueError:
            return datetime.now(timezone.utc)
        return parsed.astimezone(timezone.utc) if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)
    return datetime.now(timezone.utc)


def _parse_optional_utc_datetime(value: Any) -> Optional[datetime]:
    if value is None:
        return None
    if isinstance(value, str) and not value.strip():
        return None
    return _parse_utc_datetime(value)


def _optional_float(value: Any) -> Optional[float]:
    if value is None or isinstance(value, bool):
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def _optional_int(value: Any) -> Optional[int]:
    if value is None or isinstance(value, bool):
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def parse_resource_status(
    site_id: str,
    resource_id: str,
    payload: dict[str, Any],
) -> ResourceStatus:
    """Translate an IRI v2 status resource payload into a ResourceStatus model."""
    from .site import ResourceStatus

    record = payload
    if isinstance(payload.get("resources"), list) and "state" not in payload and "status" not in payload:
        resources = payload["resources"]
        matched = next(
            (
                item
                for item in resources
                if isinstance(item, dict)
                and str(item.get("resource_id") or item.get("id") or "") == resource_id
            ),
            resources[0] if resources and isinstance(resources[0], dict) else {},
        )
        record = matched

    raw_state = str(
        record.get("state")
        or record.get("status")
        or record.get("current_status")
        or "unknown"
    ).strip().lower()
    normalized_state = _STATE_MAP.get(raw_state, "unknown")

    raw_incidents = record.get("incidents") or record.get("active_incidents") or []
    incidents: list[str] = []
    if isinstance(raw_incidents, list):
        for item in raw_incidents:
            if isinstance(item, str) and item.strip():
                incidents.append(item.strip())
            elif isinstance(item, dict):
                desc = item.get("title") or item.get("summary") or item.get("message") or item.get("id")
                if desc:
                    incidents.append(str(desc))

    resolved_resource_id = str(record.get("resource_id") or record.get("id") or resource_id)
    observed_at = _parse_utc_datetime(
        record.get("observed_at") or record.get("last_updated") or record.get("updated_at")
    )

    return ResourceStatus(
        site_id=site_id,
        resource_id=resolved_resource_id,
        state=normalized_state,  # type: ignore[arg-type]
        incidents=incidents,
        observed_at=observed_at,
    )


def extract_project_entries(payload: Any) -> list[tuple[str, Optional[dict[str, Any]]]]:
    """Extract (project_id, optional _links) pairs from an IRI v2 projects payload."""
    project_items: list[dict[str, Any]] = []
    if isinstance(payload, list):
        project_items = [item for item in payload if isinstance(item, dict)]
    elif isinstance(payload, dict):
        raw_list = (
            payload.get("projects")
            or payload.get("items")
            or payload.get("results")
            or []
        )
        if isinstance(raw_list, list):
            project_items = [item for item in raw_list if isinstance(item, dict)]

    entries: list[tuple[str, Optional[dict[str, Any]]]] = []
    for proj in project_items:
        pid = proj.get("project_id") or proj.get("id") or proj.get("name")
        if not pid:
            continue
        proj_links = proj.get("_links") if isinstance(proj.get("_links"), dict) else None
        entries.append((str(pid), proj_links))
    return entries


def parse_allocations(site_id: str, payload: Any) -> list[AllocationSnapshot]:
    """Translate an IRI v2 allocations payload into AllocationSnapshot models."""
    from .site import AllocationSnapshot

    items: list[dict[str, Any]] = []
    if isinstance(payload, list):
        items = [item for item in payload if isinstance(item, dict)]
    elif isinstance(payload, dict):
        for key in ("allocations", "project_allocations", "items", "results"):
            nested = payload.get(key)
            if isinstance(nested, list):
                items = [item for item in nested if isinstance(item, dict)]
                break
        else:
            if any(k in payload for k in ("project_id", "project", "account", "allocated_hours", "allocation")):
                items = [payload]

    snapshots: list[AllocationSnapshot] = []
    for item in items:
        project_id = str(
            item.get("project_id")
            or item.get("project")
            or item.get("account")
            or item.get("name")
            or "unknown"
        )
        allocated = _optional_float(
            item.get("allocated_hours")
            if item.get("allocated_hours") is not None
            else item.get("hours_allocated", item.get("allocation", item.get("allocated")))
        )
        used = _optional_float(
            item.get("used_hours")
            if item.get("used_hours") is not None
            else item.get("hours_used", item.get("usage", item.get("used")))
        )
        balance = _optional_float(
            item.get("balance_hours")
            if item.get("balance_hours") is not None
            else item.get("remaining_hours", item.get("balance", item.get("remaining")))
        )
        if balance is None and allocated is not None and used is not None:
            balance = max(0.0, allocated - used)

        unit = str(item.get("unit") or item.get("units") or "gpu_node_hours")
        observed_at = _parse_utc_datetime(
            item.get("observed_at") or item.get("updated_at") or item.get("last_updated")
        )
        snapshots.append(
            AllocationSnapshot(
                site_id=site_id,
                project_id=project_id,
                balance_hours=balance,
                allocated_hours=allocated,
                used_hours=used,
                unit=unit,
                observed_at=observed_at,
            )
        )
    return snapshots


def build_iri_job_payload(spec: CanonicalJobSpec) -> dict[str, Any]:
    """Translate a scheduler-agnostic CanonicalJobSpec into an IRI v2 JobSpec payload."""
    attributes: dict[str, Any] = {
        "node_count": spec.resources.nodes,
        "gpus_per_node": spec.resources.gpus_per_node,
        "cpus_per_task": spec.resources.cpus_per_task,
        "duration": spec.resources.walltime_minutes * 60,
        "walltime_minutes": spec.resources.walltime_minutes,
        "queue_name": spec.resources.queue_or_qos,
        "account": spec.resources.account,
    }
    if spec.resources.constraint:
        attributes["constraint"] = spec.resources.constraint

    metadata: dict[str, Any] = {
        "pack_name": spec.pack_name,
        "job_kind": spec.job_kind,
        "site_id": spec.site_id,
        "spool_dir": spec.spool_dir,
        **spec.metadata,
    }
    if spec.dataset_id:
        metadata["dataset_id"] = spec.dataset_id
    if spec.build_id:
        metadata["build_id"] = spec.build_id

    return {
        "executable": spec.executable,
        "arguments": list(spec.arguments),
        "directory": spec.working_dir,
        "environment": dict(spec.environment),
        "stdout_path": spec.stdout_path,
        "stderr_path": spec.stderr_path,
        "attributes": attributes,
        "metadata": metadata,
    }


def normalize_job_state(raw_state: Any) -> JobState:
    """Normalize facility-specific or scheduler-specific job states into JobState."""
    from .jobs import JobState

    if isinstance(raw_state, JobState):
        return raw_state
    key = str(raw_state or "").strip().lower()
    mapped = _JOB_STATE_MAP.get(key)
    if mapped is None:
        return JobState.UNKNOWN
    return JobState(mapped)


def parse_job_handle(
    site_id: str,
    resource_id: str,
    operation_id: str,
    idempotency_key: str,
    payload: dict[str, Any],
) -> JobHandle:
    """Translate an IRI v2 compute submission response into a JobHandle."""
    from .jobs import JobHandle

    raw_job_id = payload.get("id") or payload.get("job_id") or payload.get("facility_job_id")
    if not raw_job_id or not str(raw_job_id).strip():
        raise IRIRequestError(
            f"IRI v2 compute submit response for {site_id!r}/{resource_id!r} missing job id."
        )
    submitted_at = _parse_utc_datetime(
        payload.get("submitted_at") or payload.get("created_at") or payload.get("timestamp")
    )
    resolved_resource = str(payload.get("resource_id") or resource_id)
    return JobHandle(
        operation_id=operation_id,
        site_id=site_id,
        resource_id=resolved_resource,
        facility_job_id=str(raw_job_id).strip(),
        idempotency_key=idempotency_key,
        submitted_at=submitted_at,
    )


def parse_job_status(handle: JobHandle, payload: dict[str, Any]) -> JobStatusSnapshot:
    """Translate an IRI v2 compute status response into a JobStatusSnapshot."""
    from .jobs import JobStatusSnapshot

    status_block = payload.get("status") if isinstance(payload.get("status"), dict) else payload
    raw_state = (
        status_block.get("state")
        or status_block.get("status")
        or status_block.get("native_state")
        or payload.get("state")
        or "UNKNOWN"
    )
    native_state = str(raw_state).strip() or "UNKNOWN"
    normalized_state = normalize_job_state(native_state)

    exit_code = _optional_int(
        status_block.get("exit_code")
        if status_block.get("exit_code") is not None
        else payload.get("exit_code")
    )
    started_at = _parse_optional_utc_datetime(
        status_block.get("started_at") or payload.get("started_at")
    )
    ended_at = _parse_optional_utc_datetime(
        status_block.get("ended_at")
        or status_block.get("finished_at")
        or payload.get("ended_at")
    )

    return JobStatusSnapshot(
        handle=handle,
        state=normalized_state,
        exit_code=exit_code,
        native_state=native_state,
        started_at=started_at,
        ended_at=ended_at,
        raw_payload=dict(payload),
    )


def scrub_schema_skeleton(payload: Any) -> Any:
    """Replace every leaf value with its primitive type name so no secrets or IDs leak."""
    if isinstance(payload, dict):
        return {str(key): scrub_schema_skeleton(value) for key, value in payload.items()}
    if isinstance(payload, (list, tuple)):
        if not payload:
            return []
        return [scrub_schema_skeleton(payload[0])]
    if payload is None:
        return "null"
    if isinstance(payload, bool):
        return "bool"
    if isinstance(payload, int):
        return "int"
    if isinstance(payload, float):
        return "float"
    if isinstance(payload, str):
        return "str"
    return type(payload).__name__
