"""Pure IRI Facility API v2 route resolution, payload mapping, and schema scrubbing."""

from __future__ import annotations

import re
from datetime import datetime, timezone
from typing import TYPE_CHECKING, Any, Optional
from urllib.parse import quote

if TYPE_CHECKING:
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


def _optional_float(value: Any) -> Optional[float]:
    if value is None or isinstance(value, bool):
        return None
    try:
        return float(value)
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
