"""In-repo mock DOE IRI Facility API v2 FastAPI server (Slice 0: status + account)."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Optional

from fastapi import Depends, FastAPI, Header, HTTPException


def _default_site_data(site_id: str, resource_id: str) -> dict[str, Any]:
    if "frontier" in site_id.lower() or "frontier" in resource_id.lower():
        return {
            "facility": "OLCF",
            "resource_name": "OLCF Frontier",
            "projects": [
                {
                    "project_id": "lgt104",
                    "name": "USQCD Lattice QCD (Frontier)",
                    "allocated_hours": 80000.0,
                    "used_hours": 18500.0,
                    "balance_hours": 61500.0,
                    "unit": "gpu_node_hours",
                }
            ],
        }
    return {
        "facility": "NERSC",
        "resource_name": "NERSC Perlmutter",
        "projects": [
            {
                "project_id": "m2986",
                "name": "CoSMoN Lattice QCD",
                "allocated_hours": 120000.0,
                "used_hours": 43250.0,
                "balance_hours": 76750.0,
                "unit": "gpu_node_hours",
            }
        ],
    }


def create_mock_iri_app(
    site_id: str,
    resource_id: str,
    *,
    require_auth: bool = False,
    expected_token: str = "mock-token",
    initial_state: str = "up",
    incidents: Optional[list[str]] = None,
) -> FastAPI:
    """Create a FastAPI ASGI app implementing Slice 0 IRI v2 status and account routes."""
    app = FastAPI(title=f"Mock IRI v2 ({site_id})", version="2.0.0-mock")
    seed = _default_site_data(site_id, resource_id)
    projects_by_id = {proj["project_id"]: proj for proj in seed["projects"]}
    active_incidents = list(incidents or [])

    def _verify_bearer(authorization: Optional[str] = Header(default=None)) -> None:
        if not require_auth:
            return
        if not authorization or not authorization.startswith("Bearer "):
            raise HTTPException(status_code=401, detail="Missing bearer token")
        token = authorization.removeprefix("Bearer ").strip()
        if token != expected_token:
            raise HTTPException(status_code=401, detail="Invalid bearer token")

    def _resource_payload() -> dict[str, Any]:
        return {
            "id": resource_id,
            "resource_id": resource_id,
            "site_id": site_id,
            "name": seed["resource_name"],
            "facility": seed["facility"],
            "state": initial_state,
            "incidents": active_incidents,
            "observed_at": datetime.now(timezone.utc).isoformat(),
            "_links": {
                "self": {"href": f"/api/v2/status/resources/{resource_id}"},
                "iri:status-resources": {"href": "/api/v2/status/resources"},
                "iri:whoami": {"href": "/api/v2/account/whoami"},
                "iri:projects": {"href": "/api/v2/account/projects"},
            },
        }

    @app.get("/api/v2/status/resources")
    def list_resources() -> list[dict[str, Any]]:
        return [_resource_payload()]

    @app.get("/api/v2/status/resources/{target_resource_id}")
    def get_resource(target_resource_id: str) -> dict[str, Any]:
        if target_resource_id != resource_id:
            raise HTTPException(status_code=404, detail=f"Unknown resource: {target_resource_id}")
        return _resource_payload()

    @app.get("/api/v2/status/incidents")
    def list_incidents() -> list[dict[str, Any]]:
        return [{"title": msg} for msg in active_incidents]

    @app.get("/api/v2/status/events")
    def list_status_events() -> list[dict[str, Any]]:
        return []

    @app.get("/api/v2/account/whoami", dependencies=[Depends(_verify_bearer)])
    def whoami() -> dict[str, Any]:
        return {
            "username": "cosmon-service",
            "email": "cosmon-service@example.invalid",
            "site_id": site_id,
            "authenticated": True,
        }

    @app.get("/api/v2/account/projects", dependencies=[Depends(_verify_bearer)])
    def list_projects() -> list[dict[str, Any]]:
        result = []
        for pid, proj in projects_by_id.items():
            result.append(
                {
                    "id": pid,
                    "project_id": pid,
                    "name": proj["name"],
                    "_links": {
                        "iri:project-allocations": {
                            "href": f"/api/v2/account/projects/{pid}/project_allocations"
                        }
                    },
                }
            )
        return result

    @app.get(
        "/api/v2/account/projects/{project_id}/project_allocations",
        dependencies=[Depends(_verify_bearer)],
    )
    def get_project_allocations(project_id: str) -> list[dict[str, Any]]:
        proj = projects_by_id.get(project_id)
        if proj is None:
            raise HTTPException(status_code=404, detail=f"Unknown project: {project_id}")
        return [
            {
                "site_id": site_id,
                "project_id": project_id,
                "allocated_hours": proj["allocated_hours"],
                "used_hours": proj["used_hours"],
                "balance_hours": proj["balance_hours"],
                "unit": proj["unit"],
                "observed_at": datetime.now(timezone.utc).isoformat(),
            }
        ]

    return app
