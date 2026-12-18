"""FastAPI Workbench API and built SPA static host (Slice 0)."""

from __future__ import annotations

from pathlib import Path
from typing import Any, Optional

from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, ConfigDict

from .catalog import CatalogRepository
from .site import SiteRegistry, SiteSummary, collect_site_summaries


class HealthResponse(BaseModel):
    """Liveness response for the CFO Workbench server."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    status: str
    backend: str
    site_count: int


class SitesResponse(BaseModel):
    """List of facility site summaries returned by GET /api/v1/sites."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    sites: list[SiteSummary]


def create_workbench_app(
    repo: CatalogRepository,
    registry: SiteRegistry,
    *,
    static_dir: Optional[Path] = None,
) -> FastAPI:
    """Create the single-port FastAPI app serving REST APIs and optional built SPA."""
    app = FastAPI(title="CFO Workbench API", version="0.1.0")

    @app.get("/api/v1/health", response_model=HealthResponse)
    def get_health() -> dict[str, Any]:
        return HealthResponse(
            status="ok",
            backend=getattr(repo, "backend_name", type(repo).__name__),
            site_count=len(registry.list_profiles()),
        ).model_dump(mode="json")

    @app.get("/api/v1/sites", response_model=SitesResponse)
    def get_sites() -> dict[str, Any]:
        summaries = collect_site_summaries(registry, include_status=True)
        return SitesResponse(sites=summaries).model_dump(mode="json")

    if static_dir is not None and static_dir.is_dir():
        resolved_root = static_dir.resolve()
        assets_dir = resolved_root / "assets"
        index_html = resolved_root / "index.html"

        if assets_dir.is_dir():
            app.mount("/assets", StaticFiles(directory=assets_dir), name="workbench-assets")

        @app.get("/", include_in_schema=False)
        def serve_root() -> FileResponse:
            if not index_html.is_file():
                raise HTTPException(status_code=404, detail="Workbench index.html not found")
            return FileResponse(index_html, media_type="text/html")

        @app.get("/{full_path:path}", include_in_schema=False)
        def serve_spa(full_path: str) -> FileResponse:
            if full_path == "api" or full_path.startswith("api/"):
                raise HTTPException(status_code=404, detail="Not Found")

            candidate = (resolved_root / full_path).resolve()
            if candidate.is_relative_to(resolved_root) and candidate.is_file():
                return FileResponse(candidate)

            if index_html.is_file():
                return FileResponse(index_html, media_type="text/html")
            raise HTTPException(status_code=404, detail="Workbench index.html not found")

    return app
