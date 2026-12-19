"""FastAPI Workbench API and built SPA static host."""

from __future__ import annotations

import hmac
import os
from pathlib import Path
from typing import Annotated, Any, Literal, Optional

from fastapi import FastAPI, Header, HTTPException
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, ConfigDict, Field, field_validator

from ..backends.base import DatabaseBackend
from .catalog import (
    CatalogRepository,
    DatasetRecord,
    DefaultsRecord,
    EventRecord,
    LogEntryRecord,
    OperationRecord,
)
from .cosmon_bridge import project_cosmon_ensembles
from .exceptions import (
    CFOError,
    CatalogConflictError,
    CompatibilityMismatchError,
    IdempotencyConflictError,
    SubmitGuardrailError,
)
from .jobs import JobPlan, JobState
from .optimizer import OptimizationEngine
from .orchestrator import JobOrchestrator
from .packs import USQCDBenchmarkPack
from .site import SiteRegistry, SiteSummary, collect_site_summaries
from .storage import (
    StorageStagingService,
    collect_dataset_publish_context,
    collect_registry_storage_roots,
)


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


class DatasetsResponse(BaseModel):
    """List of CFO and optional CoSMoN bridge datasets returned by GET /api/v1/datasets."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    datasets: list[DatasetRecord]


class OperationsResponse(BaseModel):
    """List of cross-facility job operations returned by GET /api/v1/operations."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    operations: list[OperationRecord]


class PlanJobRequest(BaseModel):
    """Dry-run job planning payload for POST /api/v1/jobs/plan."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    pack_name: str = Field(..., min_length=1)
    site_id: str = Field(..., min_length=1)
    params: dict[str, Any] = Field(default_factory=dict)
    dataset_id: Optional[str] = None
    build_id: Optional[str] = None


class PlanJobResponse(BaseModel):
    """Dry-run plan and persisted PLANNED operation returned by POST /api/v1/jobs/plan."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    plan: JobPlan
    operation: OperationRecord


class SubmitJobRequest(BaseModel):
    """Guarded job submission payload for POST /api/v1/jobs/submit."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    plan_id: str = Field(..., min_length=1)
    confirm: bool = False


class OperationResponse(BaseModel):
    """Single operation response returned by submit and sync endpoints."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    operation: OperationRecord


class IngestEventRecord(EventRecord):
    """Event payload for HTTPS ingest requiring a caller-supplied non-empty event_id."""

    event_id: str = Field(..., min_length=1)

    @field_validator("event_id")
    @classmethod
    def _require_non_blank_event_id(cls, value: str) -> str:
        cleaned = value.strip()
        if not cleaned:
            raise ValueError("event_id must be a non-empty string for idempotent ingest.")
        return cleaned


class IngestEventsRequest(BaseModel):
    """Batch event payload for POST /api/v1/ingest/events."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    events: list[IngestEventRecord]


class IngestEventsResponse(BaseModel):
    """Deduplicated ingest summary returned by POST /api/v1/ingest/events."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    ingested: int = Field(..., ge=0)
    duplicates: int = Field(..., ge=0)


class BenchmarksResponse(BaseModel):
    """Benchmark comparison response returned by GET /api/v1/benchmarks."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    benchmarks: list[dict[str, Any]]


class DiagnoseLogsRequest(BaseModel):
    """Log diagnosis and historical matching payload for POST /api/v1/logs/diagnose."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    operation_id: Optional[str] = None
    query: Optional[str] = None
    error_class: Optional[str] = None
    limit: int = Field(default=5, ge=1, le=100)


class DiagnoseLogsResponse(BaseModel):
    """Diagnosis, historical matches, and suggested patch returned by POST /api/v1/logs/diagnose."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    diagnosis: Optional[LogEntryRecord] = None
    historical_matches: list[LogEntryRecord] = Field(default_factory=list)
    suggested_patch: dict[str, Any] = Field(default_factory=dict)


class ProposeOptimizationRequest(BaseModel):
    """Optimization proposal payload for POST /api/v1/optimize/propose."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    scope_key: str = Field(..., min_length=1)
    site_id: str = Field(..., min_length=1)
    pack_name: str = Field(..., min_length=1)
    candidate_params: dict[str, Any]
    rationale: str = ""
    base_operation_id: Optional[str] = None


class ProposeOptimizationResponse(BaseModel):
    """Parameter diff and persisted PLANNED retry plan returned by POST /api/v1/optimize/propose."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    diff: dict[str, Any]
    plan: JobPlan
    operation: OperationRecord
    rollback_version: Optional[int] = None


class PromoteDefaultsRequest(BaseModel):
    """Run-bound defaults promotion payload for POST /api/v1/defaults/promote."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    scope_key: str = Field(..., min_length=1)
    operation_id: str = Field(..., min_length=1)
    benchmark_id: str = Field(..., min_length=1)
    rationale: str = ""


class PromoteDefaultsResponse(BaseModel):
    """Promoted DefaultsRecord returned by POST /api/v1/defaults/promote."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    defaults: DefaultsRecord


class EventsResponse(BaseModel):
    """Activity and telemetry events returned by GET /api/v1/events."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    events: list[EventRecord]


class PublishPreviewResponse(BaseModel):
    """Side-by-side private collaboration summary and redacted AmSC/ILDG 2.0 public bundle."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    private_summary: dict[str, Any]
    public_bundle: dict[str, Any]
    redacted_fields: list[str]
    ready_to_publish: bool


def _merge_datasets(
    repo: CatalogRepository,
    *,
    workspace: Optional[str],
    site_id: Optional[str],
    include_cosmon: bool,
    cosmon_backend: Optional[DatabaseBackend],
) -> list[DatasetRecord]:
    stored = repo.list_datasets(workspace=workspace, site_id=site_id)
    if not include_cosmon or cosmon_backend is None:
        return stored

    by_id: dict[str, DatasetRecord] = {ds.dataset_id: ds for ds in stored}
    for projected in project_cosmon_ensembles(cosmon_backend):
        if workspace is not None and projected.workspace != workspace:
            continue
        if site_id is not None and not any(loc.site_id == site_id for loc in projected.locations):
            continue
        by_id.setdefault(projected.dataset_id, projected)

    merged = list(by_id.values())
    merged.sort(key=lambda ds: (ds.updated_at, ds.dataset_id), reverse=True)
    return merged


def create_workbench_app(
    repo: CatalogRepository,
    registry: SiteRegistry,
    *,
    static_dir: Optional[Path] = None,
    orchestrator: Optional[JobOrchestrator] = None,
    cosmon_backend: Optional[DatabaseBackend] = None,
    ingest_token_env: str = "CFO_INGEST_TOKEN",
) -> FastAPI:
    """Create the single-port FastAPI app serving REST APIs and optional built SPA."""
    app = FastAPI(title="CFO Workbench API", version="0.1.0")
    active_orchestrator = orchestrator or JobOrchestrator(
        repo,
        registry,
        StorageStagingService(),
        [USQCDBenchmarkPack()],
    )
    log_diagnosis = active_orchestrator.log_diagnosis
    optimizer = OptimizationEngine(repo, active_orchestrator, log_diagnosis)

    @app.get("/api/v1/health", response_model=HealthResponse)
    def get_health() -> dict[str, Any]:
        return HealthResponse(
            status="ok",
            backend=getattr(repo, "backend_name", type(repo).__name__),
            site_count=len(registry.list_profiles()),
        ).model_dump(mode="json")

    @app.get("/api/v1/sites", response_model=SitesResponse)
    def get_sites() -> dict[str, Any]:
        summaries = collect_site_summaries(registry, include_status=True, repo=repo)
        return SitesResponse(sites=summaries).model_dump(mode="json")

    @app.get("/api/v1/datasets", response_model=DatasetsResponse)
    def get_datasets(
        workspace: Optional[str] = None,
        site_id: Optional[str] = None,
        include_cosmon: bool = True,
    ) -> dict[str, Any]:
        datasets = _merge_datasets(
            repo,
            workspace=workspace,
            site_id=site_id,
            include_cosmon=include_cosmon,
            cosmon_backend=cosmon_backend,
        )
        return DatasetsResponse(datasets=datasets).model_dump(mode="json")

    @app.get("/api/v1/operations", response_model=OperationsResponse)
    def get_operations(
        site_id: Optional[str] = None,
        state: Optional[JobState] = None,
        dataset_id: Optional[str] = None,
    ) -> dict[str, Any]:
        operations = repo.list_operations(
            site_id=site_id,
            state=state,
            dataset_id=dataset_id,
        )
        return OperationsResponse(operations=operations).model_dump(mode="json")

    @app.post("/api/v1/jobs/plan", response_model=PlanJobResponse)
    def plan_job(body: PlanJobRequest) -> dict[str, Any]:
        try:
            job_plan = active_orchestrator.plan(
                body.pack_name,
                body.site_id,
                body.params,
                dataset_id=body.dataset_id,
                build_id=body.build_id,
            )
        except (CompatibilityMismatchError, CatalogConflictError) as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        except CFOError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

        operation = repo.get_operation(job_plan.operation_id)
        if operation is None:
            raise HTTPException(status_code=500, detail="Planned operation missing after persist.")
        return PlanJobResponse(plan=job_plan, operation=operation).model_dump(mode="json")

    @app.post("/api/v1/jobs/submit", response_model=OperationResponse)
    def submit_job(body: SubmitJobRequest) -> dict[str, Any]:
        if body.confirm is not True:
            raise HTTPException(
                status_code=400,
                detail="Job submission requires explicit confirm=true.",
            )
        try:
            operation = active_orchestrator.submit(body.plan_id, allow_submit=True)
        except SubmitGuardrailError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        except CatalogConflictError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        except IdempotencyConflictError as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc
        except CFOError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

        return OperationResponse(operation=operation).model_dump(mode="json")

    @app.post("/api/v1/jobs/{operation_id}/sync", response_model=OperationResponse)
    def sync_job(operation_id: str) -> dict[str, Any]:
        existing = repo.get_operation(operation_id)
        if existing is None:
            raise HTTPException(status_code=404, detail=f"Unknown operation_id: {operation_id!r}")
        try:
            operation = active_orchestrator.sync_status(operation_id)
        except CFOError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        return OperationResponse(operation=operation).model_dump(mode="json")

    @app.post("/api/v1/ingest/events", response_model=IngestEventsResponse)
    def ingest_events(
        body: IngestEventsRequest,
        authorization: Annotated[Optional[str], Header()] = None,
    ) -> dict[str, Any]:
        expected_token = os.getenv(ingest_token_env, "").strip()
        if not expected_token or not authorization or not authorization.startswith("Bearer "):
            raise HTTPException(status_code=401, detail="Missing or invalid bearer token.")
        provided_token = authorization.removeprefix("Bearer ").strip()
        if not hmac.compare_digest(provided_token, expected_token):
            raise HTTPException(status_code=401, detail="Missing or invalid bearer token.")

        ingested = repo.ingest_events(body.events)
        duplicates = len(body.events) - ingested
        return IngestEventsResponse(ingested=ingested, duplicates=duplicates).model_dump(mode="json")

    @app.get("/api/v1/benchmarks", response_model=BenchmarksResponse)
    def get_benchmarks(
        code_name: Optional[str] = None,
        site_id: Optional[str] = None,
        limit: int = 20,
    ) -> dict[str, Any]:
        rows = optimizer.compare_benchmarks(
            code_name=code_name,
            site_ids=[site_id] if site_id else None,
            limit=limit,
        )
        return BenchmarksResponse(benchmarks=rows).model_dump(mode="json")

    @app.post("/api/v1/logs/diagnose", response_model=DiagnoseLogsResponse)
    def diagnose_logs(body: DiagnoseLogsRequest) -> dict[str, Any]:
        if body.operation_id is not None and repo.get_operation(body.operation_id) is None:
            raise HTTPException(
                status_code=404,
                detail=f"Unknown operation_id: {body.operation_id!r}",
            )
        try:
            result = log_diagnosis.diagnose(
                operation_id=body.operation_id,
                query=body.query,
                error_class=body.error_class,
                limit=body.limit,
            )
        except CFOError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        return DiagnoseLogsResponse(
            diagnosis=result["diagnosis"],
            historical_matches=result["historical_matches"],
            suggested_patch=result["suggested_patch"],
        ).model_dump(mode="json")

    @app.post("/api/v1/optimize/propose", response_model=ProposeOptimizationResponse)
    def propose_optimization(body: ProposeOptimizationRequest) -> dict[str, Any]:
        try:
            proposal = optimizer.propose_optimization(
                body.scope_key,
                body.site_id,
                body.pack_name,
                body.candidate_params,
                body.rationale,
                base_operation_id=body.base_operation_id,
            )
        except (CompatibilityMismatchError, CatalogConflictError) as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        except CFOError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

        if proposal["operation"] is None:
            raise HTTPException(status_code=500, detail="Proposed operation missing after persist.")
        return ProposeOptimizationResponse(
            diff=proposal["diff"],
            plan=proposal["plan"],
            operation=proposal["operation"],
            rollback_version=proposal["rollback_version"],
        ).model_dump(mode="json")

    @app.post("/api/v1/defaults/promote", response_model=PromoteDefaultsResponse)
    def promote_defaults(body: PromoteDefaultsRequest) -> dict[str, Any]:
        try:
            promoted = optimizer.promote_defaults(
                body.scope_key,
                body.operation_id,
                body.benchmark_id,
                body.rationale,
            )
        except CatalogConflictError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        except CFOError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        return PromoteDefaultsResponse(defaults=promoted).model_dump(mode="json")

    @app.get("/api/v1/datasets/{dataset_id}/publish-preview", response_model=PublishPreviewResponse)
    def get_publish_preview(dataset_id: str) -> dict[str, Any]:
        context = collect_dataset_publish_context(
            repo,
            registry,
            dataset_id,
            cosmon_backend=cosmon_backend,
        )
        if context is None:
            raise HTTPException(status_code=404, detail=f"Unknown dataset_id: {dataset_id!r}")
        dataset, operations, benchmarks, builds = context
        preview = StorageStagingService().build_amsc_publish_preview(
            dataset,
            operations,
            benchmarks,
            builds=builds,
            storage_roots=collect_registry_storage_roots(registry),
        )
        return PublishPreviewResponse(**preview).model_dump(mode="json")

    @app.get("/api/v1/events", response_model=EventsResponse)
    def get_events(
        source: Optional[Literal["spool", "mcp"]] = None,
        operation_id: Optional[str] = None,
        limit: int = 50,
    ) -> dict[str, Any]:
        events = repo.list_events(source=source, operation_id=operation_id, limit=limit)
        return EventsResponse(events=events).model_dump(mode="json")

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
