"""First-class MCP server exposing CFO site, catalog, and job lifecycle tools."""

from __future__ import annotations

import os
from typing import Any, Optional

try:
    from mcp.server.fastmcp import FastMCP
except ImportError:  # mcp >= 2.0 renamed FastMCP to MCPServer
    from mcp.server.mcpserver import MCPServer as FastMCP

from ..backends.base import DatabaseBackend
from .catalog import CatalogRepository, DatasetRecord, EventRecord
from .cosmon_bridge import project_cosmon_ensembles
from .exceptions import CFOError, SubmitGuardrailError
from .log_diagnosis import extract_pack_params
from .optimizer import OptimizationEngine, canonical_scope_key
from .orchestrator import JobOrchestrator
from .packs import USQCDBenchmarkPack
from .site import SiteRegistry, collect_site_summaries
from .storage import (
    StorageStagingService,
    collect_dataset_publish_context,
    collect_registry_storage_roots,
)


def create_mcp_server(
    repo: CatalogRepository,
    registry: SiteRegistry,
    *,
    orchestrator: Optional[JobOrchestrator] = None,
    cosmon_backend: Optional[DatabaseBackend] = None,
) -> FastMCP:
    """Create the CFO MCP server and register Slice 0-3 tools."""
    server = FastMCP("cfo-workbench")
    active_orchestrator = orchestrator or JobOrchestrator(
        repo,
        registry,
        StorageStagingService(),
        [USQCDBenchmarkPack()],
    )
    log_diagnosis = active_orchestrator.log_diagnosis
    optimizer = OptimizationEngine(repo, active_orchestrator, log_diagnosis)

    @server.tool()
    def cfo_list_sites(include_status: bool = True) -> dict[str, Any]:
        """List registered DOE IRI v2 sites with live status and allocation snapshots."""
        summaries = collect_site_summaries(registry, include_status=include_status, repo=repo)
        sites_payload = [summary.model_dump(mode="json") for summary in summaries]
        repo.ingest_events(
            [
                EventRecord(
                    source="mcp",
                    event_type="tool_call",
                    site_id=None,
                    operation_id=None,
                    payload={
                        "tool": "cfo_list_sites",
                        "include_status": include_status,
                        "site_count": len(sites_payload),
                    },
                )
            ]
        )
        return {"sites": sites_payload}

    @server.tool()
    def cfo_query_catalog(
        workspace: Optional[str] = None,
        site_id: Optional[str] = None,
        include_cosmon: bool = True,
    ) -> dict[str, Any]:
        """Query CFO datasets (plus optional CoSMoN bridge), compatible builds, and operations."""
        stored_datasets = repo.list_datasets(workspace=workspace, site_id=site_id)
        by_id: dict[str, DatasetRecord] = {ds.dataset_id: ds for ds in stored_datasets}
        if include_cosmon and cosmon_backend is not None:
            for projected in project_cosmon_ensembles(cosmon_backend):
                if workspace is not None and projected.workspace != workspace:
                    continue
                if site_id is not None and not any(
                    loc.site_id == site_id for loc in projected.locations
                ):
                    continue
                by_id.setdefault(projected.dataset_id, projected)
        datasets = sorted(by_id.values(), key=lambda ds: (ds.updated_at, ds.dataset_id), reverse=True)

        if site_id is not None:
            builds = repo.find_compatible_builds(site_id)
        else:
            seen_builds: dict[str, Any] = {}
            for profile in registry.list_profiles():
                for build in repo.find_compatible_builds(profile.site_id):
                    seen_builds[build.build_id] = build
            builds = sorted(seen_builds.values(), key=lambda b: (b.created_at, b.build_id), reverse=True)

        operations = repo.list_operations(site_id=site_id)
        repo.ingest_events(
            [
                EventRecord(
                    source="mcp",
                    event_type="tool_call",
                    site_id=site_id,
                    operation_id=None,
                    payload={
                        "tool": "cfo_query_catalog",
                        "workspace": workspace,
                        "include_cosmon": include_cosmon,
                        "dataset_count": len(datasets),
                        "build_count": len(builds),
                        "operation_count": len(operations),
                    },
                )
            ]
        )
        return {
            "datasets": [ds.model_dump(mode="json") for ds in datasets],
            "builds": [b.model_dump(mode="json") for b in builds],
            "operations": [op.model_dump(mode="json") for op in operations],
        }

    @server.tool()
    def cfo_plan_job(
        pack_name: str,
        site_id: str,
        params: dict[str, Any],
        dataset_id: Optional[str] = None,
        build_id: Optional[str] = None,
    ) -> dict[str, Any]:
        """Render a dry-run JobPlan and persist OperationRecord(state='PLANNED')."""
        job_plan = active_orchestrator.plan(
            pack_name,
            site_id,
            params,
            dataset_id=dataset_id,
            build_id=build_id,
        )
        op = repo.get_operation(job_plan.operation_id)
        repo.ingest_events(
            [
                EventRecord(
                    source="mcp",
                    event_type="tool_call",
                    site_id=site_id,
                    operation_id=job_plan.operation_id,
                    payload={
                        "tool": "cfo_plan_job",
                        "pack_name": pack_name,
                        "plan_id": job_plan.plan_id,
                        "idempotency_key": job_plan.idempotency_key,
                    },
                )
            ]
        )
        return {
            "plan": job_plan.model_dump(mode="json"),
            "operation": op.model_dump(mode="json") if op is not None else None,
        }

    @server.tool()
    def cfo_submit_job(plan_id: str, confirm: bool = False) -> dict[str, Any]:
        """Submit an unclaimed PLANNED job when CFO_MCP_ALLOW_SUBMIT=1 and confirm=True."""
        if os.getenv("CFO_MCP_ALLOW_SUBMIT", "").strip() != "1":
            raise SubmitGuardrailError(
                "MCP job submission is disabled: set CFO_MCP_ALLOW_SUBMIT=1 to allow submission."
            )
        if confirm is not True:
            raise SubmitGuardrailError(
                "MCP job submission blocked: explicit confirm=True is required."
            )
        op = active_orchestrator.submit(plan_id, allow_submit=True)
        repo.ingest_events(
            [
                EventRecord(
                    source="mcp",
                    event_type="tool_call",
                    site_id=op.site_id,
                    operation_id=op.operation_id,
                    payload={
                        "tool": "cfo_submit_job",
                        "plan_id": plan_id,
                        "facility_job_id": op.facility_job_id,
                        "state": op.state.value,
                    },
                )
            ]
        )
        return {"operation": op.model_dump(mode="json")}

    @server.tool()
    def cfo_sync_operation(operation_id: str) -> dict[str, Any]:
        """Poll IRI v2 status, ingest .cfo_spool/ events, and return the updated operation."""
        op = active_orchestrator.sync_status(operation_id)
        repo.ingest_events(
            [
                EventRecord(
                    source="mcp",
                    event_type="tool_call",
                    site_id=op.site_id,
                    operation_id=op.operation_id,
                    payload={
                        "tool": "cfo_sync_operation",
                        "state": op.state.value,
                        "facility_job_id": op.facility_job_id,
                    },
                )
            ]
        )
        return {"operation": op.model_dump(mode="json")}

    @server.tool()
    def cfo_diagnose_and_propose(operation_id: str, rationale: str = "") -> dict[str, Any]:
        """Classify a failed operation's log, find historical matches, and plan a patched retry."""
        op = repo.get_operation(operation_id)
        if op is None:
            raise CFOError(f"Unknown operation_id: {operation_id!r}")
        if op.plan is None:
            raise CFOError(f"Operation {operation_id!r} has no JobPlan to derive retry parameters.")

        diag_result = log_diagnosis.diagnose(operation_id=operation_id, limit=5)
        diagnosis = diag_result["diagnosis"]
        historical_matches = diag_result["historical_matches"]
        suggested_patch = dict(diag_result["suggested_patch"] or {})

        candidate_params = extract_pack_params(op, include_inject_failure=False)
        candidate_params.update(suggested_patch)
        candidate_params["inject_failure"] = None

        code_name = str(candidate_params.get("code_name") or "grid")
        scope_key = canonical_scope_key(op.pack_name, op.site_id, code_name)
        benchmark_comparison = optimizer.compare_benchmarks(code_name=code_name, limit=10)

        proposal = optimizer.propose_optimization(
            scope_key,
            op.site_id,
            op.pack_name,
            candidate_params,
            rationale or f"Auto-diagnosis patch for {operation_id}",
            base_operation_id=operation_id,
            dataset_id=op.dataset_id,
            build_id=op.build_id,
        )
        proposed_plan = proposal["plan"]
        proposed_op = proposal["operation"]

        repo.ingest_events(
            [
                EventRecord(
                    source="mcp",
                    event_type="tool_call",
                    site_id=op.site_id,
                    operation_id=proposed_op.operation_id if proposed_op is not None else operation_id,
                    payload={
                        "tool": "cfo_diagnose_and_propose",
                        "failed_operation_id": operation_id,
                        "error_class": diagnosis.error_class if diagnosis is not None else "UNKNOWN",
                        "proposed_plan_id": proposed_plan.plan_id,
                        "diff": proposal["diff"],
                    },
                )
            ]
        )
        return {
            "diagnosis": diagnosis.model_dump(mode="json") if diagnosis is not None else None,
            "historical_matches": [m.model_dump(mode="json") for m in historical_matches],
            "benchmark_comparison": benchmark_comparison,
            "diff": proposal["diff"],
            "plan": proposed_plan.model_dump(mode="json"),
            "operation": proposed_op.model_dump(mode="json") if proposed_op is not None else None,
            "rollback_version": proposal["rollback_version"],
        }

    @server.tool()
    def cfo_promote_defaults(
        scope_key: str,
        operation_id: str,
        benchmark_id: str,
        rationale: str,
    ) -> dict[str, Any]:
        """Promote validated benchmark params_used into versioned cfo_defaults."""
        promoted = optimizer.promote_defaults(
            scope_key,
            operation_id,
            benchmark_id,
            rationale,
        )
        site_part = scope_key.split(":")[1] if ":" in scope_key else None
        repo.ingest_events(
            [
                EventRecord(
                    source="mcp",
                    event_type="tool_call",
                    site_id=site_part,
                    operation_id=operation_id,
                    payload={
                        "tool": "cfo_promote_defaults",
                        "scope_key": scope_key,
                        "benchmark_id": benchmark_id,
                        "version": promoted.version,
                        "source_validation_id": promoted.source_validation_id,
                    },
                )
            ]
        )
        return {"defaults": promoted.model_dump(mode="json")}

    @server.tool()
    def cfo_preview_amsc_publish(dataset_id: str) -> dict[str, Any]:
        """Generate a side-by-side private summary and redacted AmSC / ILDG 2.0 public bundle."""
        context = collect_dataset_publish_context(
            repo,
            registry,
            dataset_id,
            cosmon_backend=cosmon_backend,
        )
        if context is None:
            raise CFOError(f"Unknown dataset_id: {dataset_id!r}")
        dataset, operations, benchmarks, builds = context
        preview = StorageStagingService().build_amsc_publish_preview(
            dataset,
            operations,
            benchmarks,
            builds=builds,
            storage_roots=collect_registry_storage_roots(registry),
        )
        repo.ingest_events(
            [
                EventRecord(
                    source="mcp",
                    event_type="tool_call",
                    site_id=None,
                    operation_id=None,
                    payload={
                        "tool": "cfo_preview_amsc_publish",
                        "dataset_id": dataset_id,
                        "ready_to_publish": preview["ready_to_publish"],
                        "redacted_count": len(preview["redacted_fields"]),
                    },
                )
            ]
        )
        return preview

    return server
