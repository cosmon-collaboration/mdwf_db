"""Cross-facility job lifecycle orchestrator (plan -> atomic claim/submit -> sync)."""

from __future__ import annotations

import json
import posixpath
import uuid
from collections.abc import Sequence
from datetime import datetime, timezone
from pathlib import PurePosixPath
from typing import Any, Optional

from pydantic import ValidationError

from .catalog import (
    BenchmarkRecord,
    BuildRecord,
    CatalogRepository,
    DatasetRecord,
    EventRecord,
    OperationRecord,
)
from .exceptions import (
    CFOError,
    CatalogConflictError,
    CompatibilityMismatchError,
    IRIRequestError,
    PathTraversalError,
    SubmitGuardrailError,
    scrub_secrets,
)
from .jobs import CanonicalJobSpec, JobHandle, JobPlan, JobState, WorkflowPack, compute_idempotency_key
from .log_diagnosis import LogDiagnosisEngine, extract_pack_params
from .site import SiteProfile, SiteRegistry
from .storage import StorageLocation, StorageStagingService, StorageTier
from .validation import ValidationEngine


def _rewrite_prefix(path: str, old_base: str, new_base: str) -> str:
    norm = posixpath.normpath(path)
    if norm == old_base:
        return new_base
    if norm.startswith(old_base + "/"):
        return posixpath.join(new_base, norm[len(old_base) + 1 :])
    return path


def _isolate_spec_for_operation(
    spec: CanonicalJobSpec,
    operation_id: str,
    plan_id: str,
) -> CanonicalJobSpec:
    raw_work = spec.working_dir.strip()
    if "\x00" in raw_work or "\\" in raw_work or not raw_work.startswith("/"):
        raise PathTraversalError(f"working_dir must be an absolute POSIX path: {spec.working_dir!r}")
    if ".." in PurePosixPath(raw_work).parts:
        raise PathTraversalError(f"Parent traversal '..' is not allowed in working_dir: {spec.working_dir!r}")
    norm_work = posixpath.normpath(raw_work)
    run_dir = norm_work if posixpath.basename(norm_work) == operation_id else posixpath.join(norm_work, operation_id)

    new_spool_dir = _rewrite_prefix(spec.spool_dir, norm_work, run_dir)
    new_stdout = _rewrite_prefix(spec.stdout_path, norm_work, run_dir)
    new_stderr = _rewrite_prefix(spec.stderr_path, norm_work, run_dir)
    new_args = [_rewrite_prefix(arg, norm_work, run_dir) for arg in spec.arguments]
    new_env = {
        **spec.environment,
        "CFO_SPOOL_DIR": new_spool_dir,
        "CFO_OPERATION_ID": operation_id,
    }
    return spec.model_copy(
        update={
            "working_dir": run_dir,
            "spool_dir": new_spool_dir,
            "stdout_path": new_stdout,
            "stderr_path": new_stderr,
            "arguments": new_args,
            "environment": new_env,
            "metadata": {**spec.metadata, "operation_id": operation_id, "plan_id": plan_id},
        }
    )


def _select_staging_location(
    site: SiteProfile,
    working_dir: str,
) -> StorageLocation:
    if not site.storage_roots:
        raise CFOError(f"Site {site.site_id!r} has no configured storage_roots for staging.")
    raw_work = working_dir.strip()
    if "\x00" in raw_work or "\\" in raw_work or not raw_work.startswith("/"):
        raise PathTraversalError(f"working_dir must be an absolute POSIX path: {working_dir!r}")
    if ".." in PurePosixPath(raw_work).parts:
        raise PathTraversalError(f"Parent traversal '..' is not allowed in working_dir: {working_dir!r}")
    norm_work = posixpath.normpath(raw_work)

    # Match against the most specific configured storage root so staged files
    # always land in the exact directory referenced by spec.working_dir.
    candidates: list[tuple[str, str, str]] = []
    for tier_key, raw_root in site.storage_roots.items():
        if not raw_root:
            continue
        norm_root = posixpath.normpath(raw_root.strip()).rstrip("/") or "/"
        candidates.append((tier_key, raw_root, norm_root))
    candidates.sort(key=lambda item: len(item[2]), reverse=True)

    for tier_key, _raw_root, norm_root in candidates:
        root_prefix = "/" if norm_root == "/" else norm_root + "/"
        if norm_work == norm_root:
            rel = ""
        elif norm_work.startswith(root_prefix):
            rel = norm_work[len(root_prefix) :]
        else:
            continue
        try:
            tier_enum = StorageTier(tier_key.upper())
        except ValueError as exc:
            raise CFOError(
                f"Configured storage root tier {tier_key!r} on site {site.site_id!r} is unsupported."
            ) from exc
        uri = f"iri://{site.site_id}/{tier_key}/{rel}" if rel else f"iri://{site.site_id}/{tier_key}"
        return StorageLocation(
            site_id=site.site_id,
            tier=tier_enum,
            uri=uri,
            root_relative_path=rel,
            access_mode="rw",
            is_primary=False,
        )

    raise PathTraversalError(
        f"working_dir {norm_work!r} is outside all configured storage_roots for site {site.site_id!r}."
    )


class JobOrchestrator:
    """Coordinates dry-run planning, atomic claim & submission, and IRI v2 status syncing."""

    def __init__(
        self,
        repo: CatalogRepository,
        registry: SiteRegistry,
        staging_service: StorageStagingService,
        packs: Sequence[WorkflowPack] | dict[str, WorkflowPack],
        *,
        validation_engine: Optional[ValidationEngine] = None,
        log_diagnosis: Optional[LogDiagnosisEngine] = None,
    ) -> None:
        self.repo = repo
        self.registry = registry
        self.staging_service = staging_service
        self.validation_engine = validation_engine or ValidationEngine(repo)
        self.log_diagnosis = log_diagnosis or LogDiagnosisEngine(repo)
        if isinstance(packs, dict):
            self._packs = dict(packs)
        else:
            self._packs = {pack.pack_name: pack for pack in packs}

    def list_packs(self) -> list[str]:
        return sorted(self._packs.keys())

    def plan(
        self,
        pack_name: str,
        site_id: str,
        params: dict[str, Any],
        dataset_id: Optional[str] = None,
        build_id: Optional[str] = None,
    ) -> JobPlan:
        """Render a portable JobPlan and persist OperationRecord(state=PLANNED)."""
        pack = self._packs.get(pack_name)
        if pack is None:
            raise CFOError(f"Unknown workflow pack: {pack_name!r}")

        site = self.registry.get_profile(site_id)

        dataset: Optional[DatasetRecord] = None
        if dataset_id is not None:
            dataset = self.repo.get_dataset(dataset_id)
            if dataset is None:
                raise CFOError(f"Unknown dataset_id: {dataset_id!r}")

        build: Optional[BuildRecord] = None
        if build_id is not None:
            build = self.repo.get_build(build_id)
            if build is None:
                raise CFOError(f"Unknown build_id: {build_id!r}")

        notes: list[str] = []
        if build is not None:
            if build.site_id != site_id:
                raise CompatibilityMismatchError(
                    f"Build {build.build_id!r} targets site {build.site_id!r}, not {site_id!r}."
                )
            if build.status != "ready":
                raise CompatibilityMismatchError(
                    f"Build {build.build_id!r} is not ready (status={build.status!r})."
                )
            notes.append(f"build_site_match:{build.site_id}")

        if dataset is not None and build is not None:
            if dataset.compatibility_fingerprint != build.compatibility_fingerprint:
                raise CompatibilityMismatchError(
                    f"Compatibility fingerprint mismatch: dataset {dataset.dataset_id!r} "
                    f"({dataset.compatibility_fingerprint}) != build {build.build_id!r} "
                    f"({build.compatibility_fingerprint})."
                )
            notes.append(f"fingerprint_match:{dataset.compatibility_fingerprint}")

        spec, stage_items = pack.render_job(site, params, dataset=dataset, build=build)
        operation_id = f"op-{uuid.uuid4().hex[:12]}"
        plan_id = f"plan-{uuid.uuid4().hex[:12]}"

        enriched_spec = _isolate_spec_for_operation(spec, operation_id, plan_id)
        target_location = _select_staging_location(site, enriched_spec.working_dir)
        from .storage import StagingPlan

        staging_plan = StagingPlan(
            site_id=site_id,
            target_location=target_location,
            small_files=stage_items,
        )
        # Validate paths and stage limits at plan time so invalid inputs fail early.
        for item in staging_plan.small_files:
            self.staging_service.resolve_remote_path(site, target_location, item.relative_path)
            self.staging_service.validate_item(item)

        idempotency_key = compute_idempotency_key(enriched_spec, operation_id)
        now = datetime.now(timezone.utc)

        job_plan = JobPlan(
            plan_id=plan_id,
            operation_id=operation_id,
            site_id=site_id,
            pack_name=pack_name,
            spec=enriched_spec,
            staging_plan=staging_plan,
            idempotency_key=idempotency_key,
            compatibility_ok=True,
            compatibility_notes=notes,
            created_at=now,
        )
        operation = OperationRecord(
            operation_id=operation_id,
            site_id=site_id,
            resource_id=enriched_spec.resource_id or site.default_resource_id,
            job_kind=enriched_spec.job_kind,
            pack_name=pack_name,
            state=JobState.PLANNED,
            idempotency_key=idempotency_key,
            facility_job_id=None,
            dataset_id=dataset_id,
            build_id=build_id,
            plan=job_plan,
            created_at=now,
            updated_at=now,
        )
        self.repo.upsert_operation(operation)
        return job_plan

    def submit(self, plan_id: str, *, allow_submit: bool = False) -> OperationRecord:
        """Atomically claim a PLANNED operation, stage files, and submit via IRI v2."""
        if not allow_submit:
            raise SubmitGuardrailError(
                "Job submission blocked: explicit confirmation (allow_submit=True) is required."
            )

        claimed = self.repo.claim_planned_operation(plan_id)
        if claimed is None:
            raise CatalogConflictError(
                f"Plan {plan_id!r} was not found in PLANNED state or was already claimed."
            )
        if claimed.plan is None:
            raise CatalogConflictError(f"Operation {claimed.operation_id!r} has no JobPlan.")

        client = self.registry.get_client(claimed.site_id)
        try:
            self.staging_service.execute_small_stage(client, claimed.plan.staging_plan)
            handle = client.submit_job(claimed.plan.spec, claimed.idempotency_key)
        except Exception as exc:
            failed_op = claimed.model_copy(
                update={
                    "state": JobState.FAILED,
                    "error": scrub_secrets(str(exc))[:500],
                    "updated_at": datetime.now(timezone.utc),
                }
            )
            self.repo.upsert_operation(failed_op)
            raise

        updated = claimed.model_copy(
            update={
                "state": JobState.QUEUED,
                "facility_job_id": handle.facility_job_id,
                "submitted_at": handle.submitted_at,
                "updated_at": datetime.now(timezone.utc),
            }
        )
        return self.repo.upsert_operation(updated)

    def _pull_spool_events(self, op: OperationRecord) -> None:
        if op.plan is None:
            return
        spool_dir = op.plan.spec.spool_dir
        client = self.registry.get_client(op.site_id)
        try:
            entries = client.list_dir(spool_dir)
        except IRIRequestError as exc:
            if exc.status_code == 404:
                return
            raise

        events_to_ingest: list[EventRecord] = []
        for entry in entries:
            name = str(entry.get("name") or "")
            entry_path = str(entry.get("path") or posixpath.join(spool_dir, name))
            if entry.get("type") == "dir" or not name.endswith(".json") or name.startswith(".tmp_"):
                continue
            try:
                raw_text = client.read_file_tail(entry_path, max_bytes=65536)
                parsed = json.loads(raw_text)
            except (IRIRequestError, json.JSONDecodeError, ValueError):
                continue
            if not isinstance(parsed, dict):
                continue
            raw_event_id = parsed.get("event_id")
            if not isinstance(raw_event_id, str) or not raw_event_id.strip():
                continue
            if parsed.get("operation_id") != op.operation_id:
                continue
            parsed["event_id"] = raw_event_id.strip()
            parsed.setdefault("source", "spool")
            parsed.setdefault("event_type", "spool_event")
            parsed.setdefault("site_id", op.site_id)
            try:
                events_to_ingest.append(EventRecord.model_validate(parsed))
            except ValidationError:
                continue

        if events_to_ingest:
            self.repo.ingest_events(events_to_ingest)

    def sync_status(self, operation_id: str) -> OperationRecord:
        """Poll IRI v2 job status, ingest .cfo_spool/ JSON events, and update catalog."""
        op = self.repo.get_operation(operation_id)
        if op is None:
            raise CFOError(f"Unknown operation_id: {operation_id!r}")
        if op.facility_job_id is None:
            return op

        client = self.registry.get_client(op.site_id)
        handle = JobHandle(
            operation_id=op.operation_id,
            site_id=op.site_id,
            resource_id=op.resource_id,
            facility_job_id=op.facility_job_id,
            idempotency_key=op.idempotency_key,
            submitted_at=op.submitted_at or op.created_at,
        )
        snapshot = client.get_job_status(handle)
        self._pull_spool_events(op)

        updated = op.model_copy(
            update={
                "state": snapshot.state,
                "native_state": snapshot.native_state,
                "exit_code": snapshot.exit_code,
                "started_at": snapshot.started_at or op.started_at,
                "ended_at": snapshot.ended_at or op.ended_at,
                "updated_at": datetime.now(timezone.utc),
            }
        )

        if snapshot.state == JobState.COMPLETED:
            spool_events = self.repo.list_events(source="spool", operation_id=op.operation_id)
            bm_event = next(
                (
                    ev
                    for ev in spool_events
                    if ev.event_type == "benchmark_metrics"
                    or "throughput_gflops" in ev.payload
                    or "wall_seconds" in ev.payload
                ),
                None,
            )
            metrics_for_validation: dict[str, Any] = {}
            if bm_event is not None:
                payload = dict(bm_event.payload or {})
                metrics_for_validation = dict(payload)
                benchmark_id = f"bm-{op.operation_id}"
                existing_bm = self.repo.get_benchmark(benchmark_id)
                params_used = extract_pack_params(op) or dict(payload.get("params_used") or {})
                nodes_count = max(1, int(params_used.get("nodes") or payload.get("nodes") or 1))
                gpus_per_node = int(params_used.get("gpus_per_node") or payload.get("gpus_per_node") or 0)
                gpu_count = (
                    max(0, int(payload["gpu_count"]))
                    if payload.get("gpu_count") is not None
                    else max(0, nodes_count * gpus_per_node)
                )
                wall_seconds = float(payload.get("wall_seconds", 0.0))
                benchmark = BenchmarkRecord(
                    benchmark_id=benchmark_id,
                    operation_id=op.operation_id,
                    site_id=op.site_id,
                    build_id=op.build_id,
                    code_name=str(params_used.get("code_name") or payload.get("code_name") or "grid"),
                    problem_size=str(
                        params_used.get("lattice_volume")
                        or payload.get("problem_size")
                        or payload.get("lattice_volume")
                        or "unknown"
                    ),
                    node_count=nodes_count,
                    gpu_count=gpu_count,
                    wall_seconds=wall_seconds,
                    throughput_gflops=float(payload.get("throughput_gflops", 0.0)),
                    time_to_solution_s=float(payload.get("time_to_solution_s", wall_seconds)),
                    memory_hwm_gb=float(payload.get("memory_hwm_gb", 0.0)),
                    solver_iterations=max(0, int(payload.get("solver_iterations", 0))),
                    params_used=params_used,
                    metrics_json=payload,
                    recorded_at=existing_bm.recorded_at if existing_bm is not None else bm_event.created_at,
                )
                if existing_bm is None:
                    self.repo.upsert_benchmark(benchmark)
                updated = updated.model_copy(
                    update={
                        "result_summary": {
                            **updated.result_summary,
                            "benchmark_id": benchmark_id,
                            "code_name": benchmark.code_name,
                            "throughput_gflops": benchmark.throughput_gflops,
                            "wall_seconds": benchmark.wall_seconds,
                            "time_to_solution_s": benchmark.time_to_solution_s,
                            "memory_hwm_gb": benchmark.memory_hwm_gb,
                        }
                    }
                )

            persisted = self.repo.upsert_operation(updated)
            if persisted.validation is None:
                dataset = self.repo.get_dataset(op.dataset_id) if op.dataset_id else None
                build = self.repo.get_build(op.build_id) if op.build_id else None
                report = self.validation_engine.validate_operation(
                    persisted,
                    dataset=dataset,
                    build=build,
                    metrics=metrics_for_validation,
                )
                return self.repo.get_operation(op.operation_id) or persisted.model_copy(
                    update={"validation": report}
                )
            return persisted

        if snapshot.state in {JobState.FAILED, JobState.TIMEOUT}:
            existing_diag = (
                self.repo.get_log_entry(updated.diagnosis_id) if updated.diagnosis_id else None
            )
            if existing_diag is None:
                raw_stderr = ""
                if op.plan is not None:
                    try:
                        raw_stderr = client.read_file_tail(op.plan.spec.stderr_path)
                    except IRIRequestError:
                        raw_stderr = ""
                if not raw_stderr.strip():
                    raw_stderr = (
                        op.error
                        or f"Job ended in state {snapshot.state.value} (exit_code={snapshot.exit_code})"
                    )
                safe_stderr = scrub_secrets(raw_stderr)
                site_limits = self.registry.get_profile(op.site_id).resource_limits
                log_entry = self.log_diagnosis.diagnose_operation(
                    updated,
                    safe_stderr,
                    stream="stderr",
                    persist=True,
                    log_id=f"log-{op.operation_id}",
                    max_walltime_minutes=site_limits.max_walltime_minutes,
                )
                updated = updated.model_copy(
                    update={
                        "diagnosis_id": log_entry.log_id,
                        "error": updated.error or log_entry.summary,
                    }
                )
            return self.repo.upsert_operation(updated)

        return self.repo.upsert_operation(updated)
