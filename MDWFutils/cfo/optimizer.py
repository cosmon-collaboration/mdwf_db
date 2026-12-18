"""Cross-facility benchmark comparison, optimization proposal, and run-bound default promotion."""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any, Optional

from .catalog import CatalogRepository, DefaultsRecord
from .exceptions import CFOError, CatalogConflictError
from .jobs import JobState
from .log_diagnosis import LogDiagnosisEngine, extract_pack_params
from .orchestrator import JobOrchestrator
from .site import SiteProfile


def canonical_scope_key(pack_name: str, site_id: str, code_name: str) -> str:
    """Return canonical defaults scope key `<pack_name>:<site_id>:<code_name>`."""
    return f"{pack_name}:{site_id}:{code_name}"


def _validate_site_resource_limits(
    site: SiteProfile,
    candidate_params: dict[str, Any],
) -> None:
    """Enforce site-declared compute resource ceilings before proposing a plan."""
    limits = site.resource_limits
    violations: list[str] = []

    raw_nodes = candidate_params.get("nodes")
    if raw_nodes is not None:
        try:
            nodes = int(raw_nodes)
        except (TypeError, ValueError):
            violations.append(f"nodes={raw_nodes!r} is not an integer")
        else:
            if nodes > limits.max_nodes:
                violations.append(
                    f"nodes={nodes} exceeds site {site.site_id!r} limit max_nodes={limits.max_nodes}"
                )

    raw_gpus = candidate_params.get("gpus_per_node")
    if raw_gpus is not None:
        try:
            gpus = int(raw_gpus)
        except (TypeError, ValueError):
            violations.append(f"gpus_per_node={raw_gpus!r} is not an integer")
        else:
            if gpus > limits.max_gpus_per_node:
                violations.append(
                    f"gpus_per_node={gpus} exceeds site {site.site_id!r} limit "
                    f"max_gpus_per_node={limits.max_gpus_per_node}"
                )

    raw_wall = candidate_params.get("walltime_minutes")
    if raw_wall is not None:
        try:
            wall = int(raw_wall)
        except (TypeError, ValueError):
            violations.append(f"walltime_minutes={raw_wall!r} is not an integer")
        else:
            if wall > limits.max_walltime_minutes:
                violations.append(
                    f"walltime_minutes={wall} exceeds site {site.site_id!r} limit "
                    f"max_walltime_minutes={limits.max_walltime_minutes}"
                )

    raw_queue = candidate_params.get("queue_or_qos")
    if raw_queue is not None and limits.allowed_queues:
        queue_str = str(raw_queue).strip()
        if queue_str not in limits.allowed_queues:
            violations.append(
                f"queue_or_qos={queue_str!r} is not in site {site.site_id!r} "
                f"allowed_queues={limits.allowed_queues}"
            )

    if violations:
        raise CFOError(f"Optimization proposal violates site limits: {'; '.join(violations)}.")


class OptimizationEngine:
    """Compares validated benchmark runs, proposes bounded patches, and promotes defaults."""

    def __init__(
        self,
        repo: CatalogRepository,
        orchestrator: JobOrchestrator,
        log_diagnosis: Optional[LogDiagnosisEngine] = None,
    ) -> None:
        self.repo = repo
        self.orchestrator = orchestrator
        self.log_diagnosis = log_diagnosis or LogDiagnosisEngine(repo)

    def compare_benchmarks(
        self,
        code_name: Optional[str] = None,
        site_ids: Optional[Sequence[str]] = None,
        limit: int = 20,
    ) -> list[dict[str, Any]]:
        """Rank benchmarks descending by throughput_gflops with baseline speedup and validation lineage."""
        if limit <= 0:
            return []

        site_filter = {s for s in site_ids if s} if site_ids else None
        fetch_limit = max(limit * 5, 250)
        if site_filter and len(site_filter) == 1:
            only_site = next(iter(site_filter))
            benchmarks = self.repo.list_benchmarks(
                code_name=code_name,
                site_id=only_site,
                limit=fetch_limit,
            )
        else:
            benchmarks = self.repo.list_benchmarks(code_name=code_name, limit=fetch_limit)
            if site_filter:
                benchmarks = [bm for bm in benchmarks if bm.site_id in site_filter]

        if not benchmarks:
            return []

        by_code_positive: dict[str, list[float]] = {}
        by_code_count: dict[str, int] = {}
        for bm in benchmarks:
            by_code_count[bm.code_name] = by_code_count.get(bm.code_name, 0) + 1
            if bm.throughput_gflops > 0.0:
                by_code_positive.setdefault(bm.code_name, []).append(bm.throughput_gflops)

        baselines: dict[str, float] = {}
        for c_name, positives in by_code_positive.items():
            baselines[c_name] = min(positives)

        sorted_bms = sorted(
            benchmarks,
            key=lambda bm: (bm.throughput_gflops, bm.recorded_at, bm.benchmark_id),
            reverse=True,
        )[:limit]

        rows: list[dict[str, Any]] = []
        for bm in sorted_bms:
            op = self.repo.get_operation(bm.operation_id)
            pack_name = op.pack_name if op is not None else "usqcd-benchmark"
            scope_key = canonical_scope_key(pack_name, bm.site_id, bm.code_name)
            has_bound_validation = (
                op is not None
                and op.state == JobState.COMPLETED
                and op.validation is not None
                and op.validation.operation_id == op.operation_id
            )
            validation_passed = bool(has_bound_validation and op.validation.passed is True)
            validation_id = op.validation.validation_id if has_bound_validation else None

            count_in_group = by_code_count.get(bm.code_name, 1)
            baseline_gflops = baselines.get(bm.code_name)
            if count_in_group <= 1:
                speedup = 1.0
            elif baseline_gflops and baseline_gflops > 0.0 and bm.throughput_gflops >= 0.0:
                speedup = round(bm.throughput_gflops / baseline_gflops, 4)
            else:
                speedup = 0.0

            row = bm.model_dump(mode="json")
            row.update(
                {
                    "operation_id": bm.operation_id,
                    "scope_key": scope_key,
                    "validation_passed": validation_passed,
                    "validation_id": validation_id,
                    "speedup_vs_baseline": max(0.0, speedup),
                }
            )
            rows.append(row)

        return rows

    def propose_optimization(
        self,
        scope_key: str,
        site_id: str,
        pack_name: str,
        candidate_params: dict[str, Any],
        rationale: str,
        *,
        base_operation_id: Optional[str] = None,
        dataset_id: Optional[str] = None,
        build_id: Optional[str] = None,
    ) -> dict[str, Any]:
        """Compute parameter diff against active defaults (or base op) and persist a PLANNED retry."""
        active_defaults = self.repo.get_active_defaults(scope_key)
        base_op = self.repo.get_operation(base_operation_id) if base_operation_id is not None else None
        baseline_params: dict[str, Any] = {}
        if active_defaults is not None:
            baseline_params = dict(active_defaults.params)
        elif base_op is not None:
            baseline_params = extract_pack_params(base_op, include_inject_failure=True)

        resolved_dataset_id = (
            dataset_id
            if dataset_id is not None
            else (base_op.dataset_id if base_op is not None else None)
        )
        resolved_build_id = (
            build_id
            if build_id is not None
            else (base_op.build_id if base_op is not None else None)
        )

        site_profile = self.orchestrator.registry.get_profile(site_id)
        _validate_site_resource_limits(site_profile, candidate_params)

        diff: dict[str, dict[str, Any]] = {}
        for key in sorted(set(baseline_params.keys()) | set(candidate_params.keys())):
            before_val = baseline_params.get(key)
            after_val = candidate_params.get(key)
            if before_val != after_val:
                diff[key] = {"before": before_val, "after": after_val}

        plan = self.orchestrator.plan(
            pack_name,
            site_id,
            dict(candidate_params),
            dataset_id=resolved_dataset_id,
            build_id=resolved_build_id,
        )
        operation = self.repo.get_operation(plan.operation_id)
        return {
            "diff": diff,
            "plan": plan,
            "operation": operation,
            "rollback_version": active_defaults.version if active_defaults is not None else None,
        }

    def promote_defaults(
        self,
        scope_key: str,
        operation_id: str,
        benchmark_id: str,
        rationale: str,
    ) -> DefaultsRecord:
        """Enforce all 5 run-bound promotion invariants and persist a versioned DefaultsRecord."""
        op = self.repo.get_operation(operation_id)
        if op is None:
            raise CatalogConflictError(
                f"Cannot promote defaults: unknown operation_id {operation_id!r}."
            )
        if op.state != JobState.COMPLETED:
            raise CatalogConflictError(
                f"Cannot promote defaults: operation {operation_id!r} is in state "
                f"{op.state.value}, expected COMPLETED."
            )

        if op.validation is None:
            raise CatalogConflictError(
                f"Cannot promote defaults: operation {operation_id!r} has no ValidationReport."
            )
        if op.validation.passed is not True:
            raise CatalogConflictError(
                f"Cannot promote defaults: operation {operation_id!r} validation did not pass."
            )
        if op.validation.operation_id != op.operation_id:
            raise CatalogConflictError(
                f"Cannot promote defaults: validation.operation_id {op.validation.operation_id!r} "
                f"does not match operation {op.operation_id!r}."
            )

        benchmark = self.repo.get_benchmark(benchmark_id)
        if benchmark is None:
            raise CatalogConflictError(
                f"Cannot promote defaults: unknown benchmark_id {benchmark_id!r}."
            )
        if benchmark.operation_id != op.operation_id:
            raise CatalogConflictError(
                f"Cannot promote defaults: benchmark {benchmark_id!r} belongs to operation "
                f"{benchmark.operation_id!r}, not {op.operation_id!r}."
            )

        if op.plan is None:
            raise CatalogConflictError(
                f"Cannot promote defaults: operation {operation_id!r} has no JobPlan."
            )
        expected_scope = canonical_scope_key(op.plan.pack_name, op.site_id, benchmark.code_name)
        if scope_key != expected_scope:
            raise CatalogConflictError(
                f"Cannot promote defaults: scope_key {scope_key!r} does not match "
                f"run scope {expected_scope!r}."
            )

        return self.repo.promote_defaults_record(
            scope_key=scope_key,
            params=dict(benchmark.params_used),
            source_benchmark_id=benchmark.benchmark_id,
            source_operation_id=op.operation_id,
            source_validation_id=op.validation.validation_id,
            rationale=rationale,
        )
