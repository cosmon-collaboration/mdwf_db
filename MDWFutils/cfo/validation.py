"""Physics, integrity, and compatibility validation gates for CFO operations."""

from __future__ import annotations

import math
import re
import uuid
from collections.abc import Mapping, Sequence
from datetime import datetime, timezone
from typing import Any, Optional

from .catalog import (
    BuildRecord,
    CatalogRepository,
    DatasetRecord,
    OperationRecord,
    ValidationCheck,
    ValidationReport,
)

_SHA256_RE = re.compile(r"^[0-9a-fA-F]{64}$")
_NONFINITE_STRINGS = frozenset({"nan", "+nan", "-nan", "inf", "+inf", "-inf", "infinity", "+infinity", "-infinity"})
_NUMERIC_METRIC_KEYS = frozenset(
    {
        "plaquette",
        "topological_charge",
        "acceptance_rate",
        "hmc_acceptance",
        "max_abs_dh",
        "abs_dh",
        "dh",
        "throughput_gflops",
        "wall_seconds",
        "time_to_solution_s",
        "memory_hwm_gb",
        "solver_iterations",
        "residual",
        "gflops",
    }
)


def _safe_json_number(value: Any) -> Any:
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        if not math.isfinite(float(value)):
            return str(value)
    return value


def _inspect_numeric_payload(
    payload: Any,
    prefix: str = "",
    key_name: str = "",
) -> tuple[list[str], int]:
    """Scan metrics for non-finite/invalid numbers and count valid finite numeric observations."""
    bad: list[str] = []
    finite_count = 0
    if isinstance(payload, Mapping):
        for key, val in payload.items():
            key_str = str(key)
            path = f"{prefix}.{key_str}" if prefix else key_str
            sub_bad, sub_count = _inspect_numeric_payload(val, path, key_str)
            bad.extend(sub_bad)
            finite_count += sub_count
    elif isinstance(payload, (list, tuple)):
        for idx, item in enumerate(payload):
            path = f"{prefix}[{idx}]"
            sub_bad, sub_count = _inspect_numeric_payload(item, path, key_name)
            bad.extend(sub_bad)
            finite_count += sub_count
    elif isinstance(payload, (int, float)) and not isinstance(payload, bool):
        if not math.isfinite(float(payload)):
            bad.append(prefix or "<root>")
        else:
            finite_count += 1
    elif isinstance(payload, str):
        cleaned = payload.strip()
        lowered_key = key_name.strip().lower()
        if cleaned.lower() in _NONFINITE_STRINGS:
            bad.append(prefix or "<root>")
        else:
            try:
                parsed = float(cleaned)
            except ValueError:
                if lowered_key in _NUMERIC_METRIC_KEYS:
                    bad.append(prefix or "<root>")
            else:
                if not math.isfinite(parsed):
                    bad.append(prefix or "<root>")
                elif lowered_key in _NUMERIC_METRIC_KEYS:
                    finite_count += 1
    return bad, finite_count


def _extract_checksum_entries(
    operation: OperationRecord,
    metrics: Mapping[str, Any],
) -> tuple[list[tuple[str, Any]], Optional[str]]:
    entries: list[tuple[str, Any]] = []
    if operation.plan is not None:
        for item in operation.plan.staging_plan.small_files:
            entries.append((f"stage:{item.relative_path}", item.sha256))

    if "artifact_checksums" not in metrics or metrics["artifact_checksums"] is None:
        return entries, None

    declared = metrics["artifact_checksums"]
    if isinstance(declared, Mapping):
        for name, digest in declared.items():
            entries.append((str(name), digest))
        return entries, None
    if isinstance(declared, Sequence) and not isinstance(declared, (str, bytes)):
        for idx, item in enumerate(declared):
            if isinstance(item, Mapping):
                name = str(item.get("name") or item.get("path") or f"artifact[{idx}]")
                digest = item.get("sha256", item.get("checksum"))
                entries.append((name, digest))
            else:
                entries.append((f"artifact[{idx}]", item))
        return entries, None
    return entries, f"Unsupported artifact_checksums declaration type: {type(declared).__name__}."


class ValidationEngine:
    """Evaluates compatibility, checksum, HMC, and numeric stability gates on operations."""

    def __init__(self, repo: Optional[CatalogRepository] = None) -> None:
        self.repo = repo

    def validate_operation(
        self,
        operation: OperationRecord,
        *,
        dataset: Optional[DatasetRecord] = None,
        build: Optional[BuildRecord] = None,
        metrics: Optional[dict[str, Any]] = None,
        thresholds: Optional[dict[str, Any]] = None,
    ) -> ValidationReport:
        """Evaluate all 4 validation checks and persist ValidationReport onto OperationRecord."""
        metrics_map: dict[str, Any] = dict(operation.result_summary or {})
        if metrics:
            metrics_map.update(metrics)
        thresholds_map = dict(thresholds or {})

        resolved_dataset = dataset
        if resolved_dataset is None and operation.dataset_id is not None and self.repo is not None:
            resolved_dataset = self.repo.get_dataset(operation.dataset_id)

        resolved_build = build
        if resolved_build is None and operation.build_id is not None and self.repo is not None:
            resolved_build = self.repo.get_build(operation.build_id)

        checks = [
            self._check_compatibility_fingerprint(
                operation,
                dataset=resolved_dataset,
                build=resolved_build,
            ),
            self._check_artifact_checksums(operation, metrics_map),
            self._check_hmc_acceptance_and_dh(metrics_map, thresholds_map),
            self._check_numeric_stability(metrics_map),
        ]
        bound_dataset_id = (
            operation.dataset_id
            if operation.dataset_id is not None
            else (resolved_dataset.dataset_id if resolved_dataset is not None else None)
        )
        report = ValidationReport(
            validation_id=f"val-{uuid.uuid4().hex[:12]}",
            operation_id=operation.operation_id,
            dataset_id=bound_dataset_id,
            passed=all(check.passed for check in checks),
            checks=checks,
            created_at=datetime.now(timezone.utc),
        )

        if self.repo is not None:
            latest = self.repo.get_operation(operation.operation_id) or operation
            updated = latest.model_copy(
                update={
                    "validation": report,
                    "updated_at": datetime.now(timezone.utc),
                }
            )
            self.repo.upsert_operation(updated)

        return report

    def _check_compatibility_fingerprint(
        self,
        operation: OperationRecord,
        *,
        dataset: Optional[DatasetRecord],
        build: Optional[BuildRecord],
    ) -> ValidationCheck:
        if operation.dataset_id is not None:
            if dataset is None:
                return ValidationCheck(
                    name="compatibility_fingerprint",
                    passed=False,
                    observed={"operation_dataset_id": operation.dataset_id, "dataset": None},
                    threshold=operation.dataset_id,
                    message=(
                        f"Operation references dataset_id {operation.dataset_id!r}, "
                        "but no matching DatasetRecord was supplied or found."
                    ),
                )
            if dataset.dataset_id != operation.dataset_id:
                return ValidationCheck(
                    name="compatibility_fingerprint",
                    passed=False,
                    observed={"supplied_dataset_id": dataset.dataset_id},
                    threshold=operation.dataset_id,
                    message=(
                        f"Supplied dataset {dataset.dataset_id!r} does not match "
                        f"operation.dataset_id {operation.dataset_id!r}."
                    ),
                )

        if operation.build_id is not None:
            if build is None:
                return ValidationCheck(
                    name="compatibility_fingerprint",
                    passed=False,
                    observed={"operation_build_id": operation.build_id, "build": None},
                    threshold=operation.build_id,
                    message=(
                        f"Operation references build_id {operation.build_id!r}, "
                        "but no matching BuildRecord was supplied or found."
                    ),
                )
            if build.build_id != operation.build_id:
                return ValidationCheck(
                    name="compatibility_fingerprint",
                    passed=False,
                    observed={"supplied_build_id": build.build_id},
                    threshold=operation.build_id,
                    message=(
                        f"Supplied build {build.build_id!r} does not match "
                        f"operation.build_id {operation.build_id!r}."
                    ),
                )

        if dataset is None or build is None:
            observed = (
                dataset.compatibility_fingerprint
                if dataset is not None
                else (build.compatibility_fingerprint if build is not None else None)
            )
            return ValidationCheck(
                name="compatibility_fingerprint",
                passed=True,
                observed=observed,
                threshold=None,
                message="Skipped fingerprint comparison (dataset and build not both attached).",
            )

        if build.site_id != operation.site_id:
            return ValidationCheck(
                name="compatibility_fingerprint",
                passed=False,
                observed={"build_site": build.site_id, "operation_site": operation.site_id},
                threshold=operation.site_id,
                message=(
                    f"Build {build.build_id!r} targets site {build.site_id!r}, "
                    f"not {operation.site_id!r}."
                ),
            )

        matched = dataset.compatibility_fingerprint == build.compatibility_fingerprint
        return ValidationCheck(
            name="compatibility_fingerprint",
            passed=matched,
            observed=dataset.compatibility_fingerprint,
            threshold=build.compatibility_fingerprint,
            message=(
                "Dataset and build compatibility fingerprints match."
                if matched
                else (
                    f"Compatibility fingerprint mismatch: dataset {dataset.compatibility_fingerprint!r} "
                    f"!= build {build.compatibility_fingerprint!r}."
                )
            ),
        )

    def _check_artifact_checksums(
        self,
        operation: OperationRecord,
        metrics: Mapping[str, Any],
    ) -> ValidationCheck:
        entries, decl_error = _extract_checksum_entries(operation, metrics)
        if decl_error is not None:
            return ValidationCheck(
                name="artifact_checksums",
                passed=False,
                observed=type(metrics.get("artifact_checksums")).__name__,
                threshold="mapping or sequence of 64-hex sha256",
                message=decl_error,
            )
        if not entries:
            return ValidationCheck(
                name="artifact_checksums",
                passed=True,
                observed=0,
                threshold="64-hex sha256",
                message="No declared artifact checksums to check.",
            )

        invalid: list[str] = []
        for name, digest in entries:
            if not isinstance(digest, str) or not _SHA256_RE.match(digest.strip()):
                invalid.append(name)

        if invalid:
            return ValidationCheck(
                name="artifact_checksums",
                passed=False,
                observed=invalid,
                threshold="64-hex sha256",
                message=f"Invalid or missing SHA-256 checksum(s) for: {', '.join(invalid)}.",
            )

        return ValidationCheck(
            name="artifact_checksums",
            passed=True,
            observed=len(entries),
            threshold="64-hex sha256",
            message=f"All {len(entries)} artifact SHA-256 checksum(s) valid.",
        )

    def _check_hmc_acceptance_and_dh(
        self,
        metrics: Mapping[str, Any],
        thresholds: Mapping[str, Any],
    ) -> ValidationCheck:
        raw_min_acc = thresholds.get("min_acceptance", 0.60)
        raw_max_dh = thresholds.get("max_dh", 5.0)
        threshold_errors: list[str] = []
        try:
            min_acceptance = float(raw_min_acc)
        except (TypeError, ValueError):
            min_acceptance = float("nan")
        if not math.isfinite(min_acceptance) or min_acceptance < 0.0 or min_acceptance > 1.0:
            threshold_errors.append(f"invalid min_acceptance threshold ({raw_min_acc!r})")

        try:
            max_dh = float(raw_max_dh)
        except (TypeError, ValueError):
            max_dh = float("nan")
        if not math.isfinite(max_dh) or max_dh < 0.0:
            threshold_errors.append(f"invalid max_dh threshold ({raw_max_dh!r})")

        threshold_info = {
            "min_acceptance": _safe_json_number(min_acceptance),
            "max_dh": _safe_json_number(max_dh),
        }
        if threshold_errors:
            return ValidationCheck(
                name="hmc_acceptance_and_dh",
                passed=False,
                observed=None,
                threshold=threshold_info,
                message=f"Invalid HMC validation threshold(s): {'; '.join(threshold_errors)}.",
            )

        hmc_block = metrics.get("hmc") if isinstance(metrics.get("hmc"), Mapping) else {}
        raw_acc = metrics.get(
            "acceptance_rate",
            metrics.get("hmc_acceptance", hmc_block.get("acceptance_rate")),
        )
        raw_dh = metrics.get(
            "max_abs_dh",
            metrics.get("abs_dh", metrics.get("dh", hmc_block.get("max_abs_dh"))),
        )

        if raw_acc is None and raw_dh is None:
            return ValidationCheck(
                name="hmc_acceptance_and_dh",
                passed=True,
                observed=None,
                threshold=threshold_info,
                message="No HMC acceptance/dH metrics present; check skipped.",
            )

        failures: list[str] = []
        observed: dict[str, Any] = {}
        if raw_acc is not None:
            observed["acceptance_rate"] = _safe_json_number(raw_acc)
            try:
                acc_val = float(raw_acc)
            except (TypeError, ValueError):
                failures.append("acceptance_rate is non-numeric")
            else:
                if not math.isfinite(acc_val) or acc_val < min_acceptance:
                    failures.append(f"acceptance_rate={acc_val} < {min_acceptance}")

        if raw_dh is not None:
            observed["max_abs_dh"] = _safe_json_number(raw_dh)
            try:
                dh_val = float(raw_dh)
            except (TypeError, ValueError):
                failures.append("max_abs_dh is non-numeric")
            else:
                if not math.isfinite(dh_val) or abs(dh_val) > max_dh:
                    failures.append(f"|dH|={abs(dh_val) if math.isfinite(dh_val) else dh_val} > {max_dh}")

        passed = len(failures) == 0
        return ValidationCheck(
            name="hmc_acceptance_and_dh",
            passed=passed,
            observed=observed,
            threshold=threshold_info,
            message=(
                "HMC acceptance rate and |dH| within thresholds."
                if passed
                else f"HMC validation failed: {'; '.join(failures)}."
            ),
        )

    def _check_numeric_stability(self, metrics: Mapping[str, Any]) -> ValidationCheck:
        bad_paths, finite_count = _inspect_numeric_payload(metrics)
        if bad_paths:
            return ValidationCheck(
                name="numeric_stability",
                passed=False,
                observed=bad_paths,
                threshold="all finite numeric metrics",
                message=f"Non-finite or invalid numeric value(s) detected in: {', '.join(bad_paths)}.",
            )
        if finite_count == 0:
            return ValidationCheck(
                name="numeric_stability",
                passed=False,
                observed=0,
                threshold=">= 1 finite numeric metric",
                message="No numeric result metrics or physics observables present; cannot validate empty results.",
            )
        return ValidationCheck(
            name="numeric_stability",
            passed=True,
            observed=f"all finite ({finite_count} numeric values)",
            threshold=">= 1 finite numeric metric",
            message="All numeric metrics and physics observables are finite.",
        )
