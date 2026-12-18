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


def _safe_json_number(value: Any) -> Any:
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        if not math.isfinite(float(value)):
            return str(value)
    return value


def _find_nonfinite_paths(payload: Any, prefix: str = "") -> list[str]:
    bad: list[str] = []
    if isinstance(payload, Mapping):
        for key, val in payload.items():
            path = f"{prefix}.{key}" if prefix else str(key)
            bad.extend(_find_nonfinite_paths(val, path))
    elif isinstance(payload, (list, tuple)):
        for idx, item in enumerate(payload):
            path = f"{prefix}[{idx}]"
            bad.extend(_find_nonfinite_paths(item, path))
    elif isinstance(payload, (int, float)) and not isinstance(payload, bool):
        if not math.isfinite(float(payload)):
            bad.append(prefix or "<root>")
    elif isinstance(payload, str):
        if payload.strip().lower() in _NONFINITE_STRINGS:
            bad.append(prefix or "<root>")
    return bad


def _extract_checksum_entries(
    operation: OperationRecord,
    metrics: Mapping[str, Any],
) -> list[tuple[str, Any]]:
    entries: list[tuple[str, Any]] = []
    if operation.plan is not None:
        for item in operation.plan.staging_plan.small_files:
            entries.append((f"stage:{item.relative_path}", item.sha256))

    declared = metrics.get("artifact_checksums")
    if isinstance(declared, Mapping):
        for name, digest in declared.items():
            entries.append((str(name), digest))
    elif isinstance(declared, Sequence) and not isinstance(declared, (str, bytes)):
        for idx, item in enumerate(declared):
            if isinstance(item, Mapping):
                name = str(item.get("name") or item.get("path") or f"artifact[{idx}]")
                digest = item.get("sha256", item.get("checksum"))
                entries.append((name, digest))
            else:
                entries.append((f"artifact[{idx}]", item))
    return entries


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

        checks = [
            self._check_compatibility_fingerprint(operation, dataset=dataset, build=build),
            self._check_artifact_checksums(operation, metrics_map),
            self._check_hmc_acceptance_and_dh(metrics_map, thresholds_map),
            self._check_numeric_stability(metrics_map),
        ]
        report = ValidationReport(
            validation_id=f"val-{uuid.uuid4().hex[:12]}",
            operation_id=operation.operation_id,
            dataset_id=dataset.dataset_id if dataset is not None else operation.dataset_id,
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
        entries = _extract_checksum_entries(operation, metrics)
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
        min_acceptance = float(thresholds.get("min_acceptance", 0.60))
        max_dh = float(thresholds.get("max_dh", 5.0))
        threshold_info = {"min_acceptance": min_acceptance, "max_dh": max_dh}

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
        bad_paths = _find_nonfinite_paths(metrics)
        if bad_paths:
            return ValidationCheck(
                name="numeric_stability",
                passed=False,
                observed=bad_paths,
                threshold="all finite numeric metrics",
                message=f"Non-finite numeric value(s) detected in: {', '.join(bad_paths)}.",
            )
        return ValidationCheck(
            name="numeric_stability",
            passed=True,
            observed="all finite",
            threshold="all finite numeric metrics",
            message="All numeric metrics and physics observables are finite.",
        )
