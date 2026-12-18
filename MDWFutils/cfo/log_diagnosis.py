"""Deterministic 4-class USQCD HPC log classifier and historical match engine."""

from __future__ import annotations

import re
import uuid
from datetime import datetime, timezone
from typing import Any, Literal, Optional

from .catalog import CatalogRepository, LogEntryRecord, OperationRecord
from .exceptions import CFOError, scrub_secrets

_MAX_EXCERPT_CHARS = 2000

_GPU_OOM_RE = re.compile(
    r"(?:CUDA\s+out\s+of\s+memory|HIP\s+out\s+of\s+memory|hipErrorOutOfMemory|"
    r"cudaErrorMemoryAllocation|out\s+of\s+device\s+memory)",
    re.IGNORECASE,
)
_WALLTIME_RE = re.compile(
    r"(?:CANCELLED\s+AT\s+.*?\s+DUE\s+TO\s+TIME\s+LIMIT|DUE\s+TO\s+TIME\s+LIMIT|"
    r"TIME\s+LIMIT\s+EXCEEDED)",
    re.IGNORECASE,
)
_SOLVER_RE = re.compile(
    r"(?:CG\s+failed\s+to\s+converge|did\s+not\s+converge|residual[^\n]*\bNaN\b|"
    r"solver[^\n]*not\s+converge)",
    re.IGNORECASE,
)
_MPI_RE = re.compile(
    r"(?:PMI_Abort|MPI_Abort|MPI_ERR_|NCCL\s+error|"
    r"(?:MPICH|libfabric|\bOFI\b|fi_cq_readerr)[^\n]{0,80}(?:error|fail(?:ed|ure)?|abort|overflow|errno|fatal|timeout)|"
    r"(?:error|fail(?:ed|ure)?|abort|fatal)[^\n]{0,80}(?:MPICH|libfabric|\bOFI\b|NCCL))",
    re.IGNORECASE,
)


def extract_pack_params(
    op: OperationRecord,
    *,
    include_inject_failure: bool = False,
) -> dict[str, Any]:
    """Extract canonical USQCD pack parameters from an OperationRecord's JobPlan."""
    if op.plan is None:
        return {}
    spec = op.plan.spec
    meta = spec.metadata or {}
    res = spec.resources
    params: dict[str, Any] = {
        "code_name": str(meta.get("code_name") or "grid"),
        "lattice_volume": str(meta.get("lattice_volume") or "24.24.24.64"),
        "ogeom": str(meta.get("ogeom") or "1.2.2.4"),
        "nodes": int(res.nodes),
        "gpus_per_node": int(res.gpus_per_node),
        "walltime_minutes": int(res.walltime_minutes),
        "queue_or_qos": str(res.queue_or_qos),
        "account": str(res.account),
        "precision": str(meta.get("precision") or "mixed"),
        "rhs_batch": int(meta.get("rhs_batch") or 8),
    }
    if include_inject_failure and meta.get("inject_failure") is not None:
        params["inject_failure"] = meta["inject_failure"]
    return params


def _reduce_ogeom_safely(
    ogeom: str,
    lattice_volume: Optional[str] = None,
) -> str:
    """Reduce the largest 4D ogeom extent to a valid divisor of the corresponding lattice extent."""
    parts = [int(p) for p in ogeom.strip().split(".")]
    if len(parts) != 4:
        return "1.1.2.4"

    vol_parts: Optional[list[int]] = None
    if isinstance(lattice_volume, str) and lattice_volume.strip():
        raw_vol = lattice_volume.strip().split(".")
        if len(raw_vol) == 4 and all(tok.isdigit() and int(tok) > 0 for tok in raw_vol):
            vol_parts = [int(tok) for tok in raw_vol]

    max_idx = max(range(4), key=lambda idx: parts[idx])
    current_val = parts[max_idx]
    if current_val > 1:
        if vol_parts is not None:
            extent = vol_parts[max_idx]
            target = current_val // 2
            divisors = [d for d in range(current_val - 1, 0, -1) if extent % d == 0]
            if target in divisors:
                parts[max_idx] = target
            elif divisors:
                parts[max_idx] = divisors[0]
            else:
                parts[max_idx] = 1
        else:
            divisors = [d for d in range(current_val - 1, 0, -1) if current_val % d == 0]
            parts[max_idx] = divisors[0] if divisors else 1
    return ".".join(str(p) for p in parts)


def _trim_excerpt(text: str, max_chars: int = _MAX_EXCERPT_CHARS) -> str:
    cleaned = scrub_secrets(text).strip()
    if len(cleaned) <= max_chars:
        return cleaned
    return cleaned[-max_chars:]


class LogDiagnosisEngine:
    """Classifies HPC job stderr logs and pairs them with historical catalog matches."""

    def __init__(self, repo: Optional[CatalogRepository] = None) -> None:
        self.repo = repo

    def classify_error(
        self,
        log_text: str,
        *,
        params: Optional[dict[str, Any]] = None,
        max_walltime_minutes: int = 720,
    ) -> dict[str, Any]:
        """Deterministically classify log_text into 4 USQCD error classes (+ UNKNOWN)."""
        safe_text = scrub_secrets(log_text or "")
        excerpt = _trim_excerpt(safe_text)
        current = dict(params or {})
        lattice_vol = (
            str(current["lattice_volume"])
            if isinstance(current.get("lattice_volume"), str)
            else None
        )

        if _GPU_OOM_RE.search(safe_text):
            prev_rhs = int(current.get("rhs_batch") or 8)
            new_rhs = max(1, prev_rhs // 2)
            patch: dict[str, Any] = {"rhs_batch": new_rhs, "inject_failure": None}
            if prev_rhs <= 1 and isinstance(current.get("ogeom"), str):
                patch["ogeom"] = _reduce_ogeom_safely(current["ogeom"], lattice_vol)
            return {
                "error_class": "GPU_OOM",
                "severity": "fatal",
                "summary": (
                    f"GPU out-of-memory error detected; halve rhs_batch from {prev_rhs} to {new_rhs}."
                ),
                "excerpt": excerpt,
                "suggested_fix": (
                    f"Reduce rhs_batch from {prev_rhs} to {new_rhs} (min 1) or adjust 4D ogeom "
                    "decomposition to lower per-GPU memory pressure."
                ),
                "suggested_patch": patch,
            }

        if _WALLTIME_RE.search(safe_text):
            prev_wall = int(current.get("walltime_minutes") or 30)
            cap = max(1, int(max_walltime_minutes))
            new_wall = min(max(prev_wall * 2, 1), cap)
            return {
                "error_class": "WALLTIME_LIMIT",
                "severity": "error",
                "summary": (
                    f"Job hit scheduler walltime limit ({prev_wall}m); extend to {new_wall}m."
                ),
                "excerpt": excerpt,
                "suggested_fix": (
                    f"Increase walltime_minutes from {prev_wall} to {new_wall} (bounded at {cap}) "
                    "or increase checkpoint cadence."
                ),
                "suggested_patch": {"walltime_minutes": new_wall, "inject_failure": None},
            }

        if _SOLVER_RE.search(safe_text):
            return {
                "error_class": "SOLVER_NONCONVERGENCE",
                "severity": "error",
                "summary": "CG/Krylov solver failed to converge or diverged to NaN residual.",
                "excerpt": excerpt,
                "suggested_fix": (
                    "Switch solver precision from mixed to double to restore numerical "
                    "stability and convergence."
                ),
                "suggested_patch": {"precision": "double", "inject_failure": None},
            }

        if _MPI_RE.search(safe_text):
            raw_ogeom = str(current.get("ogeom") or "1.2.2.4")
            safe_ogeom = _reduce_ogeom_safely(raw_ogeom, lattice_vol)
            return {
                "error_class": "MPI_COMM_ERROR",
                "severity": "error",
                "summary": "MPI/fabric communication failure (MPICH/OFI/libfabric/NCCL/PMI_Abort).",
                "excerpt": excerpt,
                "suggested_fix": (
                    f"Apply conservative MPI decomposition ogeom={safe_ogeom} and check "
                    "OFI/libfabric GPU NIC bindings."
                ),
                "suggested_patch": {"ogeom": safe_ogeom, "inject_failure": None},
            }

        return {
            "error_class": "UNKNOWN",
            "severity": "error",
            "summary": "Unclassified failure in job stderr output.",
            "excerpt": excerpt,
            "suggested_fix": "Inspect full remote stderr/stdout logs on target facility.",
            "suggested_patch": {"inject_failure": None},
        }

    def diagnose_operation(
        self,
        operation: OperationRecord,
        log_text: str,
        *,
        stream: Literal["stdout", "stderr", "solver"] = "stderr",
        persist: bool = True,
        log_id: Optional[str] = None,
        max_walltime_minutes: int = 720,
    ) -> LogEntryRecord:
        """Classify an operation's failure log and optionally persist LogEntryRecord."""
        params = extract_pack_params(operation)
        classified = self.classify_error(
            log_text,
            params=params,
            max_walltime_minutes=max_walltime_minutes,
        )
        record = LogEntryRecord(
            log_id=log_id or f"log-{operation.operation_id}",
            operation_id=operation.operation_id,
            site_id=operation.site_id,
            stream=stream,
            error_class=classified["error_class"],
            severity=classified["severity"],
            summary=classified["summary"],
            excerpt=classified["excerpt"],
            suggested_fix=classified["suggested_fix"],
            suggested_patch=classified["suggested_patch"],
            created_at=datetime.now(timezone.utc),
        )
        if persist and self.repo is not None:
            self.repo.upsert_log_entry(record)
        return record

    def diagnose(
        self,
        *,
        operation_id: Optional[str] = None,
        log_text: Optional[str] = None,
        query: Optional[str] = None,
        error_class: Optional[str] = None,
        limit: int = 5,
    ) -> dict[str, Any]:
        """Diagnose an operation or log query and attach historical matches + suggested_patch."""
        if self.repo is None:
            raise CFOError("LogDiagnosisEngine.diagnose requires a CatalogRepository.")

        diagnosis: Optional[LogEntryRecord] = None
        historical_matches: list[LogEntryRecord] = []
        suggested_patch: dict[str, Any] = {}

        if operation_id is not None:
            op = self.repo.get_operation(operation_id)
            if op is None:
                raise CFOError(f"Unknown operation_id: {operation_id!r}")

            if op.diagnosis_id:
                diagnosis = self.repo.get_log_entry(op.diagnosis_id)
            if diagnosis is None:
                existing_for_op = self.repo.search_logs(operation_id=operation_id, limit=1)
                if existing_for_op:
                    diagnosis = existing_for_op[0]
            if diagnosis is None and (log_text is not None or op.error):
                diagnosis = self.diagnose_operation(
                    op,
                    log_text if log_text is not None else (op.error or ""),
                    persist=False,
                )

            if diagnosis is not None:
                if diagnosis.error_class == "UNKNOWN":
                    search_query = query or diagnosis.excerpt.strip() or None
                    target_class = error_class
                else:
                    search_query = query or f"{diagnosis.error_class} {diagnosis.summary}"
                    target_class = error_class or diagnosis.error_class
                candidates = (
                    self.repo.search_logs(
                        query=search_query,
                        error_class=target_class,
                        limit=max(1, limit) + 1,
                    )
                    if (search_query or target_class)
                    else []
                )
                historical_matches = [m for m in candidates if m.log_id != diagnosis.log_id][:limit]
                suggested_patch = dict(diagnosis.suggested_patch)
            else:
                historical_matches = self.repo.search_logs(
                    query=query,
                    error_class=error_class,
                    operation_id=operation_id,
                    limit=limit,
                )
                if historical_matches:
                    suggested_patch = dict(historical_matches[0].suggested_patch)
        elif log_text is not None:
            classified = self.classify_error(log_text)
            diagnosis = LogEntryRecord(
                log_id=f"log-adhoc-{uuid.uuid4().hex[:10]}",
                operation_id="ad-hoc",
                site_id="unknown",
                stream="stderr",
                error_class=classified["error_class"],
                severity=classified["severity"],
                summary=classified["summary"],
                excerpt=classified["excerpt"],
                suggested_fix=classified["suggested_fix"],
                suggested_patch=classified["suggested_patch"],
                created_at=datetime.now(timezone.utc),
            )
            target_class = error_class or (
                diagnosis.error_class if diagnosis.error_class != "UNKNOWN" else None
            )
            historical_matches = self.repo.search_logs(
                query=query or diagnosis.summary,
                error_class=target_class,
                limit=limit,
            )
            suggested_patch = dict(diagnosis.suggested_patch)
        else:
            historical_matches = self.repo.search_logs(
                query=query,
                error_class=error_class,
                limit=limit,
            )
            if historical_matches:
                suggested_patch = dict(historical_matches[0].suggested_patch)
            elif query:
                classified = self.classify_error(query)
                if classified["error_class"] != "UNKNOWN":
                    suggested_patch = dict(classified["suggested_patch"])

        return {
            "diagnosis": diagnosis,
            "historical_matches": historical_matches,
            "suggested_patch": suggested_patch,
        }
