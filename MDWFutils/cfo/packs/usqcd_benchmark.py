"""Scheduler-agnostic USQCD Grid/QUDA/WIT benchmark workflow pack."""

from __future__ import annotations

import hashlib
import json
import posixpath
import re
from typing import TYPE_CHECKING, Any, Literal, Optional

from pydantic import BaseModel, ConfigDict, Field, ValidationError, field_validator

from ..exceptions import CFOError, CompatibilityMismatchError
from ..jobs import CanonicalJobSpec, ResourceRequest
from ..storage import StageItem

if TYPE_CHECKING:
    from ..catalog import BuildRecord, DatasetRecord
    from ..site import SiteProfile

_TUPLE_4D_RE = re.compile(r"^\d+(?:\.\d+){3}$")


class USQCDBenchmarkParams(BaseModel):
    """Validated benchmark parameters for Grid, QUDA, and WIT portable runs."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    code_name: Literal["grid", "quda", "wit"]
    lattice_volume: str = Field(..., min_length=1)
    ogeom: str = Field(..., min_length=1)
    nodes: int = Field(..., ge=1)
    gpus_per_node: int = Field(default=4, ge=0)
    walltime_minutes: int = Field(..., ge=1)
    queue_or_qos: str = Field(..., min_length=1)
    account: str = Field(..., min_length=1)
    precision: Literal["double", "mixed"] = "mixed"
    rhs_batch: int = Field(default=8, ge=1)
    working_dir: Optional[str] = None
    inject_failure: Optional[
        Literal["GPU_OOM", "WALLTIME_LIMIT", "SOLVER_NONCONVERGENCE", "MPI_COMM_ERROR"]
    ] = None

    @field_validator("lattice_volume", "ogeom")
    @classmethod
    def _validate_4d_tuple(cls, value: str) -> str:
        cleaned = value.strip()
        if not _TUPLE_4D_RE.match(cleaned):
            raise ValueError(f"Expected 4D dot-separated positive integers, got {value!r}")
        if any(int(part) <= 0 for part in cleaned.split(".")):
            raise ValueError(f"All 4D geometry extents must be > 0, got {value!r}")
        return cleaned


def _detect_gpu_backend(site: SiteProfile) -> tuple[str, str]:
    gpu_arch = str(site.toolchain_defaults.get("gpu_arch", "unknown")).strip()
    lowered = gpu_arch.lower()
    if lowered.startswith("gfx"):
        return "hip", gpu_arch
    if lowered.startswith("sm_") or lowered.startswith("cc"):
        return "cuda", gpu_arch
    return "cpu", gpu_arch


def _build_code_command(
    parsed: USQCDBenchmarkParams,
    *,
    binary_path: str,
    gpu_backend: str,
) -> list[str]:
    if parsed.code_name == "grid":
        return [
            binary_path,
            "--grid",
            parsed.lattice_volume,
            "--mpi",
            parsed.ogeom,
            "--comms-concurrent",
            "--precision",
            parsed.precision,
            "--rhs-batch",
            str(parsed.rhs_batch),
        ]
    if parsed.code_name == "quda":
        vol_parts = parsed.lattice_volume.split(".")
        return [
            binary_path,
            "--dim",
            *vol_parts,
            "--gridsize",
            *parsed.ogeom.split("."),
            "--prec",
            parsed.precision,
            "--nvec",
            str(parsed.rhs_batch),
            "--backend",
            gpu_backend,
        ]
    return [
        binary_path,
        "--volume",
        parsed.lattice_volume,
        "--decomp",
        parsed.ogeom,
        "--precision",
        parsed.precision,
        "--rhs",
        str(parsed.rhs_batch),
        "--backend",
        gpu_backend,
    ]


class USQCDBenchmarkPack:
    """WorkflowPack emitting portable Grid/QUDA/WIT benchmark specs and atomic spool scripts."""

    pack_name = "usqcd-benchmark"

    def parameter_schema(self) -> dict[str, Any]:
        """Return the JSON Schema for USQCDBenchmarkParams."""
        return USQCDBenchmarkParams.model_json_schema()

    def render_job(
        self,
        site: SiteProfile,
        params: dict[str, Any],
        dataset: Optional[DatasetRecord] = None,
        build: Optional[BuildRecord] = None,
    ) -> tuple[CanonicalJobSpec, list[StageItem]]:
        """Render a scheduler-agnostic CanonicalJobSpec and staged input/runner files."""
        try:
            parsed = USQCDBenchmarkParams.model_validate(params)
        except ValidationError as exc:
            raise CFOError(f"Invalid parameters for {self.pack_name}: {exc}") from exc

        if build is not None:
            if build.site_id != site.site_id:
                raise CompatibilityMismatchError(
                    f"Build {build.build_id!r} belongs to site {build.site_id!r}, "
                    f"not {site.site_id!r}."
                )
            if build.software_name.lower() != parsed.code_name.lower():
                raise CompatibilityMismatchError(
                    f"Build {build.build_id!r} is for {build.software_name!r}, "
                    f"cannot run {parsed.code_name!r}."
                )

        if dataset is not None and build is not None:
            if dataset.compatibility_fingerprint != build.compatibility_fingerprint:
                raise CompatibilityMismatchError(
                    f"Dataset {dataset.dataset_id!r} fingerprint "
                    f"({dataset.compatibility_fingerprint}) does not match build "
                    f"{build.build_id!r} ({build.compatibility_fingerprint})."
                )

        gpu_backend, gpu_arch = _detect_gpu_backend(site)
        binary_path = (
            build.binary_path
            if build is not None
            else f"/opt/usqcd/{parsed.code_name}/bin/{parsed.code_name}_benchmark"
        )
        compiler_wrapper = str(site.toolchain_defaults.get("compiler_wrapper", "cc"))

        canonical_seed = {
            "site_id": site.site_id,
            "code_name": parsed.code_name,
            "lattice_volume": parsed.lattice_volume,
            "ogeom": parsed.ogeom,
            "nodes": parsed.nodes,
            "gpus_per_node": parsed.gpus_per_node,
            "precision": parsed.precision,
            "rhs_batch": parsed.rhs_batch,
            "dataset_id": dataset.dataset_id if dataset else None,
            "build_id": build.build_id if build else None,
            "inject_failure": parsed.inject_failure,
        }
        spec_slug = hashlib.sha256(
            json.dumps(canonical_seed, sort_keys=True, separators=(",", ":")).encode("utf-8")
        ).hexdigest()[:12]

        if parsed.working_dir:
            working_dir = posixpath.normpath(parsed.working_dir)
        else:
            root = (
                site.storage_roots.get("scratch")
                or site.storage_roots.get("project")
                or "/tmp/cfo"
            ).rstrip("/")
            working_dir = f"{root}/cfo_benchmarks/{parsed.code_name}/{spec_slug}"

        spool_dir = f"{working_dir}/.cfo_spool"
        stdout_path = f"{working_dir}/stdout.log"
        stderr_path = f"{working_dir}/stderr.log"
        script_path = f"{working_dir}/run_benchmark.sh"

        cmd_tokens = _build_code_command(
            parsed,
            binary_path=binary_path,
            gpu_backend=gpu_backend,
        )
        cmd_line = " ".join(cmd_tokens)

        input_doc = {
            "pack_name": self.pack_name,
            "site_id": site.site_id,
            "code_name": parsed.code_name,
            "gpu_backend": gpu_backend,
            "gpu_arch": gpu_arch,
            "compiler_wrapper": compiler_wrapper,
            "lattice_volume": parsed.lattice_volume,
            "ogeom": parsed.ogeom,
            "nodes": parsed.nodes,
            "gpus_per_node": parsed.gpus_per_node,
            "precision": parsed.precision,
            "rhs_batch": parsed.rhs_batch,
            "binary_path": binary_path,
            "dataset_id": dataset.dataset_id if dataset else None,
            "build_id": build.build_id if build else None,
            "inject_failure": parsed.inject_failure,
        }
        input_bytes = (json.dumps(input_doc, indent=2, sort_keys=True) + "\n").encode("utf-8")

        runner_script = f"""#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${{BASH_SOURCE[0]}}")" && pwd)"
export CFO_SPOOL_DIR="${{CFO_SPOOL_DIR:-${{SCRIPT_DIR}}/.cfo_spool}}"
mkdir -p "$CFO_SPOOL_DIR"

EVENT_ID="$(python3 -c 'import uuid; print(uuid.uuid4())')"
TMP_SPOOL="$CFO_SPOOL_DIR/.tmp_${{EVENT_ID}}.json"
FINAL_SPOOL="$CFO_SPOOL_DIR/${{EVENT_ID}}.json"

if [ -n "${{CFO_OPERATION_ID:-}}" ]; then
  OP_ID_JSON="\\"${{CFO_OPERATION_ID}}\\""
else
  OP_ID_JSON="null"
fi

START_TS="$(date -u +%s)"
{cmd_line}
END_TS="$(date -u +%s)"
ELAPSED=$((END_TS - START_TS))

cat > "$TMP_SPOOL" <<EOF
{{
  "event_id": "${{EVENT_ID}}",
  "source": "spool",
  "event_type": "benchmark_metrics",
  "site_id": "{site.site_id}",
  "operation_id": ${{OP_ID_JSON}},
  "payload": {{
    "code_name": "{parsed.code_name}",
    "gpu_backend": "{gpu_backend}",
    "gpu_arch": "{gpu_arch}",
    "lattice_volume": "{parsed.lattice_volume}",
    "ogeom": "{parsed.ogeom}",
    "precision": "{parsed.precision}",
    "rhs_batch": {parsed.rhs_batch},
    "nodes": {parsed.nodes},
    "gpus_per_node": {parsed.gpus_per_node},
    "wall_seconds": ${{ELAPSED}}
  }}
}}
EOF
mv "$TMP_SPOOL" "$FINAL_SPOOL"
"""
        script_bytes = runner_script.encode("utf-8")

        stage_items = [
            StageItem.from_bytes("benchmark_input.json", input_bytes, mode="0644", kind="input"),
            StageItem.from_bytes("run_benchmark.sh", script_bytes, mode="0755", kind="script"),
        ]

        environment = {
            "CFO_SITE_ID": site.site_id,
            "CFO_CODE_NAME": parsed.code_name,
            "CFO_GPU_BACKEND": gpu_backend,
            "CFO_GPU_ARCH": gpu_arch,
            "CFO_LATTICE_VOLUME": parsed.lattice_volume,
            "CFO_OGEOM": parsed.ogeom,
            "CFO_PRECISION": parsed.precision,
            "CFO_RHS_BATCH": str(parsed.rhs_batch),
            "CFO_BINARY_PATH": binary_path,
            "CFO_SPOOL_DIR": spool_dir,
        }

        metadata: dict[str, Any] = {
            "code_name": parsed.code_name,
            "gpu_backend": gpu_backend,
            "gpu_arch": gpu_arch,
            "lattice_volume": parsed.lattice_volume,
            "ogeom": parsed.ogeom,
            "precision": parsed.precision,
            "rhs_batch": parsed.rhs_batch,
        }
        if parsed.inject_failure is not None:
            metadata["inject_failure"] = parsed.inject_failure

        spec = CanonicalJobSpec(
            job_kind="benchmark",
            pack_name=self.pack_name,
            site_id=site.site_id,
            resource_id=site.default_resource_id,
            dataset_id=dataset.dataset_id if dataset else None,
            build_id=build.build_id if build else None,
            executable="/bin/bash",
            arguments=[script_path],
            working_dir=working_dir,
            environment=environment,
            resources=ResourceRequest(
                nodes=parsed.nodes,
                gpus_per_node=parsed.gpus_per_node,
                cpus_per_task=max(1, parsed.gpus_per_node),
                walltime_minutes=parsed.walltime_minutes,
                queue_or_qos=parsed.queue_or_qos,
                account=parsed.account,
                constraint="gpu" if parsed.gpus_per_node > 0 else None,
            ),
            stdout_path=stdout_path,
            stderr_path=stderr_path,
            spool_dir=spool_dir,
            metadata=metadata,
        )
        return spec, stage_items
