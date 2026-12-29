"""Coulomb gauge-fixing (GLU) job context builder."""

from __future__ import annotations

from pathlib import Path
from typing import Dict

from MDWFutils.exceptions import ValidationError

from .schema import (
    ContextBuilder,
    ContextParam,
    DEFAULT_CONDA_ENV,
    DEFAULT_CONFIG_PREFIX,
    DEFAULT_GLU_EXEC,
    common_slurm_params,
)

DEFAULT_MODE = "GAUGE_FIXING"
DEFAULT_GFTYPE = "COULOMB"
DEFAULT_GF_TUNE = "0.09"
DEFAULT_ACCURACY = "14"
DEFAULT_MAX_ITERS = "650"
DEFAULT_OUTPUT_PREFIX = "coul"
DEFAULT_NSIM = 8
DEFAULT_CONFIG_DIR = "cnfg_STOUT8"


class CoulombContextBuilder(ContextBuilder):
    """GLU Coulomb gauge-fixing job context builder."""

    type_name = "coulomb"

    job_params_schema = [
        *common_slurm_params(),
        ContextParam("constraint", str, default="cpu", help="Node constraint"),
        ContextParam("config_start", int, required=True, storable=False, help="First configuration"),
        ContextParam("config_end", int, required=True, storable=False, help="Last configuration"),
        ContextParam("config_inc", int, default=4, help="Configuration increment"),
        ContextParam("run_dir", str, storable=False, help="Working directory (defaults to ensemble directory)"),
        ContextParam("conda_env", str, default=DEFAULT_CONDA_ENV, help="Conda environment path"),
        ContextParam("config_prefix", str, default=DEFAULT_CONFIG_PREFIX, help="Configuration file prefix"),
        ContextParam("config_dir", str, default=DEFAULT_CONFIG_DIR, help="Input configuration directory (relative to run dir unless absolute)"),
        ContextParam("output_prefix", str, default=DEFAULT_OUTPUT_PREFIX, help="Output file prefix"),
        ContextParam("glu_path", str, default=DEFAULT_GLU_EXEC, help="GLU executable path"),
        ContextParam("nsim", int, default=DEFAULT_NSIM, help="Number of simultaneous configurations"),
    ]

    input_params_schema = [
        ContextParam("MODE", str, default=DEFAULT_MODE, help="GLU operation mode"),
        ContextParam("HEADER", str, default="CERN", help="Header type (overrides GLU default for gauge fixing)"),
        ContextParam("GFTYPE", str, default=DEFAULT_GFTYPE, help="Gauge fixing type"),
        ContextParam("GF_TUNE", str, default=DEFAULT_GF_TUNE, help="Gauge fixing tune parameter"),
        ContextParam("ACCURACY", str, default=DEFAULT_ACCURACY, help="Gauge fixing accuracy"),
        ContextParam("MAX_ITERS", str, default=DEFAULT_MAX_ITERS, help="Maximum gauge fixing iterations"),
    ]

    def _build_context(
        self,
        backend,
        ensemble_id: int,
        ensemble: Dict,
        physics: Dict,
        job_params: Dict,
        input_params: Dict,
    ) -> Dict:
        """Build Coulomb gauge-fixing context. Schema params auto-merged."""
        try:
            int(physics["L"])
            int(physics["T"])
        except KeyError as exc:
            raise ValidationError("Ensemble is missing L/T lattice dimensions") from exc

        config_start = int(job_params["config_start"])
        config_end = int(job_params["config_end"])
        config_inc = int(job_params.get("config_inc", 4))
        nsim = int(job_params.get("nsim", DEFAULT_NSIM))

        if config_end < config_start:
            raise ValidationError("config_end must be >= config_start")
        if config_inc < 1:
            raise ValidationError("config_inc must be >= 1")
        if nsim < 1:
            raise ValidationError("nsim must be >= 1")

        work_root = self._resolve_run_dir(ensemble, job_params)
        coul_dir = work_root / "cnfg_coul"
        log_dir = coul_dir / "jlog"
        log_dir.mkdir(parents=True, exist_ok=True)
        (coul_dir / "slurm").mkdir(parents=True, exist_ok=True)

        gftype = str(input_params.get("GFTYPE") or DEFAULT_GFTYPE)
        gf_tune = str(input_params.get("GF_TUNE") or DEFAULT_GF_TUNE)
        accuracy = str(input_params.get("ACCURACY") or DEFAULT_ACCURACY)
        max_iters = str(input_params.get("MAX_ITERS") or DEFAULT_MAX_ITERS)
        prefix_for_files = str(job_params.get("output_prefix") or DEFAULT_OUTPUT_PREFIX)
        glu_input_path = coul_dir / "glu_coul.in"

        config_dir_param = str(job_params.get("config_dir") or DEFAULT_CONFIG_DIR)
        config_dir_path = Path(config_dir_param)
        if config_dir_path.is_absolute():
            input_config_dir = config_dir_path
        else:
            input_config_dir = work_root / config_dir_param

        return {
            "log_dir": str(log_dir),
            "separate_error_log": True,
            "signal": "B:TERM@60",
            "coul_dir": str(coul_dir),
            "config_dir": str(input_config_dir),
            "prefix_for_files": prefix_for_files,
            "glu_input_path": str(glu_input_path),
            "glu_exec_path": job_params.get("glu_path") or DEFAULT_GLU_EXEC,
            "job_name": job_params.get("job_name") or f"coulomb_{ensemble_id}",
            "ensemble_id": ensemble_id,
            "operation": "GLU_COULOMB",
            "run_dir": str(work_root),
            "params": f"gftype={gftype} gf_tune={gf_tune} accuracy={accuracy} max_iters={max_iters}",
            "gftype": gftype,
            "gf_tune": gf_tune,
            "accuracy": accuracy,
            "max_iters": max_iters,
            "config_start": config_start,
            "config_end": config_end,
            "config_inc": config_inc,
            "nsim": nsim,
            "_output_dir": str(coul_dir / "slurm"),
            "_output_prefix": f"coulomb_{config_start}_{config_end}",
            "_input_output_dir": str(coul_dir),
            "_input_output_prefix": "glu_coul",
        }


__all__ = ["CoulombContextBuilder"]
