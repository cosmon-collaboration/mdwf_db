"""Omega baryon (WIT Strange_Baryons) job and input context builders."""

from __future__ import annotations

import copy
from collections import OrderedDict
from pathlib import Path
from typing import Dict, List

from MDWFutils.exceptions import ValidationError

from .schema import (
    ContextBuilder,
    ContextParam,
    DEFAULT_WIT_ENV,
    WitGPUContextBuilder,
    common_wit_gpu_params,
)
from .utils import compute_kappa, ensure_keys
from .wit import (
    _ordered_dict_to_sections,
    _unflatten_params,
    convert_cli_to_wit_format,
    update_nested_dict,
)

DEFAULT_WIT_EXEC = (
    "/global/cfs/cdirs/m2986/cosmon/mdwf/software/install_gpu/wit_omega/bin/Strange_Baryons"
)
DEFAULT_OMP_NUM_THREADS = 16
DEFAULT_OMEGA_AMA_SLOPPY_PREC = "1E-6"
_VECTOR_KEYS = frozenset({"pos", "mom", "twist", "QuarkSmear"})

# Placeholders substituted per-configuration by the generated batch script.
CFG_PLACEHOLDER = "@CFG@"
SEED_PLACEHOLDER = "@SEED@"

# Deterministic per-config Propagator seed:
#   seed = (ensemble_id * SEED_ENS_MULTIPLIER + cfg * SEED_CFG_MULTIPLIER) % SEED_MODULUS + 1
# The generated batch script reproduces this exact formula in bash arithmetic.
SEED_ENS_MULTIPLIER = 1000003
SEED_CFG_MULTIPLIER = 7919
SEED_MODULUS = 2147483646


def omega_propagator_seed(ensemble_id: int, config_number: int) -> int:
    """Reproducible Propagator RNG seed derived from ensemble ID and config number."""
    combined = (
        int(ensemble_id) * SEED_ENS_MULTIPLIER
        + int(config_number) * SEED_CFG_MULTIPLIER
    ) % SEED_MODULUS
    return combined + 1


def _propagator_schema(index: int, quark_label: str) -> List[ContextParam]:
    prefix = f"Propagator_{index}"
    return [
        ContextParam(f"{prefix}.Noise", str, default="Identity", help=f"{quark_label} noise type"),
        ContextParam(f"{prefix}.Source", str, default="CG_Smeared_Wall", help=f"{quark_label} source type"),
        ContextParam(f"{prefix}.Dilution", str, default="SpinColor", help=f"{quark_label} dilution scheme"),
        ContextParam(f"{prefix}.pos", str, default="-1,-1,-1,-1", help=f"{quark_label} source position (comma-separated x,y,z,t)"),
        ContextParam(f"{prefix}.mom", str, default="0,0,0,0", help=f"{quark_label} momentum (comma-separated px,py,pz,pt)"),
        ContextParam(f"{prefix}.twist", str, default="0,0,0", help=f"{quark_label} twist angles (comma-separated tx,ty,tz)"),
        ContextParam(f"{prefix}.mu", str, default="0.", help=f"{quark_label} twisted mass parameter"),
        ContextParam(f"{prefix}.Seed", int, default=1734, help=f"{quark_label} stochastic RNG seed"),
        ContextParam(f"{prefix}.idx_solver", int, default=0, choices=[0], help=f"{quark_label} solver index"),
        ContextParam(f"{prefix}.res", str, default="1E-12", help=f"{quark_label} exact solver residual"),
        ContextParam(f"{prefix}.QuarkSmear", str, default="25,1,0", help=f"{quark_label} quark smearing (comma-separated alpha,niter,idx)"),
    ]


_DEFAULT_OMEGA_PARAMS = [
    (
        "Run name",
        {"name": "coul"},
    ),
    (
        "Directories",
        {"cnfg_dir": "../cnfg_coul/"},
    ),
    (
        "Configurations",
        {"first": "CFGNO", "last": "CFGNO", "step": "4"},
    ),
    (
        "Random number generator",
        {"level": "0", "seed": "3993"},
    ),
    (
        "Lattice parameters",
        {"Ls": "10", "M5": "1.0", "b": "1.75", "c": "0.75"},
    ),
    (
        "Boundary conditions",
        {"type": "APeri"},
    ),
    (
        "Witness",
        {"no_prop": "2", "no_solver": "1"},
    ),
    (
        "Solver 0",
        {
            "solver": "CG",
            "nkv": "24",
            "isolv": "1",
            "nmr": "3",
            "ncy": "3",
            "nmx": "2000",
        },
    ),
    (
        "Propagator 0",
        {
            "Noise": "Identity",
            "Source": "CG_Smeared_Wall",
            "Dilution": "SpinColor",
            "pos": "-1 -1 -1 -1",
            "mom": "0 0 0 0",
            "twist": "0 0 0",
            "kappa": "KAPPA_L",
            "mu": "0.",
            "Seed": "1734",
            "idx_solver": "0",
            "res": "1E-12",
            "QuarkSmear": "25 1 0",
        },
    ),
    (
        "Propagator 1",
        {
            "Noise": "Identity",
            "Source": "CG_Smeared_Wall",
            "Dilution": "SpinColor",
            "pos": "-1 -1 -1 -1",
            "mom": "0 0 0 0",
            "twist": "0 0 0",
            "kappa": "KAPPA_S",
            "mu": "0.",
            "Seed": "1734",
            "idx_solver": "0",
            "res": "1E-12",
            "QuarkSmear": "25 1 0",
        },
    ),
    (
        "AMA",
        {
            "NEXACT": "2",
            "SLOPPY_PREC": DEFAULT_OMEGA_AMA_SLOPPY_PREC,
            "NHITS": "1",
            "NT": "48",
        },
    ),
]


def _default_omega_params() -> "OrderedDict[str, Dict[str, str]]":
    return OrderedDict(copy.deepcopy(_DEFAULT_OMEGA_PARAMS))


def _convert_omega_cli_params(flat_params: Dict) -> Dict[str, Dict[str, str]]:
    """Unflatten dotted CLI keys and normalize WIT section names and vector values."""
    filtered = {k: v for k, v in flat_params.items() if v is not None}
    converted = convert_cli_to_wit_format(_unflatten_params(filtered))
    for section_dict in converted.values():
        if not isinstance(section_dict, dict):
            continue
        for key, value in list(section_dict.items()):
            if key in _VECTOR_KEYS:
                if isinstance(value, (list, tuple)):
                    section_dict[key] = " ".join(str(x) for x in value)
                else:
                    section_dict[key] = " ".join(str(value).replace(",", " ").split())
            else:
                section_dict[key] = str(value)
    return converted


def _build_omega_parameters(
    physics: Dict, input_params: Dict
) -> "OrderedDict[str, Dict[str, str]]":
    """Assemble ordered WIT sections for Strange_Baryons."""
    ensure_keys(physics, ["Ls", "b", "T", "ml", "ms"])

    b_val = float(physics["b"])
    T = int(physics["T"])
    kappa_l = compute_kappa(float(physics["ml"]))
    kappa_s = compute_kappa(float(physics["ms"]))

    params = _default_omega_params()
    lattice = params["Lattice parameters"]
    lattice["Ls"] = str(physics["Ls"])
    if "M5" in physics and physics["M5"] is not None:
        lattice["M5"] = str(physics["M5"])
    lattice["b"] = str(physics["b"])
    lattice["c"] = str(b_val - 1.0)

    params["Propagator 0"]["kappa"] = str(kappa_l)
    params["Propagator 1"]["kappa"] = str(kappa_s)
    params["AMA"]["NT"] = str(T)

    if input_params:
        update_nested_dict(params, _convert_omega_cli_params(input_params))

    return params


class OmegaInputContextBuilder(ContextBuilder):
    """WIT input file context builder for Strange_Baryons (omega)."""

    type_name = "omega_input"

    input_params_schema = [
        ContextParam("Configurations.first", int, required=True, storable=False, help="First configuration number"),
        ContextParam("Configurations.last", int, required=True, storable=False, help="Last configuration number"),
        ContextParam("Configurations.step", int, default=4, help="Configuration step size"),
        ContextParam("Run_name.name", str, default="coul", help="Run label"),
        ContextParam("Directories.cnfg_dir", str, default="../cnfg_coul/", help="Coulomb-fixed configuration directory"),
        ContextParam("Random_number_generator.level", int, default=0, help="RNG level"),
        ContextParam("Random_number_generator.seed", int, default=3993, help="RNG seed"),
        ContextParam("Boundary_conditions.type", str, default="APeri", help="Boundary condition type"),
        ContextParam("Solver_0.solver", str, default="CG", help="Solver algorithm"),
        ContextParam("Solver_0.nkv", int, default=24, help="Krylov subspace size"),
        ContextParam("Solver_0.isolv", int, default=1, help="Solver deflation/preconditioning flag"),
        ContextParam("Solver_0.nmr", int, default=3, help="Minimal residual iterations"),
        ContextParam("Solver_0.ncy", int, default=3, help="Solver cycle count"),
        ContextParam("Solver_0.nmx", int, default=2000, help="Maximum solver iterations"),
        *_propagator_schema(0, "Light quark (Propagator 0)"),
        *_propagator_schema(1, "Strange quark (Propagator 1)"),
        ContextParam("AMA.NEXACT", int, default=2, help="AMA exact solver count"),
        ContextParam("AMA.SLOPPY_PREC", str, default=DEFAULT_OMEGA_AMA_SLOPPY_PREC, help="AMA sloppy precision"),
        ContextParam("AMA.NHITS", int, default=1, help="AMA hits per configuration"),
        ContextParam("AMA.NT", int, help="AMA time slices (defaults to ensemble T)"),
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
        """Build ordered WIT sections for DWF_omega.in."""
        first = int(input_params["Configurations.first"])
        last = int(input_params["Configurations.last"])
        step = int(input_params.get("Configurations.step", 4))
        if last < first:
            raise ValidationError("Configurations.last must be >= Configurations.first")
        if step < 1:
            raise ValidationError("Configurations.step must be >= 1")

        batch_mode = str(job_params.get("batch_mode") or "per_config")

        params = _build_omega_parameters(physics, input_params)

        if batch_mode == "per_config":
            # The batch script rewrites these per configuration: first/last are
            # set to the loop variable and every Propagator Seed gets a
            # deterministic value derived from ensemble ID and config number.
            params["Configurations"]["first"] = CFG_PLACEHOLDER
            params["Configurations"]["last"] = CFG_PLACEHOLDER
            for section_name in params:
                if section_name.startswith("Propagator "):
                    params[section_name]["Seed"] = SEED_PLACEHOLDER

        sections = _ordered_dict_to_sections(params)
        ensemble_dir = Path(ensemble["directory"]).resolve()
        input_dir = ensemble_dir / "omega" / "input"
        input_dir.mkdir(parents=True, exist_ok=True)
        input_prefix = f"DWF_omega_{first}_{last}_{step}"
        return {
            "sections": sections,
            "_output_dir": str(input_dir),
            "_output_prefix": input_prefix,
        }


class OmegaContextBuilder(WitGPUContextBuilder):
    """Omega baryon (Strange_Baryons) GPU job context builder."""

    type_name = "omega"

    job_params_schema = [
        *common_wit_gpu_params(),
        ContextParam("wit_exec_path", str, default=DEFAULT_WIT_EXEC, help="WIT Strange_Baryons executable path"),
        ContextParam("omp_num_threads", int, default=DEFAULT_OMP_NUM_THREADS, help="OpenMP threads per MPI rank"),
        ContextParam(
            "batch_mode",
            str,
            default="per_config",
            choices=["per_config", "single"],
            help=(
                "Batch style: per_config loops over configurations, skips ones whose "
                "DATA/Omega_couln<CFG>.bin output already exists, and rewrites the input "
                "file per config with a deterministic seed; single renders one input file "
                "covering the full range (legacy behavior)"
            ),
        ),
    ]

    input_params_schema = [
        ContextParam("Configurations.first", int, required=True, storable=False, help="First configuration"),
        ContextParam("Configurations.last", int, required=True, storable=False, help="Last configuration"),
        ContextParam("Configurations.step", int, default=4, help="Configuration step"),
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
        """Build the rendering context for the omega SLURM template."""
        try:
            ml = float(physics["ml"])
            ms = float(physics["ms"])
        except KeyError as exc:
            raise ValidationError("Ensemble is missing required ml/ms physics parameters") from exc

        config_start = int(input_params["Configurations.first"])
        config_end = int(input_params["Configurations.last"])
        config_inc = int(input_params.get("Configurations.step", 4))
        omp_num_threads = int(job_params.get("omp_num_threads", DEFAULT_OMP_NUM_THREADS))
        batch_mode = str(job_params.get("batch_mode") or "per_config")

        if config_end < config_start:
            raise ValidationError("Configurations.last must be >= Configurations.first")
        if config_inc < 1:
            raise ValidationError("Configurations.step must be >= 1")
        if omp_num_threads < 1:
            raise ValidationError("omp_num_threads must be >= 1")

        kappa_l = compute_kappa(ml)
        kappa_s = compute_kappa(ms)

        workdir, log_dir = self._setup_wit_workdir(ensemble, job_params, "omega")
        _L, _T, ogeom, lgeom = self._parse_geometry(physics, job_params)

        input_dir = workdir / "input"
        input_dir.mkdir(parents=True, exist_ok=True)
        input_prefix = f"DWF_omega_{config_start}_{config_end}_{config_inc}"
        wit_input_path = input_dir / f"{input_prefix}.in"

        return {
            "log_dir": str(log_dir),
            "separate_error_log": False,
            "job_name": job_params.get("job_name") or f"omega_{ensemble_id}",
            "ensemble_id": ensemble_id,
            "operation": "WIT_OMEGA",
            "run_dir": str(self._resolve_run_dir(ensemble, job_params)),
            "params": f"kappaL={kappa_l:.6f} kappaS={kappa_s:.6f}",
            "workdir": str(workdir),
            "env_setup": DEFAULT_WIT_ENV,
            "wit_exec_path": job_params.get("wit_exec_path") or DEFAULT_WIT_EXEC,
            "omp_num_threads": omp_num_threads,
            "wit_input_path": str(wit_input_path),
            "ogeom": " ".join(str(x) for x in ogeom),
            "lgeom": " ".join(str(x) for x in lgeom),
            "config_start": config_start,
            "config_end": config_end,
            "config_inc": config_inc,
            "batch_mode": batch_mode,
            "input_dir": str(input_dir),
            "cfg_placeholder": CFG_PLACEHOLDER,
            "seed_placeholder": SEED_PLACEHOLDER,
            "seed_ens_multiplier": SEED_ENS_MULTIPLIER,
            "seed_cfg_multiplier": SEED_CFG_MULTIPLIER,
            "seed_modulus": SEED_MODULUS,
            "_output_dir": str(workdir / "slurm"),
            "_output_prefix": f"omega_{config_start}_{config_end}",
            "_input_output_dir": str(input_dir),
            "_input_output_prefix": input_prefix,
        }


__all__ = ["OmegaContextBuilder", "OmegaInputContextBuilder"]
