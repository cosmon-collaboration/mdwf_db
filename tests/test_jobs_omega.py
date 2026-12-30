"""Tests for WIT Omega baryon (Strange_Baryons) job and input generation."""

import argparse
import os
import subprocess
from pathlib import Path

import pytest

from MDWFutils.cli.commands.omega_script import OmegaCommand
from MDWFutils.cli.components import ScriptGenerator
from MDWFutils.cli.introspect import get_command_metadata
from MDWFutils.exceptions import ValidationError
from MDWFutils.jobs.omega import (
    DEFAULT_WIT_EXEC,
    OmegaContextBuilder,
    OmegaInputContextBuilder,
    omega_propagator_seed,
)
from MDWFutils.jobs.registry import (
    get_input_builder,
    get_input_schema,
    get_job_builder,
    get_job_schema,
)

from tests.conftest import FakeBackend, make_ensemble

EXPECTED_OMEGA_IN = """\
[Run name]
name         coul

[Directories]
cnfg_dir     ../cnfg_coul/

[Configurations]
first        @CFG@
last         @CFG@
step         4

[Random number generator]
level        0
seed         3993

[Lattice parameters]
Ls           10
M5           1.0
b            1.75
c            0.75

[Boundary conditions]
type         APeri

[Witness]
no_prop      2
no_solver    1

[Solver 0]
solver       CG
nkv          24
isolv        1
nmr          3
ncy          3
nmx          2000

[Propagator 0]
Noise        Identity
Source       CG_Smeared_Wall
Dilution     SpinColor
pos          -1 -1 -1 -1
mom          0 0 0 0
twist        0 0 0
kappa        0.12439358129120538
mu           0.
Seed         @SEED@
idx_solver   0
res          1E-12
QuarkSmear   25 1 0

[Propagator 1]
Noise        Identity
Source       CG_Smeared_Wall
Dilution     SpinColor
pos          -1 -1 -1 -1
mom          0 0 0 0
twist        0 0 0
kappa        0.12277470841006753
mu           0.
Seed         @SEED@
idx_solver   0
res          1E-12
QuarkSmear   25 1 0

[AMA]
NEXACT       2
SLOPPY_PREC  1E-6
NHITS        1
NT           48

"""


def _make_args(**overrides) -> argparse.Namespace:
    base = {
        "ensemble": "1",
        "input_params": "",
        "job_params": "",
        "output_file": None,
        "params_variant": None,
        "no_defaults": False,
        "update": False,
        "force": False,
        "dry_run": False,
        "params": False,
    }
    base.update(overrides)
    return argparse.Namespace(**base)


def _andre_backend(tmp_path: Path, **physics_overrides) -> tuple[FakeBackend, Path]:
    ens_dir = tmp_path / "b4.008_L16_T48"
    ens_dir.mkdir(parents=True, exist_ok=True)
    physics = {
        "beta": 4.008,
        "b": 1.75,
        "Ls": 10,
        "mc": 0.8555,
        "ms": 0.0725,
        "ml": 0.0195,
        "L": 16,
        "T": 48,
    }
    physics.update(physics_overrides)
    ens = make_ensemble(ens_dir, ensemble_id=1, physics=physics)
    return FakeBackend({1: ens}), ens_dir


def test_omega_command_generates_exact_input_and_script(tmp_path, capsys):
    backend, ens_dir = _andre_backend(tmp_path)
    cmd = OmegaCommand(backend=backend)
    rc = cmd.execute(
        _make_args(input_params="Configurations.first=148 Configurations.last=152")
    )
    assert rc == 0

    out = capsys.readouterr().out
    assert "Generated WIT input:" in out

    input_path = ens_dir / "omega" / "input" / "DWF_omega_148_152_4.in"
    script_path = ens_dir / "omega" / "slurm" / "omega_148_152.sh"
    assert input_path.is_file()
    assert script_path.is_file()
    assert os.access(script_path, os.X_OK)

    assert input_path.read_text(encoding="utf-8") == EXPECTED_OMEGA_IN
    assert "[Exact Deflation]" not in input_path.read_text(encoding="utf-8")

    script = script_path.read_text(encoding="utf-8")
    assert "-o WIT_OMEGA -s RUNNING" in script
    assert f'EXEC="{DEFAULT_WIT_EXEC}"' in script
    assert "export OMP_NUM_THREADS=16" in script
    assert 'export QUDA_RESOURCE_PATH="$(pwd)"/../quda_resource' in script
    # per_config batch loop (default): loop bounds/step rendered from input params
    assert 'OUT="DATA/Omega_couln${CFG}.bin"' in script
    assert "[[ -f \"$OUT\" ]]" in script
    assert "for ((CFG=148; CFG<=152; CFG+=4)); do" in script
    assert "sed -e \"s/@CFG@/${CFG}/g\"" in script
    assert "-e \"s/@SEED@/${SEED}/g\"" in script
    assert f'CFG_INPUT="{ens_dir / "omega" / "input"}/DWF_omega_${{CFG}}.in"' in script
    assert "$BIND $EXEC -i \"${CFG_INPUT}\" -ogeom 1 1 1 4 -lgeom 16 16 16 12" in script
    assert "rng_seed.py" not in script

    syntax = subprocess.run(["bash", "-n", str(script_path)], capture_output=True, text=True)
    assert syntax.returncode == 0, syntax.stderr


def test_omega_cli_overrides_and_vector_formatting(tmp_path):
    backend, ens_dir = _andre_backend(tmp_path)
    cmd = OmegaCommand(backend=backend)
    rc = cmd.execute(
        _make_args(
            input_params=(
                "Configurations.first=100 Configurations.last=120 Configurations.step=8 "
                "Run_name.name=alt Directories.cnfg_dir=../custom_coul/ "
                "Random_number_generator.seed=42 Solver_0.nmx=4000 "
                "Propagator_0.QuarkSmear=30,2,1 Propagator_0.mom=1,0,0,0 "
                "Propagator_1.pos=0,0,0,0 Propagator_1.twist=0.5,0,0 "
                "AMA.NT=24 AMA.NEXACT=4"
            ),
            job_params="omp_num_threads=8",
        )
    )
    assert rc == 0

    text = (ens_dir / "omega" / "input" / "DWF_omega_100_120_8.in").read_text(encoding="utf-8")
    assert "[Run_name]" not in text
    assert "[Propagator_0]" not in text
    assert "[Solver_0]" not in text
    assert text.count("[Run name]") == 1
    assert "name         alt" in text
    assert "cnfg_dir     ../custom_coul/" in text
    assert "seed         42" in text
    assert "nmx          4000" in text
    assert "QuarkSmear   30 2 1" in text
    assert "mom          1 0 0 0" in text
    assert "pos          0 0 0 0" in text
    assert "twist        0.5 0 0" in text
    assert "NEXACT       4" in text
    assert "NT           24" in text

    script = (ens_dir / "omega" / "slurm" / "omega_100_120.sh").read_text(encoding="utf-8")
    assert "export OMP_NUM_THREADS=8" in script
    assert "for ((CFG=100; CFG<=120; CFG+=8)); do" in script


def test_omega_ama_nt_tracks_ensemble_T_by_default(tmp_path):
    backend, ens_dir = _andre_backend(tmp_path, L=32, T=64)
    cmd = OmegaCommand(backend=backend)
    rc = cmd.execute(
        _make_args(input_params="Configurations.first=40 Configurations.last=44")
    )
    assert rc == 0
    text = (ens_dir / "omega" / "input" / "DWF_omega_40_44_4.in").read_text(encoding="utf-8")
    assert "NT           64" in text


def test_omega_defaults_update_and_dry_run(tmp_path):
    backend, ens_dir = _andre_backend(tmp_path)
    cmd = OmegaCommand(backend=backend)

    rc = cmd.execute(
        _make_args(
            input_params="Propagator_0.QuarkSmear=15,2,0 AMA.SLOPPY_PREC=1E-5",
            job_params="omp_num_threads=8",
            update=True,
        )
    )
    assert rc == 0
    assert not (ens_dir / "omega").exists()

    saved = backend.get_ensemble_defaults(1, "omega-script", "default")
    assert saved["input_params"]["Propagator_0.QuarkSmear"] == "15,2,0"
    assert saved["input_params"]["AMA.SLOPPY_PREC"] == "1E-5"
    assert "AMA.NT" not in saved["input_params"]
    assert "Configurations.first" not in saved["input_params"]
    assert "Configurations.last" not in saved["input_params"]
    assert saved["job_params"]["omp_num_threads"] == "8"

    assert cmd.execute(_make_args(dry_run=True)) == 0
    assert not (ens_dir / "omega").exists()

    assert (
        cmd.execute(
            _make_args(input_params="Configurations.first=148 Configurations.last=148")
        )
        == 0
    )
    text = (ens_dir / "omega" / "input" / "DWF_omega_148_148_4.in").read_text(encoding="utf-8")
    assert "QuarkSmear   15 2 0" in text
    assert "SLOPPY_PREC  1E-5" in text
    script = (ens_dir / "omega" / "slurm" / "omega_148_148.sh").read_text(encoding="utf-8")
    assert "export OMP_NUM_THREADS=8" in script
    assert "for ((CFG=148; CFG<=148; CFG+=4)); do" in script


def test_omega_direct_builders_and_script_generator(tmp_path):
    backend, ens_dir = _andre_backend(tmp_path)
    minimal_input = {"Configurations.first": 148, "Configurations.last": 148}

    job_ctx = OmegaContextBuilder().build(backend, 1, job_params={}, input_params=minimal_input)
    assert job_ctx["operation"] == "WIT_OMEGA"
    assert job_ctx["workdir"] == str(ens_dir / "omega")
    assert job_ctx["omp_num_threads"] == 16
    assert job_ctx["batch_mode"] == "per_config"

    rendered = ScriptGenerator(backend).generate_input(1, "omega_input", minimal_input)
    assert rendered == EXPECTED_OMEGA_IN


def test_omega_single_batch_mode_renders_legacy_input_and_script(tmp_path):
    backend, ens_dir = _andre_backend(tmp_path)
    cmd = OmegaCommand(backend=backend)
    rc = cmd.execute(
        _make_args(
            input_params="Configurations.first=148 Configurations.last=152",
            job_params="batch_mode=single",
        )
    )
    assert rc == 0

    input_path = ens_dir / "omega" / "input" / "DWF_omega_148_152_4.in"
    script_path = ens_dir / "omega" / "slurm" / "omega_148_152.sh"

    text = input_path.read_text(encoding="utf-8")
    assert "first        148" in text
    assert "last         152" in text
    assert "Seed         1734" in text
    assert "@CFG@" not in text
    assert "@SEED@" not in text

    script = script_path.read_text(encoding="utf-8")
    assert f"srun -n 4 $BIND $EXEC -i {input_path} -ogeom 1 1 1 4 -lgeom 16 16 16 12" in script
    assert "run_config" not in script
    assert "DATA/Omega_couln" not in script

    syntax = subprocess.run(["bash", "-n", str(script_path)], capture_output=True, text=True)
    assert syntax.returncode == 0, syntax.stderr


def test_omega_propagator_seed_is_deterministic_and_config_dependent():
    assert omega_propagator_seed(1, 148) == omega_propagator_seed(1, 148)
    assert omega_propagator_seed(1, 148) != omega_propagator_seed(1, 152)
    assert omega_propagator_seed(1, 148) != omega_propagator_seed(2, 148)
    assert 1 <= omega_propagator_seed(1, 148) <= 2147483647
    assert 1 <= omega_propagator_seed(999, 9999) <= 2147483647


def test_omega_per_config_input_uses_placeholders(tmp_path):
    backend, _ = _andre_backend(tmp_path)
    ctx = OmegaInputContextBuilder().build(
        backend,
        1,
        job_params={"batch_mode": "per_config"},
        input_params={"Configurations.first": 148, "Configurations.last": 152},
    )
    flat = {
        entry["key"]: entry["value"]
        for section in ctx["sections"]
        for entry in section["entries"]
    }
    assert flat["first"] == "@CFG@"
    assert flat["last"] == "@CFG@"
    assert flat["step"] == "4"
    assert flat["Seed"] == "@SEED@"


@pytest.mark.parametrize(
    "job_params,input_params,match",
    [
        ({}, {"Configurations.first": 160, "Configurations.last": 148}, "Configurations.last"),
        ({}, {"Configurations.first": 148, "Configurations.last": 148, "Configurations.step": 0}, "Configurations.step"),
        ({"omp_num_threads": 0}, {"Configurations.first": 148, "Configurations.last": 148}, "omp_num_threads"),
    ],
)
def test_omega_job_validation_errors(tmp_path, job_params, input_params, match):
    backend, _ = _andre_backend(tmp_path)
    with pytest.raises(ValidationError, match=match):
        OmegaContextBuilder().build(backend, 1, job_params=job_params, input_params=input_params)


def test_omega_rejects_invalid_solver_index(tmp_path):
    backend, _ = _andre_backend(tmp_path)
    with pytest.raises(ValidationError, match="Propagator_1.idx_solver"):
        OmegaInputContextBuilder().build(
            backend,
            1,
            input_params={
                "Configurations.first": 148,
                "Configurations.last": 148,
                "Propagator_1.idx_solver": 1,
            },
        )


def test_omega_missing_masses_raises(tmp_path):
    ens_dir = tmp_path / "missing_ms"
    ens_dir.mkdir()
    ens = make_ensemble(ens_dir, ensemble_id=1)
    del ens["physics"]["ms"]
    backend = FakeBackend({1: ens})
    with pytest.raises(ValidationError, match="ms"):
        OmegaContextBuilder().build(
            backend,
            1,
            job_params={},
            input_params={"Configurations.first": 148, "Configurations.last": 148},
        )


def test_omega_registry_and_introspect():
    assert get_job_builder("omega").type_name == "omega"
    assert get_input_builder("omega_input").type_name == "omega_input"

    job_schema, _ = get_job_schema("omega")
    assert any(p.name == "omp_num_threads" for p in job_schema)
    input_schema = get_input_schema("omega_input")
    assert any(p.name == "Propagator_0.QuarkSmear" for p in input_schema)

    commands = get_command_metadata()
    meta = commands["omega-script"]
    assert meta["type"] == "base_command"
    input_names = {p["name"] for p in meta["input_params"]}
    job_names = {p["name"] for p in meta["job_params"]}
    assert "Propagator_0.QuarkSmear" in input_names
    assert "AMA.SLOPPY_PREC" in input_names
    assert "omp_num_threads" in job_names
