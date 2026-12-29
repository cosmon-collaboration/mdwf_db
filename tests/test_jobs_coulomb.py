tests/test_jobs_coulomb.py"""Tests for GLU Coulomb gauge-fixing generation and smear.j2 loop/exit fixes."""

import argparse
import os
import subprocess
from pathlib import Path

import pytest

from MDWFutils.cli.commands.coulomb_script import CoulombCommand
from MDWFutils.cli.introspect import get_command_metadata
from MDWFutils.exceptions import ValidationError
from MDWFutils.jobs.coulomb import CoulombContextBuilder
from MDWFutils.jobs.registry import get_job_builder, get_job_schema
from MDWFutils.jobs.smear import SmearContextBuilder
from MDWFutils.templates.loader import TemplateLoader
from MDWFutils.templates.renderer import TemplateRenderer

from tests.conftest import FakeBackend, make_ensemble

EXPECTED_GLU_COUL_IN = """\
MODE = GAUGE_FIXING
HEADER = CERN
    DIM_0 = 16
    DIM_1 = 16
    DIM_2 = 16
    DIM_3 = 48
CONFNO = 148
RANDOM_TRANSFORM = NO
SEED = 0
GFTYPE = COULOMB
    GF_TUNE = 0.09
    ACCURACY = 14
    MAX_ITERS = 650
CUTTYPE = GLUON_PROPS
FIELD_DEFINITION = LINEAR
    MOM_CUT = CYLINDER_CUT
    MAX_T = 7
    MAXMOM = 4
    CYL_WIDTH = 2.0
    ANGLE = 60
    OUTPUT = ./
SMEARTYPE = STOUT
    DIRECTION = ALL
    SMITERS = 8
    ALPHA1 = 0.75
    ALPHA2 = 0.4
    ALPHA3 = 0.2
U1_MEAS = U1_RECTANGLE
    U1_ALPHA = 0.07957753876221914
    U1_CHARGE = -1.0
CONFIG_INFO = 2+1DWF_b2.25_TEST
    STORAGE = CERN
BETA = 6.0
    ITERS = 1500
    MEASURE = 1
    OVER_ITERS = 4
    SAVE = 25
    THERM = 100"""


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


def _andre_backend(tmp_path: Path) -> tuple[FakeBackend, Path]:
    ens_dir = tmp_path / "b4.008_L16_T48"
    ens_dir.mkdir(parents=True, exist_ok=True)
    ens = make_ensemble(
        ens_dir,
        ensemble_id=1,
        physics={"beta": 4.008, "L": 16, "T": 48, "Ls": 10, "b": 1.75},
    )
    return FakeBackend({1: ens}), ens_dir


def test_coulomb_command_generates_exact_input_and_script(tmp_path):
    backend, ens_dir = _andre_backend(tmp_path)
    cmd = CoulombCommand(backend=backend)
    rc = cmd.execute(_make_args(job_params="config_start=148 config_end=148"))
    assert rc == 0

    input_path = ens_dir / "cnfg_coul" / "glu_coul.in"
    script_path = ens_dir / "cnfg_coul" / "slurm" / "coulomb_148_148.sh"
    assert input_path.is_file()
    assert script_path.is_file()
    assert os.access(script_path, os.X_OK)

    assert input_path.read_text(encoding="utf-8") == EXPECTED_GLU_COUL_IN

    script = script_path.read_text(encoding="utf-8")
    assert "-o GLU_COULOMB -s RUNNING" in script
    assert "JOB_FAILED=0" in script
    assert "for((cnf=148; cnf<=148; cnf+=$mxcnf)); do" in script
    assert f'out_cfg="{ens_dir / "cnfg_coul"}/couln${{c}}"' in script
    assert f'-i "{input_path}"' in script

    syntax = subprocess.run(["bash", "-n", str(script_path)], capture_output=True, text=True)
    assert syntax.returncode == 0, syntax.stderr


def test_coulomb_builder_direct_call_and_custom_prefix(tmp_path):
    backend, ens_dir = _andre_backend(tmp_path)
    ctx = CoulombContextBuilder().build(
        backend,
        1,
        job_params={"config_start": 100, "config_end": 120, "output_prefix": "gf"},
    )
    assert ctx["operation"] == "GLU_COULOMB"
    assert ctx["prefix_for_files"] == "gf"
    assert ctx["coul_dir"] == str(ens_dir / "cnfg_coul")
    assert ctx["gftype"] == "COULOMB"
    assert ctx["gf_tune"] == "0.09"
    assert ctx["accuracy"] == "14"
    assert ctx["max_iters"] == "650"


def test_coulomb_config_dir_default_and_override(tmp_path):
    backend, ens_dir = _andre_backend(tmp_path)

    # Default input config directory is <run_dir>/cnfg_STOUT8
    ctx = CoulombContextBuilder().build(
        backend, 1, job_params={"config_start": 100, "config_end": 120}
    )
    assert ctx["config_dir"] == str(ens_dir / "cnfg_STOUT8")

    # Relative override resolves against the run directory
    ctx = CoulombContextBuilder().build(
        backend,
        1,
        job_params={"config_start": 100, "config_end": 120, "config_dir": "cnfg"},
    )
    assert ctx["config_dir"] == str(ens_dir / "cnfg")

    # Absolute override is used as-is
    ctx = CoulombContextBuilder().build(
        backend,
        1,
        job_params={
            "config_start": 100,
            "config_end": 120,
            "config_dir": str(tmp_path / "elsewhere"),
        },
    )
    assert ctx["config_dir"] == str(tmp_path / "elsewhere")


def test_coulomb_script_renders_overridden_config_dir(tmp_path):
    backend, ens_dir = _andre_backend(tmp_path)
    cmd = CoulombCommand(backend=backend)
    rc = cmd.execute(
        _make_args(
            job_params="config_start=148 config_end=148 config_dir=cnfg_STOUT3"
        )
    )
    assert rc == 0
    script = (ens_dir / "cnfg_coul" / "slurm" / "coulomb_148_148.sh").read_text(
        encoding="utf-8"
    )
    assert f'in_cfg="{ens_dir / "cnfg_STOUT3"}/' in script


def test_coulomb_defaults_update_and_dry_run(tmp_path):
    backend, ens_dir = _andre_backend(tmp_path)
    cmd = CoulombCommand(backend=backend)

    # Partial update stores storable defaults and skips generation
    rc = cmd.execute(
        _make_args(
            input_params="GF_TUNE=0.12 MAX_ITERS=900",
            job_params="nsim=4",
            update=True,
        )
    )
    assert rc == 0
    assert not (ens_dir / "cnfg_coul").exists()

    saved = backend.get_ensemble_defaults(1, "coulomb-script", "default")
    assert saved["input_params"]["MODE"] == "GAUGE_FIXING"
    assert saved["input_params"]["GF_TUNE"] == "0.12"
    assert saved["input_params"]["MAX_ITERS"] == "900"
    assert saved["job_params"]["nsim"] == "4"
    assert "config_start" not in saved["job_params"]
    assert "config_end" not in saved["job_params"]

    # Dry-run without required config range succeeds and writes nothing
    assert cmd.execute(_make_args(dry_run=True)) == 0
    assert not (ens_dir / "cnfg_coul").exists()

    # Subsequent generation reloads saved defaults
    assert cmd.execute(_make_args(job_params="config_start=148 config_end=148")) == 0
    text = (ens_dir / "cnfg_coul" / "glu_coul.in").read_text(encoding="utf-8")
    assert "GF_TUNE = 0.12" in text
    assert "MAX_ITERS = 900" in text
    script = (ens_dir / "cnfg_coul" / "slurm" / "coulomb_148_148.sh").read_text(encoding="utf-8")
    assert "NSIM=4" in script


@pytest.mark.parametrize(
    "job_params,match",
    [
        ({"config_start": 200, "config_end": 100}, "config_end must be >= config_start"),
        ({"config_start": 100, "config_end": 100, "config_inc": 0}, "config_inc must be >= 1"),
        ({"config_start": 100, "config_end": 100, "nsim": 0}, "nsim must be >= 1"),
    ],
)
def test_coulomb_validation_errors(tmp_path, job_params, match):
    backend, _ = _andre_backend(tmp_path)
    with pytest.raises(ValidationError, match=match):
        CoulombContextBuilder().build(backend, 1, job_params=job_params)


def test_coulomb_missing_lt_raises(tmp_path):
    ens_dir = tmp_path / "missing_lt"
    ens_dir.mkdir()
    ens = make_ensemble(ens_dir, ensemble_id=1)
    del ens["physics"]["T"]
    backend = FakeBackend({1: ens})
    with pytest.raises(ValidationError, match="L/T"):
        CoulombContextBuilder().build(
            backend, 1, job_params={"config_start": 100, "config_end": 100}
        )


def test_coulomb_registry_and_introspect():
    assert get_job_builder("coulomb").type_name == "coulomb"
    job_schema, input_schema = get_job_schema("coulomb")
    assert any(p.name == "nsim" for p in job_schema)
    mode_param = next(p for p in input_schema if p.name == "MODE")
    assert mode_param.default == "GAUGE_FIXING"

    commands = get_command_metadata()
    meta = commands["coulomb-script"]
    assert meta["type"] == "base_command"
    meta_mode = next(p for p in meta["input_params"] if p["name"] == "MODE")
    assert meta_mode["default"] == "GAUGE_FIXING"


def test_smear_template_initializes_job_failed_and_uses_inclusive_loop(tmp_path):
    backend, _ = _andre_backend(tmp_path)
    ctx = SmearContextBuilder().build(
        backend,
        1,
        job_params={"config_start": 148, "config_end": 148},
        input_params={"SMEARTYPE": "STOUT", "SMITERS": 8},
    )
    rendered = TemplateRenderer(TemplateLoader()).render("slurm/smear.j2", ctx)
    assert "JOB_FAILED=0" in rendered
    assert "for((cnf=148; cnf<=148; cnf+=$mxcnf)); do" in rendered

    script_file = tmp_path / "smear.sh"
    script_file.write_text(rendered, encoding="utf-8")
    syntax = subprocess.run(["bash", "-n", str(script_file)], capture_output=True, text=True)
    assert syntax.returncode == 0, syntax.stderr
