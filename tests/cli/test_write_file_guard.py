"""Tests for generated-file overwrite guards and write error reporting."""

import argparse
from pathlib import Path

import pytest

from MDWFutils.cli.build_command import write_build_artifact
from MDWFutils.cli.commands.omega_script import OmegaCommand
from MDWFutils.exceptions import MDWFError

from tests.conftest import FakeBackend, make_ensemble

CONFIG_148 = "Configurations.first=148 Configurations.last=148"


def _make_args(**overrides):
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


def _backend(tmp_path):
    ens_dir = tmp_path / "b4.008_L16_T48"
    ens_dir.mkdir(parents=True, exist_ok=True)
    return FakeBackend({1: make_ensemble(ens_dir, ensemble_id=1)}), ens_dir


def test_existing_generated_files_are_not_overwritten_without_force(tmp_path, capsys):
    backend, ens_dir = _backend(tmp_path)
    cmd = OmegaCommand(backend=backend)

    assert cmd.execute(_make_args(input_params=CONFIG_148)) == 0
    input_path = ens_dir / "omega" / "DWF_omega.in"
    script_path = ens_dir / "omega" / "slurm" / "omega_148_148.sh"
    assert input_path.is_file()
    assert script_path.is_file()

    input_path.write_text("# sentinel input\n", encoding="utf-8")
    script_path.write_text("# sentinel script\n", encoding="utf-8")
    capsys.readouterr()

    rc = cmd.execute(_make_args(input_params=CONFIG_148))

    assert rc == 1
    err = capsys.readouterr().err
    assert "ERROR:" in err
    assert "already exists" in err
    assert "--force" in err
    assert "-o/--output-file" in err
    assert input_path.read_text(encoding="utf-8") == "# sentinel input\n"
    assert script_path.read_text(encoding="utf-8") == "# sentinel script\n"


def test_force_overwrites_existing_generated_files(tmp_path):
    backend, ens_dir = _backend(tmp_path)
    cmd = OmegaCommand(backend=backend)

    assert cmd.execute(_make_args(input_params=CONFIG_148)) == 0
    input_path = ens_dir / "omega" / "DWF_omega.in"
    script_path = ens_dir / "omega" / "slurm" / "omega_148_148.sh"
    input_path.write_text("# sentinel input\n", encoding="utf-8")
    script_path.write_text("# sentinel script\n", encoding="utf-8")

    rc = cmd.execute(_make_args(input_params=CONFIG_148, force=True))

    assert rc == 0
    assert input_path.read_text(encoding="utf-8") != "# sentinel input\n"
    assert script_path.read_text(encoding="utf-8") != "# sentinel script\n"
    assert input_path.read_text(encoding="utf-8").startswith("[Run name]")


def test_existing_output_file_requires_force(tmp_path, capsys):
    backend, _ = _backend(tmp_path)
    cmd = OmegaCommand(backend=backend)
    output_file = tmp_path / "custom_output.sh"
    output_file.write_text("# sentinel output\n", encoding="utf-8")

    rc = cmd.execute(_make_args(input_params=CONFIG_148, output_file=str(output_file)))

    assert rc == 1
    err = capsys.readouterr().err
    assert "already exists" in err
    assert str(output_file) in err
    assert output_file.read_text(encoding="utf-8") == "# sentinel output\n"

    rc = cmd.execute(
        _make_args(input_params=CONFIG_148, output_file=str(output_file), force=True)
    )

    assert rc == 0
    assert output_file.read_text(encoding="utf-8") != "# sentinel output\n"


def test_permission_error_is_reported_without_traceback(tmp_path, capsys, monkeypatch):
    backend, ens_dir = _backend(tmp_path)
    cmd = OmegaCommand(backend=backend)
    script_path = ens_dir / "omega" / "slurm" / "omega_148_148.sh"
    script_path.parent.mkdir(parents=True, exist_ok=True)
    script_path.write_text("# owned by another user\n", encoding="utf-8")

    real_write_text = Path.write_text

    def deny_script_write(self, *args, **kwargs):
        if self.resolve() == script_path.resolve():
            raise PermissionError(13, "Permission denied", str(self))
        return real_write_text(self, *args, **kwargs)

    monkeypatch.setattr(Path, "write_text", deny_script_write)

    rc = cmd.execute(_make_args(input_params=CONFIG_148, force=True))

    assert rc == 1
    out = capsys.readouterr()
    assert "Traceback" not in out.err
    assert out.err.startswith("ERROR: ")
    assert str(script_path) in out.err
    assert "permission denied" in out.err.lower()
    assert "perm_fix" in out.err
    assert script_path.read_text(encoding="utf-8") == "# owned by another user\n"


def test_write_file_raises_mdwf_error_on_permission_error(tmp_path, monkeypatch):
    backend, _ = _backend(tmp_path)
    cmd = OmegaCommand(backend=backend)
    ensemble = backend.get_ensemble(1)
    target = tmp_path / "out.sh"

    def deny_write(self, *args, **kwargs):
        raise PermissionError(13, "Permission denied", str(self))

    monkeypatch.setattr(Path, "write_text", deny_write)

    with pytest.raises(MDWFError, match="(?i)permission denied") as excinfo:
        cmd._write_file(ensemble, "echo hi\n", str(target), suffix=".sh", executable=True)

    assert str(target) in str(excinfo.value)
    assert not target.exists()


def test_write_build_artifact_permission_error_names_path(tmp_path, monkeypatch):
    target_dir = tmp_path / "scripts"
    context = {
        "_output_dir": str(target_dir),
        "_output_prefix": "build_demo",
        "_output_suffix": ".sh",
        "_executable": True,
    }

    def deny_write(self, *args, **kwargs):
        raise PermissionError(13, "Permission denied", str(self))

    monkeypatch.setattr(Path, "write_text", deny_write)

    with pytest.raises(MDWFError, match="(?i)permission denied") as excinfo:
        write_build_artifact("echo hi\n", context)

    assert str(target_dir / "build_demo.sh") in str(excinfo.value)
