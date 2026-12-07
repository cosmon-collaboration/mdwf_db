"""Tests for mdwf_db scan configuration metadata preservation."""

from types import SimpleNamespace

from MDWFutils.cli.commands import scan_configs as scan_cmd

from tests.conftest import FakeBackend, make_ensemble


def _write_cfgs(ens_dir, numbers):
    cnfg_dir = ens_dir / "cnfg"
    cnfg_dir.mkdir(exist_ok=True)
    for num in numbers:
        (cnfg_dir / f"ckpoint_EODWF_lat.{num}").write_bytes(b"")


def test_scan_update_preserves_thermalized_and_extra_fields(monkeypatch, tmp_path, capsys):
    _write_cfgs(tmp_path, [100, 104, 108, 112])
    ens = make_ensemble(tmp_path, ensemble_id=1)
    ens["configurations"] = {
        "first": 100,
        "last": 108,
        "increment": 4,
        "total": 3,
        "config_list": [100, 104, 108],
        "thermalized": 104,
        "notes": "keep me",
    }
    backend = FakeBackend({1: ens})
    monkeypatch.setattr(scan_cmd, "get_backend_for_args", lambda args: backend)

    assert scan_cmd.do_scan(SimpleNamespace(ensemble="1", force=False)) == 0
    stored = backend.get_ensemble(1)["configurations"]
    assert stored["first"] == 100
    assert stored["last"] == 112
    assert stored["increment"] == 4
    assert stored["total"] == 4
    assert stored["config_list"] == [100, 104, 108, 112]
    assert stored["thermalized"] == 104
    assert stored["notes"] == "keep me"

    # Re-scanning with --force also keeps thermalized intact
    capsys.readouterr()
    assert scan_cmd.do_scan(SimpleNamespace(ensemble="1", force=True)) == 0
    assert backend.get_ensemble(1)["configurations"]["thermalized"] == 104
    assert "thermalization threshold not set" not in capsys.readouterr().out


def test_scan_update_without_thermalized_does_not_add_key(monkeypatch, tmp_path):
    _write_cfgs(tmp_path, [10, 14])
    ens = make_ensemble(tmp_path, ensemble_id=1)
    ens["configurations"] = {}
    backend = FakeBackend({1: ens})
    monkeypatch.setattr(scan_cmd, "get_backend_for_args", lambda args: backend)

    assert scan_cmd.do_scan(SimpleNamespace(ensemble="1", force=False)) == 0
    stored = backend.get_ensemble(1)["configurations"]
    assert stored == {
        "first": 10,
        "last": 14,
        "increment": 4,
        "total": 2,
        "config_list": [10, 14],
    }
    assert "thermalized" not in stored
