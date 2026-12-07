"""Tests for Omega baryon scanning, Creader parsing, ingestion, status, scan, and export."""

import csv
import json
import subprocess
from types import SimpleNamespace

import numpy as np
import pytest

from MDWFutils.cli.commands import ingest as ingest_cmd
from MDWFutils.cli.commands import query as query_cmd
from MDWFutils.cli.commands import scan_configs as scan_cmd
from MDWFutils.cli.commands import status as status_cmd
from MDWFutils.cli.writers import expand_fields, prepare_omega_data, write_data
from MDWFutils.parsers.omega import OmegaParser
from MDWFutils.scanners.omega import OmegaScanner

from tests.conftest import FakeBackend, make_ensemble

SAMPLE_CREADER_STDOUT = """\
Read and computed checksums agree
Ngsrc 1 | Ngsnk 2
Gsrc = 0 | Gsnk = 0 | Px = 0.000000 | Py = 0.000000 | Pz = 0.000000
Match :: Momlist 0.000000 0.000000 0.000000

CORR_0,0 0 -2.698111466405e+01 1.798367267024e-02
CORR_0,0 1 -2.143167824168e+02 2.310205461631e-01
CORR_0,0 2 -3.766753382892e+01 7.527873654418e-02
"""

INVALID_INDEX_STDOUT = """\
Specified Gsrc >= Ngsrc 1 >= 1
Read and computed checksums agree
Ngsrc 1 | Ngsnk 2
Gsrc = 1 | Gsnk = 0 | Px = 0.000000 | Py = 0.000000 | Pz = 0.000000
"""


def test_omega_scanner_matches_exact_pattern_and_ignores_backups(tmp_path):
    data_dir = tmp_path / "omega" / "DATA"
    data_dir.mkdir(parents=True)
    (data_dir / "Omega_couln152.bin").write_bytes(b"")
    (data_dir / "Omega_couln148.bin").write_bytes(b"")
    (data_dir / "Omega_couln148.og.bin").write_bytes(b"")
    (data_dir / "Omega_ckn148.bin").write_bytes(b"")
    (data_dir / "notes.txt").write_text("ignore")
    (data_dir / "Omega_couln156.bin").mkdir()

    results = OmegaScanner().scan(tmp_path)
    assert [r.config_number for r in results] == [148, 152]
    assert results[0].file_path == data_dir / "Omega_couln148.bin"
    assert results[0].metadata["files"]["omega"] == str(data_dir / "Omega_couln148.bin")


def test_omega_scanner_empty_when_dir_missing(tmp_path):
    assert OmegaScanner().scan(tmp_path) == []


def test_omega_parser_extracts_real_part_and_provenance(monkeypatch, tmp_path):
    bin_path = tmp_path / "Omega_couln148.bin"
    bin_path.write_bytes(b"")
    captured = {}

    def fake_run(cmd, capture_output, text, check):
        captured["cmd"] = cmd
        return SimpleNamespace(stdout=SAMPLE_CREADER_STDOUT, stderr="")

    monkeypatch.setattr(subprocess, "run", fake_run)

    parser = OmegaParser(
        creader_path="/opt/Creader",
        ensemble_physics={"ml": 0.0195, "ms": 0.0725, "mc": 0.8555},
    )
    meta = {"files": {"omega": str(bin_path)}}
    data = parser.parse(bin_path, meta)

    assert captured["cmd"] == ["/opt/Creader", str(bin_path), "0,0,0,0,0"]
    assert data == {
        "omega": pytest.approx(
            [-26.98111466405, -214.3167824168, -37.66753382892]
        )
    }
    assert meta["metadata"]["source_files"] == ["Omega_couln148.bin"]
    assert meta["metadata"]["creader_indices"] == "0,0,0,0,0"
    assert meta["metadata"]["masses"] == {"ml": 0.0195, "ms": 0.0725}


def test_omega_parser_requires_creader_path(monkeypatch):
    monkeypatch.delenv("MDWF_CREADER_PATH", raising=False)
    monkeypatch.setattr(OmegaParser, "NERSC_CREADER", "/nonexistent/Creader")
    with pytest.raises(ValueError, match="MDWF_CREADER_PATH"):
        OmegaParser()


def test_omega_parser_rejects_empty_corr_output(monkeypatch, tmp_path):
    bin_path = tmp_path / "Omega_couln148.bin"
    bin_path.write_bytes(b"")
    monkeypatch.setattr(
        subprocess,
        "run",
        lambda *a, **kw: SimpleNamespace(stdout=INVALID_INDEX_STDOUT, stderr=""),
    )
    parser = OmegaParser(creader_path="/opt/Creader", indices="1,0,0,0,0")
    with pytest.raises(ValueError, match="No CORR lines"):
        parser.parse(bin_path, {})


def test_omega_parser_wraps_subprocess_failure(monkeypatch, tmp_path):
    bin_path = tmp_path / "Omega_couln148.bin"
    bin_path.write_bytes(b"")

    def boom(*a, **kw):
        raise subprocess.CalledProcessError(1, "/opt/Creader")

    monkeypatch.setattr(subprocess, "run", boom)
    parser = OmegaParser(creader_path="/opt/Creader")
    with pytest.raises(ValueError, match="Failed to run creader"):
        parser.parse(bin_path, {})


def test_ingest_omega_and_ingest_all(monkeypatch, tmp_path, capsys):
    data_dir = tmp_path / "omega" / "DATA"
    data_dir.mkdir(parents=True)
    (data_dir / "Omega_couln148.bin").write_bytes(b"")
    (data_dir / "Omega_couln152.bin").write_bytes(b"")
    (data_dir / "Omega_couln148.og.bin").write_bytes(b"")

    backend = FakeBackend()
    eid = backend.add_ensemble(str(tmp_path), {"ml": 0.0195, "ms": 0.0725, "mc": 0.8555})

    monkeypatch.setattr(ingest_cmd, "get_backend_for_args", lambda args: backend)
    monkeypatch.setattr(
        OmegaParser, "_parse_creader_output", lambda self, fp, idx: [-27.0, -214.0]
    )

    dry_args = SimpleNamespace(
        ensemble=str(eid), creader="/bin/true", overwrite=False, clear=False, dry_run=True
    )
    assert ingest_cmd.IngestOmegaCommand().execute(dry_args) == 0
    assert "Would ingest 2 configs, skip 0" in capsys.readouterr().out
    assert backend.measurements == {}

    run_args = SimpleNamespace(
        ensemble=str(eid), creader="/bin/true", overwrite=False, clear=False, dry_run=False
    )
    assert ingest_cmd.IngestOmegaCommand().execute(run_args) == 0
    assert "Ingested 2 configs, skipped 0" in capsys.readouterr().out
    assert backend.get_measured_configs(eid, "omega") == [148, 152]

    # Re-running skips existing
    assert ingest_cmd.IngestOmegaCommand().execute(run_args) == 0
    assert "Ingested 0 configs, skipped 2" in capsys.readouterr().out

    # ingest all picks up omega with overwrite
    all_args = SimpleNamespace(
        ensemble=str(eid), creader="/bin/true", overwrite=True, clear=False, dry_run=False
    )
    assert ingest_cmd.IngestAllCommand().execute(all_args) == 0
    out = capsys.readouterr().out
    assert "omega: ingested 2, skipped 0" in out


def test_scan_and_status_report_omega(monkeypatch, tmp_path, capsys):
    cnfg_dir = tmp_path / "cnfg"
    cnfg_dir.mkdir()
    for cfg in (148, 152, 156):
        (cnfg_dir / f"ckpoint_EODWF_lat.{cfg}").write_bytes(b"")

    omega_dir = tmp_path / "omega" / "DATA"
    omega_dir.mkdir(parents=True)
    (omega_dir / "Omega_couln148.bin").write_bytes(b"")
    (omega_dir / "Omega_couln152.bin").write_bytes(b"")

    ens = make_ensemble(tmp_path, ensemble_id=1)
    ens["configurations"] = {
        "first": 148,
        "last": 156,
        "increment": 4,
        "total": 3,
        "config_list": [148, 152, 156],
        "thermalized": 148,
    }
    backend = FakeBackend({1: ens})
    backend.add_measurement(1, 148, "omega", {"omega": [-27.0, -214.0]})

    monkeypatch.setattr(scan_cmd, "get_backend_for_args", lambda args: backend)
    assert scan_cmd.do_scan(SimpleNamespace(ensemble="1", force=False)) == 0
    scan_out = capsys.readouterr().out
    assert "omega" in scan_out
    assert "1 ingested,    1 pending  [152]" in scan_out
    assert "omega: 1 thermalized configs have no files: [156]" in scan_out

    monkeypatch.setattr(status_cmd, "get_backend_for_args", lambda args: backend)
    monkeypatch.setattr(
        status_cmd, "resolve_ensemble_from_args", lambda args, backend=None: (1, backend.get_ensemble(1))
    )

    # Detail view
    detail_args = SimpleNamespace(
        ensemble=["1"], sort_by_id=False, dir=False, op=None,
        missing=None, measured=None, cfg_range=None, measurements=None, variant="ensemble",
    )
    assert status_cmd.do_status(detail_args) == 0
    detail_out = capsys.readouterr().out
    assert "omega:\n    Measured: 1/3 configs" in detail_out

    # --measured omega
    measured_args = SimpleNamespace(**{**vars(detail_args), "measured": "omega"})
    assert status_cmd.do_status(measured_args) == 0
    assert capsys.readouterr().out.strip() == "148"

    # --missing omega
    missing_args = SimpleNamespace(**{**vars(detail_args), "missing": "omega"})
    assert status_cmd.do_status(missing_args) == 0
    assert "152, 156" in capsys.readouterr().out

    # --measurements all keeps canonical column order (meson2pt variants before omega)
    backend.add_measurement(
        1, 148, "meson2pt_ms0.1", {"mesons": {"eta_s": {"PP": [1.0], "AP": [0.2]}}}
    )
    table_args = SimpleNamespace(**{**vars(detail_args), "ensemble": None, "measurements": ["all"]})
    assert status_cmd.do_status(table_args) == 0
    header_line = capsys.readouterr().out.splitlines()[0]
    assert header_line.index("gauge_obs_MEASURED") < header_line.index("mres_MEASURED")
    assert header_line.index("mres_MEASURED") < header_line.index("meson2pt_MEASURED")
    assert header_line.index("meson2pt_MEASURED") < header_line.index("meson2pt_ms0.1_MEASURED")
    assert header_line.index("meson2pt_ms0.1_MEASURED") < header_line.index("omega_MEASURED")

    # --measurements omega
    omega_table_args = SimpleNamespace(**{**vars(detail_args), "ensemble": None, "measurements": ["omega"]})
    assert status_cmd.do_status(omega_table_args) == 0
    omega_header = capsys.readouterr().out.splitlines()[0]
    assert "omega_MEASURED" in omega_header
    assert "meson2pt_MEASURED" not in omega_header


def test_omega_writers_and_query_all_preserve_separate_hdf5_groups(monkeypatch, tmp_path, capsys):
    h5py = pytest.importorskip("h5py")

    assert expand_fields(None, "omega") == {"omega"}
    assert expand_fields(["omega", "unknown"], "omega") == {"omega"}

    prepared = prepare_omega_data(
        [
            {"config_number": 152, "data": {"omega": [-2.0, -4.0]}},
            {"config_number": 148, "data": {"omega": [-1.0, -3.0]}},
        ]
    )
    assert prepared == {"cfgs": [148, 152], "omega": [[-1.0, -3.0], [-2.0, -4.0]]}

    # CSV and JSON exports
    csv_out = tmp_path / "omega.csv"
    write_data({"ens1": {"omega": prepared}}, csv_out, "omega")
    with open(csv_out, newline="") as fh:
        rows = list(csv.DictReader(fh))
    assert len(rows) == 4
    assert rows[0] == {"ensemble": "ens1", "cfg": "148", "t": "0", "omega": "-1.0"}
    assert rows[3] == {"ensemble": "ens1", "cfg": "152", "t": "1", "omega": "-4.0"}

    json_out = tmp_path / "omega.json"
    write_data({"ens1": {"omega": prepared}}, json_out, "omega")
    assert json.loads(json_out.read_text())["ens1"]["omega"]["cfgs"] == [148, 152]

    # Query omega + query all into HDF5 without colliding with meson2pt unitary/cfgs
    ens = make_ensemble(tmp_path, ensemble_id=1, nickname="ens1")
    ens["configurations"]["thermalized"] = 100
    ens["configurations"]["config_list"] = [100, 148, 152]
    backend = FakeBackend({1: ens})
    backend.add_measurement(
        1, 100, "meson2pt", {"mesons": {"pion": {"PP": [1.0, 0.5], "AP": [0.2, 0.1]}}}
    )
    backend.add_measurement(1, 148, "omega", {"omega": [-27.0, -214.0]})
    backend.add_measurement(1, 152, "omega", {"omega": [-26.0, -210.0]})

    monkeypatch.setattr(query_cmd, "get_backend_for_args", lambda args: backend)

    # --list-fields
    assert query_cmd.QueryOmegaCommand().execute(SimpleNamespace(list_fields=True)) == 0
    assert "Omega baryon correlator" in capsys.readouterr().out

    # stdout summary
    stdout_args = SimpleNamespace(
        list_fields=False, ensemble=["1"], output=None, fields=None,
        cfg_range=None, cfg_inc=None, cfg_list=None, include_pretherm=False,
    )
    assert query_cmd.QueryOmegaCommand().execute(stdout_args) == 0
    assert "Omega for ens1: 2 configs" in capsys.readouterr().out

    # query all HDF5 keeps /ens1/unitary/cfgs and /ens1/omega/cfgs independent
    h5_out = tmp_path / "all.h5"
    all_args = SimpleNamespace(
        list_fields=False, ensemble=["1"], output=h5_out,
        cfg_range=None, cfg_inc=None, cfg_list=None, include_pretherm=False,
    )
    assert query_cmd.QueryAllCommand().execute(all_args) == 0

    with h5py.File(h5_out, "r") as f5:
        assert list(f5["ens1/unitary/cfgs"][:]) == [100]
        assert list(f5["ens1/omega/cfgs"][:]) == [148, 152]
        assert list(f5["ens1/omega/config_list"][:]) == [100, 148, 152]
        np.testing.assert_allclose(
            f5["ens1/omega/omega"][:], [[-27.0, -214.0], [-26.0, -210.0]]
        )


@pytest.mark.parametrize(
    "argv,expected",
    [
        (["coulomb-script", "-h"], ["OUTPUTS:", "cnfg_coul/glu_coul.in", "EXAMPLES:"]),
        (["coulomb", "-h"], ["coulomb-script", "config_start="]),
        (["omega-script", "-h"], ["OUTPUTS:", "omega/DWF_omega.in", "comma-separated", "EXAMPLES:"]),
        (["omega", "-h"], ["omega-script", "Configurations.first="]),
        (["ingest", "omega", "-h"], ["0,0,0,0,0", "EXAMPLES:", "mdwf_db ingest omega"]),
        (["query", "omega", "-h"], ["HDF5 LAYOUT:", "/{ensemble}/omega/cfgs", "EXAMPLES:"]),
    ],
)
def test_cli_help_includes_usage_examples(monkeypatch, capsys, argv, expected):
    import sys
    from MDWFutils.cli.main import main

    monkeypatch.setattr(sys, "argv", ["mdwf_db", *argv])
    with pytest.raises(SystemExit) as exc:
        main()
    assert exc.value.code == 0
    out = capsys.readouterr().out
    for token in expected:
        assert token in out
    if argv[:2] == ["ingest", "omega"]:
        monkeypatch.setattr(sys, "argv", ["mdwf_db", "ingest", "mres", "-h"])
        with pytest.raises(SystemExit):
            main()
        assert "Omega baryon" not in capsys.readouterr().out

