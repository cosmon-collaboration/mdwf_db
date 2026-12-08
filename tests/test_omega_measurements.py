"""Tests for Omega baryon scanning, Creader parsing, ingestion, status, scan, and export."""

import csv
import json
import subprocess
import sys
from types import SimpleNamespace

import numpy as np
import pytest

from MDWFutils.cli.commands import ingest as ingest_cmd
from MDWFutils.cli.commands import query as query_cmd
from MDWFutils.cli.commands import scan_configs as scan_cmd
from MDWFutils.cli.commands import status as status_cmd
from MDWFutils.cli.main import main
from MDWFutils.cli.writers import expand_fields, prepare_omega_data, write_data
from MDWFutils.parsers.omega import OmegaParser
from MDWFutils.scanners.omega import OmegaScanner

from tests.conftest import FakeBackend, make_ensemble

SAMPLE_POS_STDOUT = """\
Read and computed checksums agree
Ngsrc 1 | Ngsnk 2
Gsrc = 0 | Gsnk = 0 | Px = 0.000000 | Py = 0.000000 | Pz = 0.000000
Match :: Momlist 0.000000 0.000000 0.000000

CORR_0,0 0 -2.698111466405e+01 1.798367267024e-02
CORR_0,0 1 -2.143167824168e+02 2.310205461631e-01
CORR_0,0 2 -3.766753382892e+01 7.527873654418e-02
"""

SAMPLE_NEG_STDOUT = """\
Read and computed checksums agree
Ngsrc 1 | Ngsnk 2
Gsrc = 0 | Gsnk = 1 | Px = 0.000000 | Py = 0.000000 | Pz = 0.000000
Match :: Momlist 0.000000 0.000000 0.000000

CORR_0,1 0 -2.696884763956e+01 4.601941997365e-02
CORR_0,1 1 -1.225660762154e+02 4.029002041344e-02
CORR_0,1 2 -1.875777722750e+01 1.744504465772e-02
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


def test_omega_parser_extracts_both_parities_and_provenance(monkeypatch, tmp_path):
    bin_path = tmp_path / "Omega_couln148.bin"
    bin_path.write_bytes(b"")
    calls = []
    outputs = {
        "0,0,0,0,0": SAMPLE_POS_STDOUT,
        "0,1,0,0,0": SAMPLE_NEG_STDOUT,
    }

    def fake_run(cmd, capture_output, text, check):
        calls.append(cmd)
        return SimpleNamespace(stdout=outputs[cmd[2]], stderr="")

    monkeypatch.setattr(subprocess, "run", fake_run)

    parser = OmegaParser(
        creader_path="/opt/Creader",
        ensemble_physics={"ml": 0.0195, "ms": 0.0725, "mc": 0.8555},
    )
    meta = {"files": {"omega": str(bin_path)}}
    data = parser.parse(bin_path, meta)

    assert calls == [
        ["/opt/Creader", str(bin_path), "0,0,0,0,0"],
        ["/opt/Creader", str(bin_path), "0,1,0,0,0"],
    ]
    assert data == {
        "omega_pos": pytest.approx(
            [-26.98111466405, -214.3167824168, -37.66753382892]
        ),
        "omega_neg": pytest.approx(
            [-26.96884763956, -122.5660762154, -18.75777722750]
        ),
    }
    assert meta["metadata"]["source_files"] == ["Omega_couln148.bin"]
    assert meta["metadata"]["creader_indices"] == {
        "omega_pos": "0,0,0,0,0",
        "omega_neg": "0,1,0,0,0",
    }
    assert meta["metadata"]["masses"] == {"ml": 0.0195, "ms": 0.0725}


def test_omega_parser_requires_creader_path(monkeypatch):
    monkeypatch.delenv("MDWF_CREADER_PATH", raising=False)
    monkeypatch.setattr(OmegaParser, "NERSC_CREADER", "/nonexistent/Creader")
    with pytest.raises(ValueError, match="MDWF_CREADER_PATH"):
        OmegaParser()


def test_omega_parser_rejects_empty_corr_output_on_either_channel(monkeypatch, tmp_path):
    bin_path = tmp_path / "Omega_couln148.bin"
    bin_path.write_bytes(b"")

    def fake_run(cmd, capture_output, text, check):
        stdout = SAMPLE_POS_STDOUT if cmd[2] == "0,0,0,0,0" else INVALID_INDEX_STDOUT
        return SimpleNamespace(stdout=stdout, stderr="")

    monkeypatch.setattr(subprocess, "run", fake_run)
    parser = OmegaParser(creader_path="/opt/Creader")
    with pytest.raises(ValueError, match="No CORR lines.*0,1,0,0,0"):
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
        OmegaParser,
        "_parse_creader_output",
        lambda self, fp, idx: [-27.0, -214.0] if idx == "0,0,0,0,0" else [-26.9, -122.5],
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
    assert backend.measurements[(eid, 148, "omega")]["data"] == {
        "omega_pos": [-27.0, -214.0],
        "omega_neg": [-26.9, -122.5],
    }

    # Re-running skips existing
    assert ingest_cmd.IngestOmegaCommand().execute(run_args) == 0
    assert "Ingested 0 configs, skipped 2" in capsys.readouterr().out

    # ingest all picks up omega with overwrite
    all_args = SimpleNamespace(
        ensemble=str(eid), creader="/bin/true", overwrite=True, clear=False, dry_run=False
    )
    assert ingest_cmd.IngestAllCommand().execute(all_args) == 0
    assert "omega: ingested 2, skipped 0" in capsys.readouterr().out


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
    backend.add_measurement(
        1, 148, "omega", {"omega_pos": [-27.0, -214.0], "omega_neg": [-26.9, -122.5]}
    )

    monkeypatch.setattr(scan_cmd, "get_backend_for_args", lambda args: backend)
    assert scan_cmd.do_scan(SimpleNamespace(ensemble="1", force=False)) == 0
    scan_out = capsys.readouterr().out
    assert "omega" in scan_out
    assert "1 ingested,    1 pending  [152]" in scan_out
    assert "omega: 1 thermalized configs have no files: [156]" in scan_out

    monkeypatch.setattr(status_cmd, "get_backend_for_args", lambda args: backend)
    monkeypatch.setattr(
        status_cmd,
        "resolve_ensemble_from_args",
        lambda args, backend=None: (1, backend.get_ensemble(1)),
    )

    # Detail view
    detail_args = SimpleNamespace(
        ensemble=["1"], sort_by_id=False, dir=False, op=None,
        missing=None, measured=None, cfg_range=None, measurements=None, variant="ensemble",
    )
    assert status_cmd.do_status(detail_args) == 0
    assert "omega:\n    Measured: 1/3 configs" in capsys.readouterr().out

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


def test_omega_writers_attrs_field_selection_and_query_all(monkeypatch, tmp_path, capsys):
    h5py = pytest.importorskip("h5py")

    assert expand_fields(None, "omega") == {"omega_pos", "omega_neg"}
    assert expand_fields(["omega"], "omega") == {"omega_pos", "omega_neg"}
    assert expand_fields(["omega_pos", "unknown"], "omega") == {"omega_pos"}
    assert expand_fields(["omega_neg"], "omega") == {"omega_neg"}

    docs = [
        {"config_number": 152, "data": {"omega_pos": [-2.0, -4.0], "omega_neg": [-1.5, -3.5]}},
        {"config_number": 148, "data": {"omega_pos": [-1.0, -3.0], "omega_neg": [-0.5, -2.5]}},
    ]
    prepared = prepare_omega_data(docs)
    assert prepared == {
        "cfgs": [148, 152],
        "omega_pos": [[-1.0, -3.0], [-2.0, -4.0]],
        "omega_neg": [[-0.5, -2.5], [-1.5, -3.5]],
    }
    pos_only = prepare_omega_data(docs, fields={"omega_pos"})
    assert set(pos_only) == {"cfgs", "omega_pos"}

    # CSV and JSON exports
    csv_out = tmp_path / "omega.csv"
    write_data({"ens1": {"omega": prepared}}, csv_out, "omega")
    with open(csv_out, newline="") as fh:
        rows = list(csv.DictReader(fh))
    assert len(rows) == 4
    assert rows[0] == {
        "ensemble": "ens1", "cfg": "148", "t": "0", "omega_pos": "-1.0", "omega_neg": "-0.5"
    }
    assert rows[3] == {
        "ensemble": "ens1", "cfg": "152", "t": "1", "omega_pos": "-4.0", "omega_neg": "-3.5"
    }

    json_out = tmp_path / "omega.json"
    write_data({"ens1": {"omega": prepared}}, json_out, "omega")
    loaded = json.loads(json_out.read_text())["ens1"]["omega"]
    assert loaded["cfgs"] == [148, 152]
    assert loaded["omega_pos"] == [[-1.0, -3.0], [-2.0, -4.0]]
    assert loaded["omega_neg"] == [[-0.5, -2.5], [-1.5, -3.5]]

    # Query omega + query all into HDF5 without colliding with meson2pt unitary/cfgs
    ens = make_ensemble(tmp_path, ensemble_id=1, nickname="ens1")
    ens["configurations"]["thermalized"] = 100
    ens["configurations"]["config_list"] = [100, 148, 152]
    backend = FakeBackend({1: ens})
    backend.add_measurement(
        1, 100, "meson2pt", {"mesons": {"pion": {"PP": [1.0, 0.5], "AP": [0.2, 0.1]}}}
    )
    backend.add_measurement(
        1, 148, "omega", {"omega_pos": [-27.0, -214.0], "omega_neg": [-26.9, -122.5]}
    )
    backend.add_measurement(
        1, 152, "omega", {"omega_pos": [-26.0, -210.0], "omega_neg": [-25.8, -120.0]}
    )

    monkeypatch.setattr(query_cmd, "get_backend_for_args", lambda args: backend)

    # --list-fields
    assert query_cmd.QueryOmegaCommand().execute(SimpleNamespace(list_fields=True)) == 0
    fields_out = capsys.readouterr().out
    assert "omega_pos" in fields_out
    assert "omega_neg" in fields_out
    assert "0,0,0,0,0" in fields_out
    assert "0,1,0,0,0" in fields_out

    # stdout summary
    stdout_args = SimpleNamespace(
        list_fields=False, ensemble=["1"], output=None, fields=None,
        cfg_range=None, cfg_inc=None, cfg_list=None, include_pretherm=False,
    )
    assert query_cmd.QueryOmegaCommand().execute(stdout_args) == 0
    summary = capsys.readouterr().out
    assert "Omega for ens1: 2 configs" in summary
    assert "Channels: omega_pos, omega_neg" in summary

    # single-field HDF5 export
    h5_neg = tmp_path / "neg.h5"
    neg_args = SimpleNamespace(
        list_fields=False, ensemble=["1"], output=h5_neg, fields=["omega_neg"],
        cfg_range=None, cfg_inc=None, cfg_list=None, include_pretherm=False,
    )
    assert query_cmd.QueryOmegaCommand().execute(neg_args) == 0
    with h5py.File(h5_neg, "r") as f5:
        assert "ens1/omega/omega_neg" in f5
        assert "ens1/omega/omega_pos" not in f5
        assert f5["ens1/omega/omega_neg"].attrs["parity"] == "negative"
        assert f5["ens1/omega/omega_neg"].attrs["creader_indices"] == "0,1,0,0,0"

    # query all HDF5 keeps /ens1/unitary/cfgs and /ens1/omega/cfgs independent with attrs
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
        ds_pos = f5["ens1/omega/omega_pos"]
        ds_neg = f5["ens1/omega/omega_neg"]
        np.testing.assert_allclose(ds_pos[:], [[-27.0, -214.0], [-26.0, -210.0]])
        np.testing.assert_allclose(ds_neg[:], [[-26.9, -122.5], [-25.8, -120.0]])
        assert ds_pos.attrs["parity"] == "positive"
        assert ds_pos.attrs["creader_indices"] == "0,0,0,0,0"
        assert ds_neg.attrs["parity"] == "negative"
        assert ds_neg.attrs["creader_indices"] == "0,1,0,0,0"


@pytest.mark.parametrize(
    "argv,expected",
    [
        (["coulomb-script", "-h"], ["OUTPUTS:", "cnfg_coul/glu_coul.in", "EXAMPLES:"]),
        (["coulomb", "-h"], ["coulomb-script", "config_start="]),
        (["omega-script", "-h"], ["OUTPUTS:", "omega/DWF_omega.in", "comma-separated", "EXAMPLES:"]),
        (["omega", "-h"], ["omega-script", "Configurations.first="]),
        (["ingest", "omega", "-h"], ["omega_pos", "0,0,0,0,0", "omega_neg", "0,1,0,0,0", "EXAMPLES:"]),
        (["query", "omega", "-h"], ["HDF5 LAYOUT:", "omega_pos, omega_neg", "parity", "EXAMPLES:"]),
    ],
)
def test_cli_help_includes_usage_examples(monkeypatch, capsys, argv, expected):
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
