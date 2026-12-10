"""Tests for HPSS/Globus archive planning, script rendering, manifests, and CLI."""

from __future__ import annotations

import hashlib
import json
import os
import subprocess
import sys
import tarfile
from pathlib import Path
from unittest.mock import patch

import pytest

from MDWFutils.archive import (
    build_archive_plan,
    discover_stream_files,
    parse_hsi_ls_recursive,
    reconcile_hpss_listing,
    render_archive_script,
    resolve_destination_path,
)
from MDWFutils.cli.main import main
from tests.conftest import FakeBackend, make_ensemble


def _seed_ensemble_tree(root: Path, *, cfg_sizes: dict[int, int] | None = None) -> Path:
    """Create a realistic miniature ensemble directory under ENSEMBLES/."""
    ens_dir = root / "ENSEMBLES" / "b4.008" / "L48" / "T96"
    (ens_dir / "cnfg" / "rng").mkdir(parents=True)
    (ens_dir / "cnfg_STOUT8").mkdir(parents=True)
    (ens_dir / "t0").mkdir(parents=True)
    (ens_dir / "mres" / "DATA").mkdir(parents=True)

    sizes = cfg_sizes or {4: 1000, 12: 1000, 100: 1000, 104: 1000}
    for cfg, nbytes in sizes.items():
        (ens_dir / "cnfg" / f"ckpoint_EODWF_lat.{cfg}").write_bytes(b"L" * nbytes)
        (ens_dir / "cnfg" / "rng" / f"ckpoint_EODWF_rng.{cfg}").write_bytes(b"R" * max(100, nbytes // 5))

    (ens_dir / "cnfg" / "HMCparameters.in").write_text("<HMC/>\n", encoding="utf-8")
    (ens_dir / "Readme.md").write_text("# Ensemble notes\n", encoding="utf-8")
    (ens_dir / "cnfg_STOUT8" / "ckpoint_EODWF_lat.4").write_bytes(b"S" * 500)
    (ens_dir / "t0" / "t0.4.out").write_text("plaq 0.6\n", encoding="utf-8")
    (ens_dir / "mres" / "DATA" / "Mres_PP_n4.bin").write_bytes(b"M" * 200)
    return ens_dir


def test_discover_stream_files_sorts_numerically_and_excludes_derived_by_default(tmp_path: Path) -> None:
    ens_dir = _seed_ensemble_tree(tmp_path)
    discovered = discover_stream_files(ens_dir)

    assert [e.config_number for e in discovered["cnfg"]] == [4, 12, 100, 104]
    assert [e.config_number for e in discovered["rng"]] == [4, 12, 100, 104]
    meas_paths = {e.rel_path for e in discovered["measurements"]}
    assert "t0/t0.4.out" in meas_paths
    assert "mres/DATA/Mres_PP_n4.bin" in meas_paths
    assert "Readme.md" in meas_paths
    assert "cnfg/HMCparameters.in" in meas_paths
    assert "derived" not in discovered

    with_derived = discover_stream_files(ens_dir, include_derived=True)
    assert [e.rel_path for e in with_derived["derived"]] == ["cnfg_STOUT8/ckpoint_EODWF_lat.4"]


def test_resolve_destination_path_matches_cosmon_flat_hpss_and_nested_globus() -> None:
    cfs_path = Path("/global/cfs/cdirs/m2986/cosmon/mdwf/ENSEMBLES/b4.008/b1.75Ls10/mc0.8555/ms0.0725/ml0.002/L48/T96")
    assert (
        resolve_destination_path(cfs_path, "/nersc/projects/cosmon/mdwf", nickname="a12m135", flat=True)
        == "/nersc/projects/cosmon/mdwf/ENSEMBLES/a12m135_b4.008_b1.75Ls10_mc0.8555_ms0.0725_ml0.002_L48_T96"
    )
    assert (
        resolve_destination_path(cfs_path, "/nersc/projects/cosmon/mdwf", nickname=None, flat=True)
        == "/nersc/projects/cosmon/mdwf/ENSEMBLES/b4.008_b1.75Ls10_mc0.8555_ms0.0725_ml0.002_L48_T96"
    )
    assert (
        resolve_destination_path(cfs_path, "/global/cfs/cdirs/gc_arxiv", nickname="a12m135", flat=False)
        == "/global/cfs/cdirs/gc_arxiv/ENSEMBLES/b4.008/b1.75Ls10/mc0.8555/ms0.0725/ml0.002/L48/T96"
    )


def test_staged_tar_chunks_keep_contiguous_ranges_and_separate_streams(tmp_path: Path) -> None:
    ens_dir = _seed_ensemble_tree(tmp_path, cfg_sizes={4: 600, 8: 600, 12: 600, 16: 600})
    # ~1300 bytes per chunk forces 2 configs per cnfg tar chunk (1200 bytes <= 1300 < 1800)
    chunk_gb = 1300 / (1024 ** 3)
    plan = build_archive_plan(ens_dir, strategy="staged_tar_hsi", chunk_gb=chunk_gb, plan_tag="20261209")

    assert plan.strategy == "staged_tar_hsi"
    cnfg_units = [u for u in plan.units if u.stream == "cnfg"]
    rng_units = [u for u in plan.units if u.stream == "rng"]
    meas_units = [u for u in plan.units if u.stream == "measurements"]

    assert len(cnfg_units) == 2
    assert (cnfg_units[0].config_start, cnfg_units[0].config_end) == (4, 8)
    assert (cnfg_units[1].config_start, cnfg_units[1].config_end) == (12, 16)
    assert all(u.mode == "tar" for u in cnfg_units)
    assert len(rng_units) == 1
    assert (rng_units[0].config_start, rng_units[0].config_end) == (4, 16)
    assert len(meas_units) == 1


def test_auto_strategy_switches_to_direct_hsi_above_threshold_while_tarring_rng(tmp_path: Path) -> None:
    ens_dir = _seed_ensemble_tree(tmp_path, cfg_sizes={4: 2048, 8: 2048})
    threshold_gb = 1500 / (1024 ** 3)
    plan = build_archive_plan(
        ens_dir,
        strategy="auto",
        direct_threshold_gb=threshold_gb,
        plan_tag="20261209",
    )

    assert plan.strategy == "direct_hsi"
    cnfg_units = [u for u in plan.units if u.stream == "cnfg"]
    rng_units = [u for u in plan.units if u.stream == "rng"]
    assert len(cnfg_units) == 2
    assert all(u.mode == "direct" for u in cnfg_units)
    assert len(rng_units) == 1
    assert rng_units[0].mode == "tar"


@pytest.mark.parametrize("strategy", ["staged_tar_hsi", "direct_hsi", "globus_sync"])
def test_rendered_scripts_pass_bash_syntax_and_perlmutter_xfer_rules(tmp_path: Path, strategy: str) -> None:
    ens_dir = _seed_ensemble_tree(tmp_path)
    plan = build_archive_plan(
        ens_dir,
        ensemble=make_ensemble(ens_dir, ensemble_id=7, nickname="a09m130"),
        strategy=strategy,
        plan_tag="20261209",
    )
    script_text = render_archive_script(
        plan,
        plan_dir=ens_dir / "archive" / "plans",
        account="m2986",
        mem="10GB",
        hsi_hash=(strategy == "staged_tar_hsi"),
    )

    # NERSC xfer QOS rules: must use --qos=xfer and -C cron, never -N / --nodes
    assert "#SBATCH --qos=xfer" in script_text
    assert "#SBATCH -C cron" in script_text
    assert "#SBATCH --mem=10GB" in script_text
    assert "#SBATCH -N" not in script_text
    assert "--nodes" not in script_text

    if strategy in ("staged_tar_hsi", "direct_hsi"):
        assert 'hsi -q "pwd"' in script_text
        assert "chgrp $HPSS_GROUP /nersc/projects/cosmon/mdwf/ENSEMBLES" in script_text
        assert 'hsi -q "mkdir -p $HPSS_STREAM_DIR"' in script_text
        assert 'hsi -q "chgrp $HPSS_GROUP $HPSS_STREAM_DIR; chmod g+rwX $HPSS_STREAM_DIR" 2>/dev/null || true' in script_text
        assert "cput $LOCAL_ARTIFACT : $HPSS_ARTIFACT" in script_text
    if strategy == "staged_tar_hsi":
        assert "hashcreate -H sha256" in script_text
        assert 'rm -f "$LOCAL_ARTIFACT"' in script_text
    if strategy == "direct_hsi":
        # Direct mode must never delete source CFS gauge configs; only tarred rng/measurements clean up staging.
        assert 'Direct transfer source: $LOCAL_ARTIFACT' in script_text
        assert "hashcreate" not in script_text
    if strategy == "globus_sync":
        assert "rsync -av --checksum" in script_text

    script_file = tmp_path / f"{strategy}.sh"
    script_file.write_text(script_text, encoding="utf-8")
    proc = subprocess.run(["bash", "-n", str(script_file)], capture_output=True, text=True, check=False)
    assert proc.returncode == 0, proc.stderr


def _run_cli(monkeypatch: pytest.MonkeyPatch, argv: list[str]) -> int:
    monkeypatch.setattr(sys, "argv", ["mdwf_db", *argv])
    return main()


def test_cli_end_to_end_script_manifest_record_and_incremental_dedup(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    ens_dir = _seed_ensemble_tree(tmp_path, cfg_sizes={4: 500, 8: 500})
    backend = FakeBackend({1: make_ensemble(ens_dir, ensemble_id=1, nickname="b4008_L48")})

    with patch("MDWFutils.cli.commands.archive.get_backend_for_args", return_value=backend):
        monkeypatch.setenv("MDWF_DB_URL", "mongodb://fake-unit-test")
        # 1. Dry-run script does not create archive/ directory
        rc = _run_cli(monkeypatch, ["archive", "script", "-e", "1", "--streams", "cnfg,rng", "--dry-run"])
        assert rc == 0
        assert not (ens_dir / "archive").exists()

        # 2. Real script generation writes plan JSON, unit file lists, and executable script
        rc = _run_cli(monkeypatch, ["archive", "script", "-e", "1", "--streams", "cnfg,rng"])
        assert rc == 0
        out = capsys.readouterr().out
        assert "Submit with:  sbatch" in out

        plans = list((ens_dir / "archive" / "plans").glob("*.plan.json"))
        scripts = list((ens_dir / "archive" / "slurm").glob("archive_*.sh"))
        assert len(plans) == 1
        assert len(scripts) == 1
        assert os.access(scripts[0], os.X_OK)

        plan_data = json.loads(plans[0].read_text(encoding="utf-8"))
        cnfg_unit = next(u for u in plan_data["units"] if u["stream"] == "cnfg")

        # 3. Create real tar matching unit file list and generate manifest via CLI
        tar_path = tmp_path / cnfg_unit["artifact_name"]
        with tarfile.open(tar_path, "w") as tf:
            for member in cnfg_unit["files"]:
                tf.add(ens_dir / member["rel_path"], arcname=member["rel_path"])

        manifest_path = tmp_path / cnfg_unit["manifest_name"]
        rc = _run_cli(
            monkeypatch,
            [
                "archive",
                "manifest",
                "--plan",
                str(plans[0]),
                "--unit",
                cnfg_unit["unit_id"],
                "--artifact",
                str(tar_path),
                "--hpss-path",
                f"/nersc/projects/cosmon/mdwf/ENSEMBLES/b4.008/L48/T96/cnfg/{cnfg_unit['artifact_name']}",
                "--output",
                str(manifest_path),
                "--hash-members",
            ],
        )
        assert rc == 0
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        assert manifest["artifact_sha256"] == hashlib.sha256(tar_path.read_bytes()).hexdigest()
        assert manifest["file_count"] == 2
        assert all(f.get("sha256") for f in manifest["files"])

        # 4. Record manifest in DB (idempotent on repeat)
        rc = _run_cli(monkeypatch, ["archive", "record", "-e", "1", "--manifest", str(manifest_path)])
        assert rc == 0
        rc = _run_cli(monkeypatch, ["archive", "record", "-e", "1", "--manifest", str(manifest_path)])
        assert rc == 0
        assert len(backend.ensembles[1]["archives"]) == 1

        # 5. Add one new config and verify incremental plan skips configs 4 & 8
        (ens_dir / "cnfg" / "ckpoint_EODWF_lat.12").write_bytes(b"L" * 500)
        capsys.readouterr()
        rc = _run_cli(monkeypatch, ["archive", "plan", "-e", "1", "--streams", "cnfg,rng", "--json"])
        assert rc == 0
        next_plan = json.loads(capsys.readouterr().out)
        assert next_plan["skipped_files"] == 2
        next_cnfg_units = [u for u in next_plan["units"] if u["stream"] == "cnfg"]
        assert len(next_cnfg_units) == 1
        assert [f["config_number"] for f in next_cnfg_units[0]["files"]] == [12]

        # 6. Force flag re-includes already archived files
        capsys.readouterr()
        rc = _run_cli(monkeypatch, ["archive", "plan", "-e", "1", "--streams", "cnfg", "--force", "--json"])
        assert rc == 0
        forced_plan = json.loads(capsys.readouterr().out)
        assert forced_plan["skipped_files"] == 0
        assert len(forced_plan["units"][0]["files"]) == 3

        # 7. Status reports 2/3 cnfg and 0/2 rng archived
        capsys.readouterr()
        rc = _run_cli(monkeypatch, ["archive", "status", "-e", "1"])
        assert rc == 0
        status_out = capsys.readouterr().out
        assert "cnfg 2/3" in status_out
        assert "rng 0/2" in status_out

    # 8. Offline plan via --dir and scrontab template need no DB (unset MDWF_DB_URL)
    monkeypatch.delenv("MDWF_DB_URL", raising=False)
    capsys.readouterr()
    rc = _run_cli(monkeypatch, ["archive", "plan", "--dir", str(ens_dir), "--json"])
    assert rc == 0
    offline_plan = json.loads(capsys.readouterr().out)
    assert offline_plan["ensemble_id"] is None

    capsys.readouterr()
    rc = _run_cli(monkeypatch, ["archive", "scrontab", "-A", "m2986"])
    assert rc == 0
    cron_out = capsys.readouterr().out
    assert "#SCRON -q cron" in cron_out
    assert "#SCRON -A m2986" in cron_out
    assert "mdwf_db archive status" in cron_out


def test_hpss_scan_parses_reconciles_duplicates_and_deduplicates_plan(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    ens_dir = tmp_path / "ENSEMBLES" / "b4.333" / "b1.16Ls4" / "mc0.2714" / "ms0.023" / "ml0.0021" / "L64" / "T128"
    (ens_dir / "cnfg" / "rng").mkdir(parents=True)
    for cfg in (740, 745, 750):
        (ens_dir / "cnfg" / f"ckpoint_EODWF_lat.{cfg}").write_bytes(b"L" * 100)
        (ens_dir / "cnfg" / "rng" / f"ckpoint_EODWF_rng.{cfg}").write_bytes(b"R" * 50)

    sample_ls = """
/nersc/projects/cosmon/mdwf/ENSEMBLES/a05m218_b4.333_b1.16Ls4_mc0.2714_ms0.023_ml0.0021_L64_T128/cnfg:
-rw-rw----    1 walkloud  m2986    19327353493 Feb 27  2026 ckpoint_EODWF_lat.740
-rw-rw----    1 walkloud  m2986    19327353494 Feb 27  2026 ckpoint_EODWF_lat.745

/nersc/projects/cosmon/mdwf/ENSEMBLES/a05m218_b4.333_b1.16Ls4_mc0.2714_ms0.023_ml0.0021_L64_T128/cnfg/rng:
-rw-rw----    1 walkloud  m2986     3200000000 Feb 27  2026 ckpoint_EODWF_rng.740

/nersc/projects/cosmon/mdwf/ENSEMBLES/b4.333_b1.16Ls4_mc0.2714_ms0.023_ml0.0021_L64_T128/cnfg:
-rw-rw----    1 walkloud  m2986    19327353493 Feb 27  2026 ckpoint_EODWF_lat.740

/nersc/projects/cosmon/mdwf/ENSEMBLES/unknown_orphan_folder/cnfg:
-rw-rw----    1 walkloud  m2986         100000 Feb 27  2026 ckpoint_EODWF_lat.4
"""
    parsed = parse_hsi_ls_recursive(sample_ls)
    assert "a05m218_b4.333_b1.16Ls4_mc0.2714_ms0.023_ml0.0021_L64_T128" in parsed

    ens = make_ensemble(ens_dir, ensemble_id=31, nickname="a05m218")
    reconciled = reconcile_hpss_listing(sample_ls, [ens])
    assert 31 in reconciled.matched_ensembles
    assert reconciled.total_cnfg_files == 2  # deduplicated across duplicate folders
    assert reconciled.total_rng_files == 1
    assert reconciled.unmatched_folders == ["unknown_orphan_folder"]

    ls_file = tmp_path / "hpss_ls.txt"
    ls_file.write_text(sample_ls, encoding="utf-8")
    backend = FakeBackend({31: ens})
    monkeypatch.setenv("MDWF_DB_URL", "mongodb://fake-unit-test")

    with patch("MDWFutils.cli.commands.archive.get_backend_for_args", return_value=backend):
        # Dry-run reports counts without writing
        capsys.readouterr()
        assert _run_cli(monkeypatch, ["archive", "scan-hpss", "--from-file", str(ls_file), "--dry-run"]) == 0
        assert not backend.ensembles[31].get("archives")

        # Real scan-hpss records existing files
        assert _run_cli(monkeypatch, ["archive", "scan-hpss", "--from-file", str(ls_file)]) == 0
        assert len(backend.ensembles[31]["archives"]) == 2

        # Follow-up archive plan only schedules missing config 750 and missing rng 745, 750
        capsys.readouterr()
        assert _run_cli(monkeypatch, ["archive", "plan", "-e", "31", "--streams", "cnfg,rng", "--json"]) == 0
        plan = json.loads(capsys.readouterr().out)
        assert plan["skipped_files"] == 3
        cnfg_unit = next(u for u in plan["units"] if u["stream"] == "cnfg")
        rng_unit = next(u for u in plan["units"] if u["stream"] == "rng")
        assert [f["config_number"] for f in cnfg_unit["files"]] == [750]
        assert [f["config_number"] for f in rng_unit["files"]] == [745, 750]


def test_flat_cnfg_rng_files_are_discovered_and_deduplicated_against_hpss_rng_subdir(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Ensembles storing ckpoint_EODWF_rng.* directly in cnfg/ match HPSS cnfg/rng/ records."""
    ens_dir = tmp_path / "ENSEMBLES" / "b4.008" / "L16" / "T48"
    (ens_dir / "cnfg").mkdir(parents=True)
    for cfg in (100, 104):
        (ens_dir / "cnfg" / f"ckpoint_EODWF_lat.{cfg}").write_bytes(b"L" * 100)
        (ens_dir / "cnfg" / f"ckpoint_EODWF_rng.{cfg}").write_bytes(b"R" * 50)

    discovered = discover_stream_files(ens_dir, ("cnfg", "rng"))
    assert [e.rel_path for e in discovered["cnfg"]] == ["cnfg/ckpoint_EODWF_lat.100", "cnfg/ckpoint_EODWF_lat.104"]
    assert [e.rel_path for e in discovered["rng"]] == ["cnfg/ckpoint_EODWF_rng.100", "cnfg/ckpoint_EODWF_rng.104"]

    ens = make_ensemble(
        ens_dir,
        ensemble_id=5,
        nickname="a12m375",
        archives=[
            {
                "unit_id": "hpss_existing_cnfg",
                "artifact_name": "direct_files",
                "stream": "cnfg",
                "status": "verified",
                "files": ["cnfg/ckpoint_EODWF_lat.100"],
            },
            {
                "unit_id": "hpss_existing_rng",
                "artifact_name": "direct_files",
                "stream": "rng",
                "status": "verified",
                "files": ["cnfg/rng/ckpoint_EODWF_rng.100"],
            },
        ],
    )
    backend = FakeBackend({5: ens})
    monkeypatch.setenv("MDWF_DB_URL", "mongodb://fake-unit-test")

    with patch("MDWFutils.cli.commands.archive.get_backend_for_args", return_value=backend):
        capsys.readouterr()
        assert _run_cli(monkeypatch, ["archive", "status", "-e", "5"]) == 0
        status_out = capsys.readouterr().out
        assert "cnfg 1/2 | rng 1/2" in status_out

        capsys.readouterr()
        assert _run_cli(monkeypatch, ["archive", "plan", "-e", "5", "--streams", "cnfg,rng", "--json"]) == 0
        plan = json.loads(capsys.readouterr().out)
        assert plan["skipped_files"] == 2
        rng_unit = next(u for u in plan["units"] if u["stream"] == "rng")
        assert [f["rel_path"] for f in rng_unit["files"]] == ["cnfg/ckpoint_EODWF_rng.104"]
