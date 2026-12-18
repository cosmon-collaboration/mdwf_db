"""Offline tests for USQCDBenchmarkPack and compute_idempotency_key."""

from __future__ import annotations

import json

import pytest

from MDWFutils.cfo.exceptions import CFOError
from MDWFutils.cfo.jobs import compute_idempotency_key
from MDWFutils.cfo.packs import USQCDBenchmarkPack
from MDWFutils.cfo.site import SiteProfile


def _perlmutter() -> SiteProfile:
    return SiteProfile(
        site_id="nersc-perlmutter",
        facility_name="NERSC Perlmutter",
        iri_base_url="https://api.iri.nersc.gov",
        default_resource_id="perlmutter",
        auth_provider="globus_env",
        auth_token_env="CFO_GLOBUS_TOKEN_NERSC",
        storage_roots={"scratch": "/pscratch/sd/cosmon", "project": "/global/cfs/cdirs/m2986"},
        toolchain_defaults={"gpu_arch": "sm_80", "compiler_wrapper": "CC", "mpi_launcher": "srun"},
        capabilities=frozenset({"status", "account", "compute", "filesystem", "task"}),
    )


def _frontier() -> SiteProfile:
    return SiteProfile(
        site_id="olcf-frontier-sim",
        facility_name="OLCF Frontier",
        iri_base_url="http://frontier-mock:8101",
        default_resource_id="frontier",
        auth_provider="none",
        storage_roots={
            "scratch": "/lustre/orion/lgt104/scratch/cosmon",
            "project": "/lustre/orion/lgt104/proj-shared",
        },
        toolchain_defaults={"gpu_arch": "gfx90a", "compiler_wrapper": "hipcc", "mpi_launcher": "srun"},
        capabilities=frozenset({"status", "account", "compute", "filesystem", "task"}),
    )


@pytest.mark.parametrize("code_name", ["grid", "quda", "wit"])
@pytest.mark.parametrize("site_fn,expected_backend", [(_perlmutter, "cuda"), (_frontier, "hip")])
def test_usqcd_benchmark_pack_renders_portable_specs_without_slurm_or_db_calls(
    code_name: str,
    site_fn: object,
    expected_backend: str,
) -> None:
    site = site_fn()  # type: ignore[operator]
    pack = USQCDBenchmarkPack()
    assert pack.pack_name == "usqcd-benchmark"
    assert "code_name" in pack.parameter_schema()["properties"]

    params = {
        "code_name": code_name,
        "lattice_volume": "24.24.24.64",
        "ogeom": "1.2.2.4",
        "nodes": 2,
        "gpus_per_node": 4,
        "walltime_minutes": 20,
        "queue_or_qos": "regular",
        "account": "m2986" if site.site_id == "nersc-perlmutter" else "lgt104",
        "precision": "mixed",
        "rhs_batch": 8,
    }
    spec, stage_items = pack.render_job(site, params)

    assert spec.job_kind == "benchmark"
    assert spec.site_id == site.site_id
    assert spec.environment["CFO_GPU_BACKEND"] == expected_backend
    assert spec.environment["CFO_CODE_NAME"] == code_name
    assert spec.spool_dir.endswith("/.cfo_spool")

    rendered_texts = [
        json.dumps(spec.model_dump(mode="json")),
        *[item.decode_bytes().decode("utf-8") for item in stage_items],
    ]
    for text in rendered_texts:
        assert "#SBATCH" not in text
        assert "sbatch" not in text
        assert "mdwf_db update" not in text

    script_item = next(item for item in stage_items if item.relative_path == "run_benchmark.sh")
    script_text = script_item.decode_bytes().decode("utf-8")
    assert "$CFO_SPOOL_DIR" in script_text
    assert 'mv "$TMP_SPOOL" "$FINAL_SPOOL"' in script_text
    assert "CFO_OPERATION_ID" in script_text
    assert '"operation_id": ${OP_ID_JSON}' in script_text


def test_compute_idempotency_key_and_param_validation() -> None:
    pack = USQCDBenchmarkPack()
    site = _perlmutter()
    base_params = {
        "code_name": "grid",
        "lattice_volume": "24.24.24.64",
        "ogeom": "1.2.2.4",
        "nodes": 2,
        "gpus_per_node": 4,
        "walltime_minutes": 20,
        "queue_or_qos": "regular",
        "account": "m2986",
    }
    spec_a, _ = pack.render_job(site, base_params)
    spec_b, _ = pack.render_job(site, base_params)
    spec_c, _ = pack.render_job(site, {**base_params, "rhs_batch": 16})

    assert compute_idempotency_key(spec_a, "op-1") == compute_idempotency_key(spec_b, "op-1")
    assert compute_idempotency_key(spec_a, "op-1") != compute_idempotency_key(spec_c, "op-1")
    assert compute_idempotency_key(spec_a, "op-1") != compute_idempotency_key(spec_a, "op-2")

    with pytest.raises(CFOError):
        pack.render_job(site, {**base_params, "lattice_volume": "24x24x24x64"})

    with pytest.raises(CFOError):
        pack.render_job(site, {**base_params, "unknown_flag": True})
