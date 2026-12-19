"""Offline tests for Private-to-AmSC / ILDG 2.0 redaction and publish preview."""

from __future__ import annotations

import asyncio
import io
import json
from typing import Any

from fastapi.testclient import TestClient

from MDWFutils.cfo.catalog import (
    BenchmarkRecord,
    BuildRecord,
    DatasetRecord,
    OperationRecord,
    ValidationCheck,
    ValidationReport,
)
from MDWFutils.cfo.cli import run_cli
from MDWFutils.cfo.jobs import JobState
from MDWFutils.cfo.mcp_server import create_mcp_server
from MDWFutils.cfo.orchestrator import JobOrchestrator
from MDWFutils.cfo.outpost_api import create_workbench_app
from MDWFutils.cfo.packs import USQCDBenchmarkPack
from MDWFutils.cfo.site import SiteRegistry
from MDWFutils.cfo.storage import StorageLocation, StorageStagingService, StorageTier
from tests.cfo.fakes import FakeCatalogRepository


def _extract_mcp_json(result: Any) -> dict[str, Any]:
    structured = getattr(result, "structured_content", None)
    if isinstance(structured, dict):
        return structured
    content = getattr(result, "content", result)
    if isinstance(content, tuple) and len(content) == 2 and isinstance(content[1], dict):
        return content[1]
    if isinstance(content, list) and content:
        first = content[0]
        text = getattr(first, "text", None)
        if isinstance(text, str):
            return json.loads(text)
    raise AssertionError(f"Unable to extract JSON payload from MCP result: {result!r}")


def _seed_synthetic_private_dataset(
    repo: FakeCatalogRepository,
    registry: SiteRegistry,
    orchestrator: JobOrchestrator,
) -> tuple[DatasetRecord, OperationRecord, OperationRecord]:
    fp = "dwf-24x64-Ls16-private-test"
    dataset = repo.upsert_dataset(
        DatasetRecord(
            dataset_id="ds-private-test",
            name="D200 Synthetic Collaboration Ensemble",
            workspace="lattice-collab",
            visibility="collaboration",
            domain_scheme="lattice.qcd",
            pack_schema="usqcd-benchmark",
            compatibility_fingerprint=fp,
            domain_metadata={
                "beta": 6.0,
                "lattice": [24, 24, 24, 64],
                "account": "m2986",
                "owner": "secret_user",
                "cfs_path": "/global/cfs/cdirs/m2986/cosmon/secret_user",
                "scratch_dir": "/pscratch/sd/secret_user/run",
                "private_notes": "Top-secret internal collaboration note for secret_user",
                "description": "Ensemble staged at /global/cfs/cdirs/m2986/cosmon/secret_user",
                "nested": {
                    "submitter": "secret_user",
                    "ensemble_tag": "d200",
                },
            },
            locations=[
                StorageLocation(
                    site_id="nersc-perlmutter",
                    tier=StorageTier.PROJECT,
                    uri="/global/cfs/cdirs/m2986/cosmon/secret_user",
                    root_relative_path="cosmon/secret_user",
                    access_mode="ro",
                    is_primary=True,
                ),
                StorageLocation(
                    site_id="nersc-perlmutter",
                    tier=StorageTier.SCRATCH,
                    uri="/pscratch/sd/secret_user/run",
                    root_relative_path="secret_user/run",
                    access_mode="rw",
                    is_primary=False,
                ),
                StorageLocation(
                    site_id="nersc-perlmutter",
                    tier=StorageTier.ARCHIVE,
                    uri="hpss:///home/s/secret_user/d200.tar",
                    root_relative_path="d200.tar",
                    access_mode="ro",
                    is_primary=False,
                ),
                StorageLocation(
                    site_id="amsc-public",
                    tier=StorageTier.AMSC_PUBLIC,
                    uri="https://amsc.lbl.gov/ildg/v2/d200",
                    root_relative_path="ildg/d200",
                    access_mode="ro",
                    is_primary=False,
                ),
            ],
        )
    )
    build = repo.upsert_build(
        BuildRecord(
            build_id="bld-pm-grid-private",
            site_id="nersc-perlmutter",
            software_name="grid",
            compatibility_fingerprint=fp,
            git_commit="abc1234",
            compiler_flags=["-O3", "--gpu-arch=sm_80"],
            gpu_arch="sm_80",
            binary_path="/global/cfs/cdirs/m2986/opt/grid/bin/grid_benchmark",
            status="ready",
        )
    )

    base_params = {
        "code_name": "grid",
        "lattice_volume": "24.24.24.64",
        "ogeom": "1.2.2.4",
        "nodes": 2,
        "gpus_per_node": 4,
        "walltime_minutes": 30,
        "queue_or_qos": "regular",
        "account": "m2986",
        "precision": "mixed",
        "rhs_batch": 8,
        "working_dir": "/pscratch/sd/cosmon/secret_run_valid",
    }
    valid_plan = orchestrator.plan(
        "usqcd-benchmark",
        "nersc-perlmutter",
        base_params,
        dataset_id=dataset.dataset_id,
        build_id=build.build_id,
    )
    valid_sub = orchestrator.submit(valid_plan.plan_id, allow_submit=True)
    valid_op = orchestrator.sync_status(valid_sub.operation_id)
    assert valid_op.state == JobState.COMPLETED
    assert valid_op.validation is not None and valid_op.validation.passed is True

    fail_plan = orchestrator.plan(
        "usqcd-benchmark",
        "nersc-perlmutter",
        {**base_params, "rhs_batch": 16, "inject_failure": "GPU_OOM"},
        dataset_id=dataset.dataset_id,
        build_id=build.build_id,
    )
    fail_sub = orchestrator.submit(fail_plan.plan_id, allow_submit=True)
    fail_op = orchestrator.sync_status(fail_sub.operation_id)
    assert fail_op.state == JobState.FAILED

    return dataset, valid_op, fail_op


def test_export_amsc_bundle_redacts_all_private_values_and_unvalidated_runs() -> None:
    repo = FakeCatalogRepository()
    registry = SiteRegistry.offline_mock()
    orchestrator = JobOrchestrator(repo, registry, StorageStagingService(), [USQCDBenchmarkPack()])
    dataset, valid_op, fail_op = _seed_synthetic_private_dataset(repo, registry, orchestrator)

    operations = [valid_op, fail_op]
    benchmarks = repo.list_benchmarks()
    builds = repo.find_compatible_builds("nersc-perlmutter", compatibility_fingerprint=dataset.compatibility_fingerprint)

    staging = StorageStagingService()
    bundle = staging.export_amsc_bundle(dataset, operations, benchmarks, builds=builds)

    assert bundle["schema_standard"] == "amsc-ildg-2.0-preview"
    assert bundle["dataset_id"] == dataset.dataset_id
    assert bundle["domain_metadata"]["beta"] == 6.0
    assert bundle["domain_metadata"]["lattice"] == [24, 24, 24, 64]
    assert bundle["domain_metadata"]["nested"] == {"ensemble_tag": "d200"}
    assert "private_notes" not in bundle["domain_metadata"]
    assert "account" not in bundle["domain_metadata"]
    assert "owner" not in bundle["domain_metadata"]
    assert "cfs_path" not in bundle["domain_metadata"]
    assert "scratch_dir" not in bundle["domain_metadata"]

    assert len(bundle["public_locations"]) == 1
    assert bundle["public_locations"][0]["tier"] == "AMSC_PUBLIC"
    assert bundle["public_locations"][0]["uri"] == "https://amsc.lbl.gov/ildg/v2/d200"

    assert len(bundle["validated_benchmarks"]) == 1
    bm_out = bundle["validated_benchmarks"][0]
    assert bm_out["benchmark_id"] == f"bm-{valid_op.operation_id}"
    assert bm_out["validation_id"] == valid_op.validation.validation_id
    assert bm_out["sanitized_params"]["rhs_batch"] == 8
    for forbidden_key in ("account", "queue_or_qos", "working_dir", "inject_failure"):
        assert forbidden_key not in bm_out["sanitized_params"]

    assert bundle["provenance_summary"] == {
        "software_versions": ["grid@abc1234"],
        "build_fingerprints": [dataset.compatibility_fingerprint],
        "validated_operation_ids": [valid_op.operation_id],
    }

    checks = {check["name"]: check for check in bundle["pre_flight_checks"]}
    assert checks["passing_validation_report"]["passed"] is True
    assert checks["internal_paths_stripped"]["passed"] is True
    assert checks["non_public_locations_removed"]["passed"] is True

    serialized = json.dumps(bundle, sort_keys=True)
    for forbidden_value in (
        "/global/cfs",
        "/pscratch",
        "hpss://",
        "iri://",
        "m2986",
        "secret_user",
        "Top-secret internal collaboration note",
        "binary_path",
    ):
        assert forbidden_value not in serialized

    redacted = set(bundle["redacted_fields"])
    assert {
        "domain_metadata.account",
        "domain_metadata.cfs_path",
        "domain_metadata.description",
        "domain_metadata.nested.submitter",
        "domain_metadata.owner",
        "domain_metadata.private_notes",
        "domain_metadata.scratch_dir",
        "locations[0].uri",
        "locations[1].uri",
        "locations[2].uri",
        "operations[0].resources.account",
        "benchmarks[0].params_used.account",
        "benchmarks[0].params_used.queue_or_qos",
    } <= redacted


def test_pre_flight_fails_when_no_passing_validation_exists() -> None:
    repo = FakeCatalogRepository()
    registry = SiteRegistry.offline_mock()
    orchestrator = JobOrchestrator(repo, registry, StorageStagingService(), [USQCDBenchmarkPack()])

    dataset = repo.upsert_dataset(
        DatasetRecord(
            dataset_id="ds-unvalidated",
            name="Unvalidated Ensemble",
            workspace="collab",
            visibility="private",
            domain_scheme="lattice.qcd",
            pack_schema="usqcd-benchmark",
            compatibility_fingerprint="fp-unval",
            domain_metadata={"account": "m2986", "owner": "secret_user"},
            locations=[
                StorageLocation(
                    site_id="nersc-perlmutter",
                    tier=StorageTier.PROJECT,
                    uri="/global/cfs/cdirs/m2986/unval",
                )
            ],
        )
    )
    fail_plan = orchestrator.plan(
        "usqcd-benchmark",
        "nersc-perlmutter",
        {
            "code_name": "grid",
            "lattice_volume": "24.24.24.64",
            "ogeom": "1.2.2.4",
            "nodes": 1,
            "gpus_per_node": 4,
            "walltime_minutes": 15,
            "queue_or_qos": "regular",
            "account": "m2986",
            "inject_failure": "GPU_OOM",
        },
        dataset_id=dataset.dataset_id,
    )
    fail_sub = orchestrator.submit(fail_plan.plan_id, allow_submit=True)
    fail_op = orchestrator.sync_status(fail_sub.operation_id)

    preview = StorageStagingService().build_amsc_publish_preview(
        dataset,
        [fail_op],
        [],
        builds=[],
    )
    assert preview["ready_to_publish"] is False
    checks = {c["name"]: c for c in preview["public_bundle"]["pre_flight_checks"]}
    assert checks["passing_validation_report"]["passed"] is False
    assert checks["internal_paths_stripped"]["passed"] is True
    assert checks["non_public_locations_removed"]["passed"] is True
    assert preview["public_bundle"]["validated_benchmarks"] == []
    assert "m2986" not in json.dumps(preview["public_bundle"])
    assert "secret_user" not in json.dumps(preview["public_bundle"])


def test_publish_preview_rest_mcp_and_cli() -> None:
    repo = FakeCatalogRepository()
    registry = SiteRegistry.offline_mock()
    orchestrator = JobOrchestrator(repo, registry, StorageStagingService(), [USQCDBenchmarkPack()])
    dataset, _, _ = _seed_synthetic_private_dataset(repo, registry, orchestrator)

    app = create_workbench_app(repo, registry, orchestrator=orchestrator)
    client = TestClient(app)
    mcp = create_mcp_server(repo, registry, orchestrator=orchestrator)

    rest_resp = client.get(f"/api/v1/datasets/{dataset.dataset_id}/publish-preview")
    assert rest_resp.status_code == 200
    rest_json = rest_resp.json()
    assert rest_json["ready_to_publish"] is True
    assert "m2986" in rest_json["private_summary"]["accounts"]
    assert "secret_user" in rest_json["private_summary"]["usernames"]
    assert "m2986" not in json.dumps(rest_json["public_bundle"])
    assert "secret_user" not in json.dumps(rest_json["public_bundle"])
    assert "/global/cfs" not in json.dumps(rest_json["public_bundle"])

    missing_resp = client.get("/api/v1/datasets/does-not-exist/publish-preview")
    assert missing_resp.status_code == 404

    mcp_res = _extract_mcp_json(
        asyncio.run(mcp.call_tool("cfo_preview_amsc_publish", {"dataset_id": dataset.dataset_id}))
    )
    assert mcp_res["ready_to_publish"] is True
    assert mcp_res["public_bundle"] == rest_json["public_bundle"]
    mcp_events = repo.list_events(source="mcp")
    assert any(ev.payload.get("tool") == "cfo_preview_amsc_publish" for ev in mcp_events)

    cli_out = io.StringIO()
    rc = run_cli(
        ["publish-preview", dataset.dataset_id, "--json", "--offline-mock"],
        registry=registry,
        repo=repo,
        stdout=cli_out,
    )
    assert rc == 0
    cli_json = json.loads(cli_out.getvalue())
    assert cli_json["ready_to_publish"] is True
    assert cli_json["public_bundle"] == rest_json["public_bundle"]

    rc_missing = run_cli(
        ["publish-preview", "unknown-dataset", "--offline-mock"],
        registry=registry,
        repo=repo,
        stdout=io.StringIO(),
    )
    assert rc_missing == 1


def test_amsc_redaction_strips_credentials_urls_unlisted_paths_audit_keys_and_top_level_leaks() -> None:
    dataset = DatasetRecord(
        dataset_id="ds-hardened-leak-check",
        name="secret_user ensemble",
        workspace="cosmon",
        visibility="collaboration",
        domain_scheme="lattice.qcd",
        pack_schema="usqcd-benchmark",
        compatibility_fingerprint="fp-hardened-01",
        domain_metadata={
            "beta": 6.0,
            "owner": "secret_user",
            "password": "super-secret-password-123",
            "access_token": "tok-access-xyz-789",
            "api_key": "key-api-abc-456",
            "private_secret_user_note": "should not leak via redacted_fields key name",
            "description": "Copied from /global/homes/s/secret_user/output and /custom/hpc/run/data",
        },
        locations=[
            StorageLocation(
                site_id="amsc-public",
                tier=StorageTier.AMSC_PUBLIC,
                uri="https://admin:url-secret-pw@amsc.lbl.gov/ildg/v2/ds?api_key=query-secret-99",
                root_relative_path="ildg/v2/ds",
                access_mode="ro",
                is_primary=False,
            ),
        ],
    )
    good_op = OperationRecord(
        operation_id="op-hardened-ok",
        site_id="nersc-perlmutter",
        resource_id="perlmutter",
        pack_name="usqcd-benchmark",
        state=JobState.COMPLETED,
        idempotency_key="idem-hardened-ok",
        dataset_id=dataset.dataset_id,
        validation=ValidationReport(
            validation_id="val-hardened-ok",
            operation_id="op-hardened-ok",
            dataset_id=dataset.dataset_id,
            passed=True,
            checks=[
                ValidationCheck(
                    name="numeric_stability",
                    passed=True,
                    observed="all finite",
                    threshold="finite",
                    message="ok",
                )
            ],
        ),
    )

    preview = StorageStagingService().build_amsc_publish_preview(
        dataset,
        [good_op],
        [],
        builds=[],
        storage_roots=["/custom/hpc"],
    )
    public_json = json.dumps(preview["public_bundle"], sort_keys=True)
    private_json = json.dumps(preview["private_summary"], sort_keys=True)

    # Zero credential or private leaks in public bundle (including redacted_fields and top-level name)
    for forbidden in (
        "super-secret-password-123",
        "tok-access-xyz-789",
        "key-api-abc-456",
        "url-secret-pw",
        "query-secret-99",
        "secret_user",
        "/global/homes",
        "/custom/hpc",
    ):
        assert forbidden not in public_json, f"Leaked {forbidden!r} in public_bundle"

    # Private summary must also scrub credentials & URL secrets
    for cred in (
        "super-secret-password-123",
        "tok-access-xyz-789",
        "key-api-abc-456",
        "url-secret-pw",
        "query-secret-99",
    ):
        assert cred not in private_json, f"Leaked credential {cred!r} in private_summary"

    assert preview["public_bundle"]["name"] == "[REDACTED]"
    assert preview["public_bundle"]["public_locations"] == []
    assert "domain_metadata.<redacted_key>" in preview["redacted_fields"]
    assert preview["ready_to_publish"] is True


def test_amsc_pre_flight_rejects_mismatched_validation_report_ownership() -> None:
    dataset = DatasetRecord(
        dataset_id="ds-target",
        name="Target Dataset",
        workspace="cosmon",
        visibility="collaboration",
        domain_scheme="lattice.qcd",
        pack_schema="usqcd-benchmark",
        compatibility_fingerprint="fp-target",
    )
    forged_op = OperationRecord(
        operation_id="op-real",
        site_id="nersc-perlmutter",
        resource_id="perlmutter",
        pack_name="usqcd-benchmark",
        state=JobState.COMPLETED,
        idempotency_key="idem-forged",
        dataset_id=dataset.dataset_id,
        validation=ValidationReport(
            validation_id="val-stolen",
            operation_id="op-different",
            dataset_id="ds-other",
            passed=True,
            checks=[],
        ),
    )
    forged_bm = BenchmarkRecord(
        benchmark_id="bm-forged",
        operation_id="op-real",
        site_id="nersc-perlmutter",
        code_name="grid",
        problem_size="24.24.24.64",
        node_count=2,
        gpu_count=8,
        wall_seconds=10.0,
        throughput_gflops=1900.0,
        time_to_solution_s=10.0,
        memory_hwm_gb=30.0,
    )

    preview = StorageStagingService().build_amsc_publish_preview(
        dataset,
        [forged_op],
        [forged_bm],
    )
    assert preview["ready_to_publish"] is False
    assert preview["public_bundle"]["validated_benchmarks"] == []
    assert preview["private_summary"]["validated_operation_count"] == 0
