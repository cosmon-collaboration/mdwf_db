"""CLI entrypoint for the Cross-Facility Orchestrator (`cfo`)."""

from __future__ import annotations

import argparse
import json
import os
import sys
from collections.abc import Sequence
from pathlib import Path
from typing import Any, Optional, TextIO

from .catalog import CatalogRepository, InMemoryCatalogRepository
from .exceptions import CFOError, scrub_secrets
from .iri_mapping import parse_resource_status, scrub_schema_skeleton
from .mcp_server import create_mcp_server
from .optimizer import OptimizationEngine
from .orchestrator import JobOrchestrator
from .outpost_api import create_workbench_app
from .packs import USQCDBenchmarkPack
from .site import IRISiteClient, SiteRegistry, collect_site_summaries
from .storage import (
    StorageStagingService,
    collect_dataset_publish_context,
    collect_registry_storage_roots,
)


def _default_static_dir() -> Optional[Path]:
    env_dir = os.getenv("CFO_STATIC_DIR", "").strip()
    if env_dir:
        env_path = Path(env_dir)
        return env_path if env_path.is_dir() else None
    for candidate in (
        Path(__file__).resolve().parents[2] / "web" / "dist",
        Path.cwd() / "web" / "dist",
    ):
        if candidate.is_dir():
            return candidate
    return None


def _resolve_registry(
    *,
    offline_mock: bool,
    site_config: Optional[str],
    injected_registry: Optional[SiteRegistry] = None,
) -> SiteRegistry:
    if injected_registry is not None:
        return injected_registry
    if offline_mock:
        return SiteRegistry.offline_mock()
    if site_config:
        return SiteRegistry.from_yaml(Path(site_config))
    return SiteRegistry.from_env()


def _resolve_repo(
    injected_repo: Optional[CatalogRepository] = None,
    *,
    ensure_indexes: bool = True,
) -> CatalogRepository:
    if injected_repo is not None:
        return injected_repo
    mongo_url = os.getenv("CFO_MONGO_URL", "").strip()
    if mongo_url:
        from ..backends.mongo_catalog import MongoCatalogRepository

        return MongoCatalogRepository(mongo_url, ensure_indexes=ensure_indexes)
    return InMemoryCatalogRepository()


def _build_orchestrator(
    repo: CatalogRepository,
    registry: SiteRegistry,
) -> JobOrchestrator:
    return JobOrchestrator(
        repo,
        registry,
        StorageStagingService(),
        [USQCDBenchmarkPack()],
    )


def _parse_kv_params(params_json: Optional[str], kv_tokens: Sequence[str]) -> dict[str, Any]:
    parsed: dict[str, Any] = {}
    if params_json:
        loaded = json.loads(params_json)
        if not isinstance(loaded, dict):
            raise CFOError("--params-json must decode to a JSON object.")
        parsed.update(loaded)
    for token in kv_tokens:
        if "=" not in token:
            raise CFOError(f"Expected KEY=VALUE for --param, got {token!r}")
        key, raw_val = token.split("=", 1)
        key = key.strip()
        if not key:
            raise CFOError(f"Empty key in --param {token!r}")
        try:
            parsed[key] = json.loads(raw_val)
        except json.JSONDecodeError:
            parsed[key] = raw_val
    return parsed


def _cmd_sites(
    args: argparse.Namespace,
    *,
    registry: Optional[SiteRegistry] = None,
    repo: Optional[CatalogRepository] = None,
    stdout: TextIO = sys.stdout,
) -> int:
    try:
        resolved_registry = _resolve_registry(
            offline_mock=args.offline_mock,
            site_config=args.site_config,
            injected_registry=registry,
        )
    except CFOError as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 1

    summaries = collect_site_summaries(resolved_registry, include_status=True, repo=repo)
    if args.json:
        payload = {"sites": [summary.model_dump(mode="json") for summary in summaries]}
        print(json.dumps(payload, indent=2), file=stdout)
        return 0

    for summary in summaries:
        alloc_desc = (
            ", ".join(
                f"{a.project_id}: {a.balance_hours}/{a.allocated_hours} {a.unit}"
                for a in summary.allocations
            )
            or "none"
        )
        line = (
            f"{summary.profile.site_id} ({summary.profile.facility_name}) "
            f"[{summary.status.state}] allocations=[{alloc_desc}]"
        )
        if summary.error:
            line += f" error={summary.error}"
        print(line, file=stdout)
    return 0


def _cmd_doctor(
    args: argparse.Namespace,
    *,
    registry: Optional[SiteRegistry] = None,
    repo: Optional[CatalogRepository] = None,
    stdout: TextIO = sys.stdout,
) -> int:
    checks: list[dict[str, Any]] = []
    redacted_schemas: dict[str, Any] = {}
    healthy = True

    resolved_registry: Optional[SiteRegistry] = None
    profile = None
    try:
        resolved_registry = _resolve_registry(
            offline_mock=args.offline_mock,
            site_config=args.site_config,
            injected_registry=registry,
        )
        profile = resolved_registry.get_profile(args.site)
        checks.append({"check": "site_config", "ok": True, "detail": f"Loaded {profile.site_id}"})
    except CFOError as exc:
        healthy = False
        checks.append({"check": "site_config", "ok": False, "detail": scrub_secrets(str(exc))})

    token_secret: Optional[str] = None
    if profile is not None:
        if profile.auth_provider == "none":
            checks.append({"check": "auth_env", "ok": True, "detail": "auth_provider=none"})
        elif not profile.auth_token_env:
            healthy = False
            checks.append(
                {
                    "check": "auth_env",
                    "ok": False,
                    "detail": f"auth_provider={profile.auth_provider} requires auth_token_env",
                }
            )
        else:
            token_val = os.getenv(profile.auth_token_env, "").strip()
            if token_val:
                token_secret = token_val
                checks.append(
                    {
                        "check": "auth_env",
                        "ok": True,
                        "detail": f"{profile.auth_token_env} is set",
                    }
                )
            else:
                healthy = False
                checks.append(
                    {
                        "check": "auth_env",
                        "ok": False,
                        "detail": f"{profile.auth_token_env} is unset or empty",
                    }
                )

    if resolved_registry is not None and profile is not None:
        client = resolved_registry.get_client(profile.site_id)
        try:
            if isinstance(client, IRISiteClient):
                raw_status = client.get_raw_resource_status()
                if args.dump_redacted_schema:
                    redacted_schemas["status_resource"] = scrub_schema_skeleton(raw_status)
                status = parse_resource_status(
                    profile.site_id,
                    profile.default_resource_id,
                    raw_status,
                )
            else:
                status = client.get_resource_status()
            checks.append(
                {
                    "check": "iri_status",
                    "ok": True,
                    "detail": f"resource={status.resource_id} state={status.state}",
                }
            )
        except Exception as exc:  # noqa: BLE001
            healthy = False
            checks.append(
                {
                    "check": "iri_status",
                    "ok": False,
                    "detail": scrub_secrets(str(exc), (token_secret,)),
                }
            )

        try:
            if isinstance(client, IRISiteClient):
                raw_whoami = client.get_raw_whoami()
                raw_projects = client.get_raw_projects()
                raw_allocs, allocations = client.get_raw_allocations(projects_payload=raw_projects)
                if args.dump_redacted_schema:
                    redacted_schemas["account_whoami"] = scrub_schema_skeleton(raw_whoami)
                    redacted_schemas["account_projects"] = scrub_schema_skeleton(raw_projects)
                    redacted_schemas["account_allocations"] = [
                        scrub_schema_skeleton(item) for item in raw_allocs
                    ]
            else:
                allocations = client.get_allocations()
            checks.append(
                {
                    "check": "iri_account",
                    "ok": True,
                    "detail": f"allocations={len(allocations)}",
                }
            )
        except Exception as exc:  # noqa: BLE001
            healthy = False
            checks.append(
                {
                    "check": "iri_account",
                    "ok": False,
                    "detail": scrub_secrets(str(exc), (token_secret,)),
                }
            )

    mongo_url = os.getenv("CFO_MONGO_URL", "").strip()
    if repo is not None or mongo_url:
        try:
            active_repo = _resolve_repo(repo, ensure_indexes=False)
            active_repo.ping()
            checks.append(
                {
                    "check": "catalog_ping",
                    "ok": True,
                    "detail": f"backend={getattr(active_repo, 'backend_name', 'unknown')}",
                }
            )
        except Exception as exc:  # noqa: BLE001
            healthy = False
            checks.append(
                {
                    "check": "catalog_ping",
                    "ok": False,
                    "detail": scrub_secrets(str(exc), (mongo_url, token_secret)),
                }
            )
    else:
        checks.append(
            {
                "check": "catalog_ping",
                "ok": True,
                "detail": "skipped (CFO_MONGO_URL unset)",
            }
        )

    for item in checks:
        mark = "PASS" if item["ok"] else "FAIL"
        print(f"[{mark}] {item['check']}: {item['detail']}", file=stdout)

    if args.dump_redacted_schema:
        print(json.dumps({"redacted_schema": redacted_schemas}, indent=2), file=stdout)

    return 0 if healthy else 1


def _cmd_plan(
    args: argparse.Namespace,
    *,
    registry: Optional[SiteRegistry] = None,
    repo: Optional[CatalogRepository] = None,
    stdout: TextIO = sys.stdout,
) -> int:
    try:
        resolved_registry = _resolve_registry(
            offline_mock=args.offline_mock,
            site_config=args.site_config,
            injected_registry=registry,
        )
        resolved_repo = _resolve_repo(repo)
        params = _parse_kv_params(args.params_json, args.param or [])
        orchestrator = _build_orchestrator(resolved_repo, resolved_registry)
        job_plan = orchestrator.plan(
            args.pack,
            args.site,
            params,
            dataset_id=args.dataset_id,
            build_id=args.build_id,
        )
        op = resolved_repo.get_operation(job_plan.operation_id)
    except (CFOError, json.JSONDecodeError) as exc:
        print(f"Error: {scrub_secrets(str(exc))}", file=sys.stderr)
        return 1

    if args.json:
        payload = {
            "plan": job_plan.model_dump(mode="json"),
            "operation": op.model_dump(mode="json") if op is not None else None,
        }
        print(json.dumps(payload, indent=2), file=stdout)
        return 0

    print(
        f"Planned {job_plan.plan_id} (operation={job_plan.operation_id}, "
        f"site={job_plan.site_id}, pack={job_plan.pack_name}, "
        f"idempotency_key={job_plan.idempotency_key})",
        file=stdout,
    )
    return 0


def _cmd_submit(
    args: argparse.Namespace,
    *,
    registry: Optional[SiteRegistry] = None,
    repo: Optional[CatalogRepository] = None,
    stdout: TextIO = sys.stdout,
) -> int:
    if not args.confirm:
        print("Error: Job submission requires --confirm.", file=sys.stderr)
        return 1
    try:
        resolved_registry = _resolve_registry(
            offline_mock=args.offline_mock,
            site_config=args.site_config,
            injected_registry=registry,
        )
        resolved_repo = _resolve_repo(repo)
        orchestrator = _build_orchestrator(resolved_repo, resolved_registry)
        op = orchestrator.submit(args.plan_id, allow_submit=True)
    except CFOError as exc:
        print(f"Error: {scrub_secrets(str(exc))}", file=sys.stderr)
        return 1

    if args.json:
        print(json.dumps({"operation": op.model_dump(mode="json")}, indent=2), file=stdout)
        return 0

    print(
        f"Submitted operation={op.operation_id} site={op.site_id} "
        f"facility_job_id={op.facility_job_id} state={op.state.value}",
        file=stdout,
    )
    return 0


def _cmd_sync(
    args: argparse.Namespace,
    *,
    registry: Optional[SiteRegistry] = None,
    repo: Optional[CatalogRepository] = None,
    stdout: TextIO = sys.stdout,
) -> int:
    try:
        resolved_registry = _resolve_registry(
            offline_mock=args.offline_mock,
            site_config=args.site_config,
            injected_registry=registry,
        )
        resolved_repo = _resolve_repo(repo)
        orchestrator = _build_orchestrator(resolved_repo, resolved_registry)
        op = orchestrator.sync_status(args.operation_id)
    except CFOError as exc:
        print(f"Error: {scrub_secrets(str(exc))}", file=sys.stderr)
        return 1

    if args.json:
        print(json.dumps({"operation": op.model_dump(mode="json")}, indent=2), file=stdout)
        return 0

    print(
        f"Synced operation={op.operation_id} site={op.site_id} "
        f"facility_job_id={op.facility_job_id} state={op.state.value}",
        file=stdout,
    )
    return 0


def _cmd_serve(
    args: argparse.Namespace,
    *,
    registry: Optional[SiteRegistry] = None,
    repo: Optional[CatalogRepository] = None,
) -> int:
    import uvicorn

    resolved_registry = _resolve_registry(
        offline_mock=args.offline_mock,
        site_config=args.site_config,
        injected_registry=registry,
    )
    resolved_repo = _resolve_repo(repo)
    static_dir = Path(args.static_dir) if args.static_dir else _default_static_dir()
    app = create_workbench_app(resolved_repo, resolved_registry, static_dir=static_dir)
    uvicorn.run(app, host=args.host, port=args.port)
    return 0


def _cmd_mcp_serve(
    args: argparse.Namespace,
    *,
    registry: Optional[SiteRegistry] = None,
    repo: Optional[CatalogRepository] = None,
) -> int:
    resolved_registry = _resolve_registry(
        offline_mock=args.offline_mock,
        site_config=args.site_config,
        injected_registry=registry,
    )
    resolved_repo = _resolve_repo(repo)
    server = create_mcp_server(resolved_repo, resolved_registry)
    server.run()
    return 0


def _cmd_benchmarks(
    args: argparse.Namespace,
    *,
    registry: Optional[SiteRegistry] = None,
    repo: Optional[CatalogRepository] = None,
    stdout: TextIO = sys.stdout,
) -> int:
    try:
        resolved_registry = _resolve_registry(
            offline_mock=args.offline_mock,
            site_config=args.site_config,
            injected_registry=registry,
        )
        resolved_repo = _resolve_repo(repo)
        orchestrator = _build_orchestrator(resolved_repo, resolved_registry)
        optimizer = OptimizationEngine(resolved_repo, orchestrator)
        rows = optimizer.compare_benchmarks(
            code_name=args.code,
            site_ids=[args.site] if args.site else None,
            limit=args.limit,
        )
    except CFOError as exc:
        print(f"Error: {scrub_secrets(str(exc))}", file=sys.stderr)
        return 1

    if args.json:
        print(json.dumps({"benchmarks": rows}, indent=2), file=stdout)
        return 0

    if not rows:
        print("No benchmarks recorded.", file=stdout)
        return 0

    for row in rows:
        print(
            f"{row['benchmark_id']} site={row['site_id']} code={row['code_name']} "
            f"gflops={row['throughput_gflops']} speedup={row['speedup_vs_baseline']}x "
            f"tts={row['time_to_solution_s']}s hwm={row['memory_hwm_gb']}GB "
            f"validated={row['validation_passed']} op={row['operation_id']}",
            file=stdout,
        )
    return 0


def _cmd_publish_preview(
    args: argparse.Namespace,
    *,
    registry: Optional[SiteRegistry] = None,
    repo: Optional[CatalogRepository] = None,
    stdout: TextIO = sys.stdout,
) -> int:
    try:
        resolved_registry: Optional[SiteRegistry] = None
        if (
            registry is not None
            or args.offline_mock
            or args.site_config
            or os.getenv("CFO_SITE_CONFIG", "").strip()
        ):
            resolved_registry = _resolve_registry(
                offline_mock=args.offline_mock,
                site_config=args.site_config,
                injected_registry=registry,
            )
        resolved_repo = _resolve_repo(repo)
        context = collect_dataset_publish_context(
            resolved_repo,
            resolved_registry,
            args.dataset_id,
        )
        if context is None:
            print(f"Error: Unknown dataset_id: {args.dataset_id!r}", file=sys.stderr)
            return 1
        dataset, operations, benchmarks, builds = context
        preview = StorageStagingService().build_amsc_publish_preview(
            dataset,
            operations,
            benchmarks,
            builds=builds,
            storage_roots=collect_registry_storage_roots(resolved_registry),
        )
    except CFOError as exc:
        print(f"Error: {scrub_secrets(str(exc))}", file=sys.stderr)
        return 1

    if args.json:
        print(json.dumps(preview, indent=2), file=stdout)
        return 0

    print(
        f"AmSC Publish Preview: dataset={args.dataset_id} ready_to_publish={preview['ready_to_publish']}",
        file=stdout,
    )
    for check in preview["public_bundle"]["pre_flight_checks"]:
        mark = "PASS" if check["passed"] else "FAIL"
        print(f"  [{mark}] {check['name']}: {check['message']}", file=stdout)
    print(f"  Redacted fields ({len(preview['redacted_fields'])}):", file=stdout)
    for field_path in preview["redacted_fields"]:
        print(f"    - {field_path}", file=stdout)
    return 0


def _cmd_schema_export(
    args: argparse.Namespace,
    *,
    stdout: TextIO = sys.stdout,
) -> int:
    from .schema_export import render_schema_bundle_json

    rendered = render_schema_bundle_json()
    if args.out:
        out_path = Path(args.out)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(rendered, encoding="utf-8")
        print(f"Wrote schema bundle to {out_path}", file=stdout)
    else:
        stdout.write(rendered)
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="cfo",
        description="Cross-Facility Orchestrator (CFO) CLI",
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    sites_p = subparsers.add_parser("sites", help="List configured DOE IRI v2 sites")
    sites_p.add_argument("--json", action="store_true", help="Emit snake_case JSON")
    sites_p.add_argument("--offline-mock", action="store_true", help="Use in-process mock IRI v2 sites")
    sites_p.add_argument("--site-config", default=None, help="Path to sites YAML file")

    doctor_p = subparsers.add_parser("doctor", help="Verify site config, IRI v2 routes, and MongoDB")
    doctor_p.add_argument("--site", required=True, help="Target site_id to inspect")
    doctor_p.add_argument(
        "--dump-redacted-schema",
        action="store_true",
        help="Emit key/type JSON schema skeleton with values scrubbed",
    )
    doctor_p.add_argument("--offline-mock", action="store_true", help="Use in-process mock IRI v2 sites")
    doctor_p.add_argument("--site-config", default=None, help="Path to sites YAML file")

    plan_p = subparsers.add_parser("plan", help="Render a dry-run JobPlan and persist PLANNED state")
    plan_p.add_argument("--pack", default="usqcd-benchmark", help="Workflow pack name")
    plan_p.add_argument("--site", required=True, help="Target site_id")
    plan_p.add_argument("--params-json", default=None, help="JSON object of workflow pack params")
    plan_p.add_argument("--param", action="append", default=[], help="KEY=VALUE param override")
    plan_p.add_argument("--dataset-id", default=None, help="Optional dataset_id")
    plan_p.add_argument("--build-id", default=None, help="Optional build_id")
    plan_p.add_argument("--json", action="store_true", help="Emit snake_case JSON")
    plan_p.add_argument("--offline-mock", action="store_true", help="Use in-process mock IRI v2 sites")
    plan_p.add_argument("--site-config", default=None, help="Path to sites YAML file")

    submit_p = subparsers.add_parser("submit", help="Approve and submit a persisted PLANNED job")
    submit_p.add_argument("--plan-id", required=True, help="Persisted plan_id to claim and submit")
    submit_p.add_argument("--confirm", action="store_true", help="Explicit submission confirmation")
    submit_p.add_argument("--json", action="store_true", help="Emit snake_case JSON")
    submit_p.add_argument("--offline-mock", action="store_true", help="Use in-process mock IRI v2 sites")
    submit_p.add_argument("--site-config", default=None, help="Path to sites YAML file")

    sync_p = subparsers.add_parser("sync", help="Sync IRI v2 job status and ingest .cfo_spool/ events")
    sync_p.add_argument("operation_id", help="Operation ID to synchronize")
    sync_p.add_argument("--json", action="store_true", help="Emit snake_case JSON")
    sync_p.add_argument("--offline-mock", action="store_true", help="Use in-process mock IRI v2 sites")
    sync_p.add_argument("--site-config", default=None, help="Path to sites YAML file")

    serve_p = subparsers.add_parser("serve", help="Run the FastAPI Workbench server")
    serve_p.add_argument("--host", default="0.0.0.0", help="Bind host")
    serve_p.add_argument("--port", type=int, default=8000, help="Bind port")
    serve_p.add_argument("--offline-mock", action="store_true", help="Use in-process mock IRI v2 sites")
    serve_p.add_argument("--site-config", default=None, help="Path to sites YAML file")
    serve_p.add_argument("--static-dir", default=None, help="Path to built SPA static directory")

    mcp_p = subparsers.add_parser("mcp-serve", help="Run the CFO MCP server over stdio")
    mcp_p.add_argument("--offline-mock", action="store_true", help="Use in-process mock IRI v2 sites")
    mcp_p.add_argument("--site-config", default=None, help="Path to sites YAML file")

    bench_p = subparsers.add_parser("benchmarks", help="Compare cross-facility benchmark runs")
    bench_p.add_argument("--code", default=None, help="Filter by USQCD code name (grid/quda/wit)")
    bench_p.add_argument("--site", default=None, help="Filter by site_id")
    bench_p.add_argument("--limit", type=int, default=20, help="Maximum benchmark rows to return")
    bench_p.add_argument("--json", action="store_true", help="Emit snake_case JSON")
    bench_p.add_argument("--offline-mock", action="store_true", help="Use in-process mock IRI v2 sites")
    bench_p.add_argument("--site-config", default=None, help="Path to sites YAML file")

    pub_p = subparsers.add_parser(
        "publish-preview",
        help="Preview private collaboration record vs. redacted AmSC / ILDG 2.0 public bundle",
    )
    pub_p.add_argument("dataset_id", help="Dataset ID to preview for public release")
    pub_p.add_argument("--json", action="store_true", help="Emit snake_case JSON")
    pub_p.add_argument("--offline-mock", action="store_true", help="Use in-process mock IRI v2 sites")
    pub_p.add_argument("--site-config", default=None, help="Path to sites YAML file")

    schema_p = subparsers.add_parser(
        "schema-export",
        help="Export deterministic MCP, WorkflowPack, and mdwf_db CLI schemas as JSON",
    )
    schema_p.add_argument(
        "--out",
        default=None,
        help="Output JSON file path (defaults to stdout if omitted)",
    )

    return parser


def run_cli(
    argv: Optional[Sequence[str]] = None,
    *,
    registry: Optional[SiteRegistry] = None,
    repo: Optional[CatalogRepository] = None,
    stdout: TextIO = sys.stdout,
) -> int:
    parser = build_parser()
    args = parser.parse_args(list(argv) if argv is not None else None)
    if args.command == "sites":
        return _cmd_sites(args, registry=registry, repo=repo, stdout=stdout)
    if args.command == "doctor":
        return _cmd_doctor(args, registry=registry, repo=repo, stdout=stdout)
    if args.command == "plan":
        return _cmd_plan(args, registry=registry, repo=repo, stdout=stdout)
    if args.command == "submit":
        return _cmd_submit(args, registry=registry, repo=repo, stdout=stdout)
    if args.command == "sync":
        return _cmd_sync(args, registry=registry, repo=repo, stdout=stdout)
    if args.command == "serve":
        return _cmd_serve(args, registry=registry, repo=repo)
    if args.command == "mcp-serve":
        return _cmd_mcp_serve(args, registry=registry, repo=repo)
    if args.command == "benchmarks":
        return _cmd_benchmarks(args, registry=registry, repo=repo, stdout=stdout)
    if args.command == "publish-preview":
        return _cmd_publish_preview(args, registry=registry, repo=repo, stdout=stdout)
    if args.command == "schema-export":
        return _cmd_schema_export(args, stdout=stdout)
    parser.error(f"Unknown command: {args.command}")
    return 2


def main(argv: Optional[Sequence[str]] = None) -> int:
    """Console script entrypoint for `cfo`."""
    return run_cli(argv)


if __name__ == "__main__":
    raise SystemExit(main())
