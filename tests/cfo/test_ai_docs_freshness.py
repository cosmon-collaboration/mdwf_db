"""Freshness and completeness gate for deterministic AI tool/schema documentation."""

from __future__ import annotations

import json
from pathlib import Path

from MDWFutils.cfo.cli import run_cli
from MDWFutils.cfo.schema_export import build_schema_bundle, render_schema_bundle_json

REPO_ROOT = Path(__file__).resolve().parents[2]
TOOL_SCHEMAS_PATH = REPO_ROOT / "docs" / "ai" / "tool-schemas.json"

EXPECTED_MCP_TOOLS = [
    "cfo_diagnose_and_propose",
    "cfo_list_sites",
    "cfo_plan_job",
    "cfo_preview_amsc_publish",
    "cfo_promote_defaults",
    "cfo_query_catalog",
    "cfo_submit_job",
    "cfo_sync_operation",
]


def test_tool_schemas_json_is_fresh_and_byte_deterministic() -> None:
    assert TOOL_SCHEMAS_PATH.is_file(), (
        "Missing docs/ai/tool-schemas.json; run 'cfo schema-export --out docs/ai/tool-schemas.json'."
    )
    rendered_first = render_schema_bundle_json()
    rendered_second = render_schema_bundle_json()
    assert rendered_first == rendered_second
    assert TOOL_SCHEMAS_PATH.read_text(encoding="utf-8") == rendered_first


def test_schema_bundle_contains_all_mcp_tools_workflow_packs_and_cli_commands() -> None:
    bundle = build_schema_bundle()
    tool_names = [tool["name"] for tool in bundle["mcp_tools"]]
    assert tool_names == EXPECTED_MCP_TOOLS

    for tool in bundle["mcp_tools"]:
        assert tool["description"]
        assert tool["input_schema"]["type"] == "object"

    assert "usqcd-benchmark" in bundle["workflow_packs"]
    pack_schema = bundle["workflow_packs"]["usqcd-benchmark"]
    assert "properties" in pack_schema
    assert "code_name" in pack_schema["properties"]

    commands = bundle["mdwf_db_commands"]
    assert len(commands) > 0
    assert list(commands.keys()) == sorted(commands.keys())
    assert "smear-script" in commands


def test_cli_schema_export_writes_deterministic_json(tmp_path: Path) -> None:
    out_file = tmp_path / "tool-schemas.json"
    rc = run_cli(["schema-export", "--out", str(out_file)])
    assert rc == 0
    assert out_file.read_text(encoding="utf-8") == TOOL_SCHEMAS_PATH.read_text(encoding="utf-8")
    parsed = json.loads(out_file.read_text(encoding="utf-8"))
    assert len(parsed["mcp_tools"]) == 8
