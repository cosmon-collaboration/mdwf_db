"""Deterministic JSON schema exporter for CFO MCP tools, workflow packs, and mdwf_db CLI."""

from __future__ import annotations

import asyncio
import json
from concurrent.futures import ThreadPoolExecutor
from typing import Any

from ..cli.introspect import get_command_metadata
from .catalog import InMemoryCatalogRepository
from .mcp_server import create_mcp_server
from .packs import USQCDBenchmarkPack
from .site import SiteRegistry


def _run_coro(coro: Any) -> Any:
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        return asyncio.run(coro)
    with ThreadPoolExecutor(max_workers=1) as pool:
        return pool.submit(asyncio.run, coro).result()


def _extract_mcp_tools() -> list[dict[str, Any]]:
    server = create_mcp_server(InMemoryCatalogRepository(), SiteRegistry.offline_mock())
    raw_tools = _run_coro(server.list_tools())
    tools: list[dict[str, Any]] = []
    for tool in raw_tools:
        input_schema = getattr(tool, "input_schema", None)
        if input_schema is None:
            input_schema = getattr(tool, "inputSchema", None)
        output_schema = getattr(tool, "output_schema", None)
        if output_schema is None:
            output_schema = getattr(tool, "outputSchema", None)

        entry: dict[str, Any] = {
            "name": str(tool.name),
            "description": str(getattr(tool, "description", "") or "").strip(),
            "input_schema": dict(input_schema) if isinstance(input_schema, dict) else {},
        }
        if isinstance(output_schema, dict):
            entry["output_schema"] = dict(output_schema)
        tools.append(entry)

    tools.sort(key=lambda item: item["name"])
    return tools


def build_schema_bundle() -> dict[str, Any]:
    """Build a deterministic, timestamp-free schema bundle for external AI agents."""
    packs = [USQCDBenchmarkPack()]
    workflow_packs = {
        pack.pack_name: pack.parameter_schema()
        for pack in sorted(packs, key=lambda p: p.pack_name)
    }

    raw_commands = get_command_metadata()
    mdwf_db_commands = {name: raw_commands[name] for name in sorted(raw_commands.keys())}

    return {
        "schema_version": "cfo-ai-schemas-v1",
        "mcp_tools": _extract_mcp_tools(),
        "workflow_packs": workflow_packs,
        "mdwf_db_commands": mdwf_db_commands,
    }


def render_schema_bundle_json() -> str:
    """Render the deterministic schema bundle as canonical sorted JSON with trailing newline."""
    return json.dumps(build_schema_bundle(), indent=2, sort_keys=True) + "\n"
