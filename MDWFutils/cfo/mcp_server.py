"""First-class MCP server exposing CFO site and catalog tools (Slice 0)."""

from __future__ import annotations

from typing import Any

try:
    from mcp.server.fastmcp import FastMCP
except ImportError:  # mcp >= 2.0 renamed FastMCP to MCPServer
    from mcp.server.mcpserver import MCPServer as FastMCP

from .catalog import CatalogRepository, EventRecord
from .site import SiteRegistry, collect_site_summaries


def create_mcp_server(repo: CatalogRepository, registry: SiteRegistry) -> FastMCP:
    """Create the CFO MCP server and register Slice 0 tools."""
    server = FastMCP("cfo-workbench")

    @server.tool()
    def cfo_list_sites(include_status: bool = True) -> dict[str, Any]:
        """List registered DOE IRI v2 sites with live status and allocation snapshots."""
        summaries = collect_site_summaries(registry, include_status=include_status)
        sites_payload = [summary.model_dump(mode="json") for summary in summaries]
        event = EventRecord(
            source="mcp",
            event_type="tool_call",
            site_id=None,
            operation_id=None,
            payload={
                "tool": "cfo_list_sites",
                "include_status": include_status,
                "site_count": len(sites_payload),
            },
        )
        repo.ingest_events([event])
        return {"sites": sites_payload}

    return server
