"""
MCP server: the Postgres schema where pipeline results land.

Tools
  ensure_result_tables        create the result tables before a pipeline starts writing

Run:  python backend/mcp_servers/results_server.py
"""
from typing import Any, Dict, List

from mcp.server.fastmcp import FastMCP

from backend.pipeline.postgres_sql import ResultTable
from backend.services.stack_clients import results_store

server = FastMCP("results", log_level="WARNING")


@server.tool()
def ensure_result_tables(tables: List[Dict[str, Any]]) -> List[str]:
    """Create missing result tables. Each is {table, columns: {name: postgres_type}}."""
    wanted = [ResultTable.model_validate(table) for table in tables]
    return [results_store.ensure_table(table.table, table.columns) for table in wanted]


if __name__ == "__main__":
    server.run()
