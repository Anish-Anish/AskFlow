"""
MCP server: the scheduler that runs live pipelines against Postgres.

Tools
  register_pipeline    start running a pipeline every few seconds
  unregister_pipeline  stop running it
  get_pipeline_status  last run, rows written, last error

This process only records what should run; the API server's scheduler thread runs it.

Run:  python backend/mcp_servers/scheduler_server.py
"""
from typing import Any, Dict

from mcp.server.fastmcp import FastMCP

from backend.services.scheduler import scheduler

server = FastMCP("scheduler", log_level="WARNING")


@server.tool()
def register_pipeline(request_id: str, pipeline_name: str, pipeline_yaml: str) -> Dict[str, Any]:
    """Run this pipeline on the polling interval from now on."""
    schedule_id = scheduler.register(request_id, pipeline_name, pipeline_yaml)
    return {"schedule_id": schedule_id, "interval_seconds": scheduler.interval}


@server.tool()
def unregister_pipeline(schedule_id: str) -> Dict[str, str]:
    """Stop running a pipeline."""
    scheduler.unregister(schedule_id)
    return {"schedule_id": schedule_id, "state": "STOPPED"}


@server.tool()
def get_pipeline_status(schedule_id: str) -> Dict[str, Any]:
    """How a pipeline's runs are going."""
    return scheduler.status(schedule_id) or {"schedule_id": schedule_id, "state": "UNKNOWN"}


if __name__ == "__main__":
    server.run()
