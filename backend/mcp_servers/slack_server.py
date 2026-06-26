"""
MCP server: Slack messages.

Tools
  send_slack_message   tell the business users or the data engineers something

Run:  python backend/mcp_servers/slack_server.py
"""
from typing import Literal

from mcp.server.fastmcp import FastMCP

from backend.services.stack_clients import slack

server = FastMCP("slack", log_level="WARNING")


@server.tool()
def send_slack_message(audience: Literal["business", "engineers"], message: str) -> bool:
    """Post a message. Returns True when Slack accepted it, False when it is not set up."""
    return slack.tell(audience, message)


if __name__ == "__main__":
    server.run()
