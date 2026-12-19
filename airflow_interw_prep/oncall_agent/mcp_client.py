"""Sync helpers to talk to the on-call MCP server over stdio from LangGraph nodes."""
import asyncio
import contextlib
import json
import sys
from collections.abc import Awaitable, Callable
from typing import Any

from mcp import ClientSession
from mcp.client.stdio import StdioServerParameters, stdio_client

from oncall_agent import config

SERVER = StdioServerParameters(command=sys.executable, args=["-m", "oncall_agent.mcp_server"],
                               cwd=str(config.PROJECT_DIR))
DESTRUCTIVE_TOOLS = {"clear_and_retry_task"}


def _text(result) -> str:
    parts = [c.text for c in getattr(result, "content", []) if getattr(c, "type", "") == "text"]
    text = "\n".join(parts)
    if getattr(result, "is_error", False):
        return f"ERROR: {text}"
    return text


@contextlib.asynccontextmanager
async def session():
    with open(config.STATE_DIR / "mcp_server.log", "a") as errlog:      # keep server stderr out of the CLI
        async with stdio_client(SERVER, errlog=errlog) as (read, write):
            async with ClientSession(read, write) as s:
                await s.initialize()
                yield s


async def call(s: ClientSession, name: str, args: dict[str, Any]) -> str:
    return _text(await s.call_tool(name, args))


def run(fn: Callable[[ClientSession], Awaitable[Any]]) -> Any:
    """Open one MCP session, run `fn(session)`, close it. Used from sync LangGraph nodes."""
    config.STATE_DIR.mkdir(parents=True, exist_ok=True)

    async def _main():
        async with session() as s:
            return await fn(s)
    return asyncio.run(_main())


def call_sync(name: str, args: dict[str, Any]) -> str:
    return run(lambda s: call(s, name, args))


def anthropic_tool_defs(s_tools, include_destructive: bool = False) -> list[dict]:
    """Convert MCP tool listings to Claude tool definitions."""
    defs = []
    for t in s_tools:
        if t.name in DESTRUCTIVE_TOOLS and not include_destructive:
            continue
        schema = json.loads(json.dumps(t.input_schema))          # copy
        schema.pop("title", None)
        schema["additionalProperties"] = False
        for p in schema.get("properties", {}).values():
            p.pop("title", None)
        defs.append({"name": t.name, "description": t.description or "", "input_schema": schema})
    return defs
