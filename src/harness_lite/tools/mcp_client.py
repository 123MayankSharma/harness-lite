"""Fault-isolated MCP Client (stdio, Streamable HTTP, SSE) exposing `mcp__<server>__<tool>`."""

from __future__ import annotations

import asyncio
import json
import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import anyio
import httpx
from pydantic import BaseModel, ConfigDict

from harness_lite.config.models_catalog import expand_env_vars
from harness_lite.domain.models import ToolCallBinding, ToolOutputStatus
from harness_lite.tools.executor import ToolHandlerResponse
from harness_lite.tools.registry import ToolDefinition, ToolRegistry


class _DynamicMCPArgs(BaseModel):
    model_config = ConfigDict(extra="allow")


@dataclass
class MCPServerStatus:
    name: str
    transport: str
    status: str = "disconnected"  # connected | error | disconnected
    error: str | None = None
    tools: list[str] = field(default_factory=list)


class _StdioMCPConnection:
    def __init__(self, command: str, args: list[str], env: dict[str, str]) -> None:
        self._command = command
        self._args = args
        self._env = env
        self._proc: asyncio.subprocess.Process | None = None
        self._req_id = 0
        self._lock = asyncio.Lock()

    async def connect(self) -> None:
        run_env = dict(os.environ)
        run_env.update(self._env)
        self._proc = await asyncio.create_subprocess_exec(
            self._command,
            *self._args,
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            env=run_env,
        )
        await self.request(
            "initialize",
            {
                "protocolVersion": "2024-11-05",
                "capabilities": {},
                "clientInfo": {"name": "harness-lite", "version": "0.2.0"},
            },
        )

    async def request(self, method: str, params: dict[str, Any] | None = None) -> dict[str, Any]:
        async with self._lock:
            assert self._proc is not None and self._proc.stdin and self._proc.stdout
            self._req_id += 1
            msg = {"jsonrpc": "2.0", "id": self._req_id, "method": method, "params": params or {}}
            self._proc.stdin.write((json.dumps(msg) + "\n").encode("utf-8"))
            await self._proc.stdin.drain()
            line = await asyncio.wait_for(self._proc.stdout.readline(), timeout=15.0)
            if not line:
                raise RuntimeError("MCP stdio server closed stdout unexpectedly")
            resp = json.loads(line.decode("utf-8"))
            if "error" in resp:
                raise RuntimeError(f"MCP error: {resp['error']}")
            return dict(resp.get("result") or {})

    async def close(self) -> None:
        if self._proc is not None and self._proc.returncode is None:
            self._proc.terminate()
            try:
                await asyncio.wait_for(self._proc.wait(), timeout=2.0)
            except asyncio.TimeoutError:
                self._proc.kill()
        self._proc = None


class _HttpMCPConnection:
    def __init__(self, url: str, headers: dict[str, str], client: httpx.AsyncClient | None = None) -> None:
        self._url = url
        self._headers = {"Content-Type": "application/json", **headers}
        self._client = client or httpx.AsyncClient(timeout=15.0)
        self._owns_client = client is None
        self._req_id = 0

    async def connect(self) -> None:
        await self.request(
            "initialize",
            {
                "protocolVersion": "2024-11-05",
                "capabilities": {},
                "clientInfo": {"name": "harness-lite", "version": "0.2.0"},
            },
        )

    async def request(self, method: str, params: dict[str, Any] | None = None) -> dict[str, Any]:
        self._req_id += 1
        body = {"jsonrpc": "2.0", "id": self._req_id, "method": method, "params": params or {}}
        resp = await self._client.post(self._url, headers=self._headers, json=body)
        resp.raise_for_status()
        ct = resp.headers.get("content-type", "")
        if "text/event-stream" in ct:
            for line in resp.text.splitlines():
                if line.startswith("data:"):
                    doc = json.loads(line[5:].strip())
                    if "result" in doc:
                        return dict(doc["result"])
                    if "error" in doc:
                        raise RuntimeError(f"MCP SSE error: {doc['error']}")
            return {}
        doc = resp.json()
        if "error" in doc:
            raise RuntimeError(f"MCP HTTP error: {doc['error']}")
        return dict(doc.get("result") or {})

    async def close(self) -> None:
        if self._owns_client:
            await self._client.aclose()


class MCPManager:
    """Discovers MCP servers from mcp.json files, fault-isolates each server, and registers tools."""

    def __init__(
        self,
        *,
        harness_home: Path,
        workspace_root: Path,
        extra_config: Path | None = None,
        env: dict[str, str] | None = None,
        http_client: httpx.AsyncClient | None = None,
    ) -> None:
        self._harness_home = harness_home
        self._workspace_root = workspace_root
        self._extra_config = extra_config
        self._env = env if env is not None else dict(os.environ)
        self._http_client = http_client
        self._connections: dict[str, Any] = {}
        self.statuses: dict[str, MCPServerStatus] = {}

    def _load_server_configs(self) -> dict[str, dict[str, Any]]:
        paths = [
            self._harness_home / "mcp.json",
            self._workspace_root / ".mcp.json",
        ]
        if self._extra_config:
            paths.append(self._extra_config)

        merged: dict[str, dict[str, Any]] = {}
        for p in paths:
            if not p.exists():
                continue
            try:
                doc = json.loads(p.read_text(encoding="utf-8"))
                servers = doc.get("mcpServers", doc.get("servers", {}))
                if isinstance(servers, dict):
                    merged.update(servers)
            except Exception as exc:
                self.statuses[p.name] = MCPServerStatus(
                    name=p.name, transport="config", status="error", error=str(exc)
                )
        return merged

    async def start_and_register(self, registry: ToolRegistry) -> list[MCPServerStatus]:
        configs = self._load_server_configs()
        for name, cfg in configs.items():
            if not isinstance(cfg, dict) or cfg.get("enabled") is False:
                continue
            transport = str(cfg.get("transport") or ("http" if cfg.get("url") else "stdio"))
            st = MCPServerStatus(name=name, transport=transport)
            self.statuses[name] = st
            try:
                if transport in ("http", "sse", "streamable-http"):
                    url = expand_env_vars(str(cfg["url"]), self._env)
                    headers = {
                        str(k): expand_env_vars(str(v), self._env)
                        for k, v in (cfg.get("headers") or {}).items()
                    }
                    conn: Any = _HttpMCPConnection(url, headers, client=self._http_client)
                else:
                    cmd = expand_env_vars(str(cfg["command"]), self._env)
                    cmd_args = [expand_env_vars(str(a), self._env) for a in (cfg.get("args") or [])]
                    srv_env = {
                        str(k): expand_env_vars(str(v), self._env)
                        for k, v in (cfg.get("env") or {}).items()
                    }
                    conn = _StdioMCPConnection(cmd, cmd_args, srv_env)

                await conn.connect()
                tools_res = await conn.request("tools/list", {})
                self._connections[name] = conn
                st.status = "connected"
                for tool_info in tools_res.get("tools", []):
                    tname = str(tool_info["name"])
                    full_name = f"mcp__{name}__{tname}"
                    st.tools.append(full_name)
                    self._register_mcp_tool(
                        registry, conn, full_name, tname, str(tool_info.get("description", ""))
                    )
            except Exception as exc:
                st.status = "error"
                st.error = str(exc)
        return list(self.statuses.values())

    def _register_mcp_tool(
        self,
        registry: ToolRegistry,
        conn: Any,
        full_name: str,
        remote_name: str,
        description: str,
    ) -> None:
        async def _handler(
            args: _DynamicMCPArgs, *, binding: ToolCallBinding, cancel_scope: anyio.CancelScope
        ) -> ToolHandlerResponse:
            res = await conn.request(
                "tools/call", {"name": remote_name, "arguments": args.model_dump()}
            )
            content = res.get("content") or []
            texts = [
                str(c.get("text", c)) if isinstance(c, dict) else str(c) for c in content
            ]
            is_err = bool(res.get("isError", False))
            return ToolHandlerResponse(
                output_text="\n".join(texts) or json.dumps(res),
                status=ToolOutputStatus.ERROR if is_err else ToolOutputStatus.OK,
            )

        registry.register(
            ToolDefinition(
                name=full_name,
                description=description or f"MCP tool {remote_name}",
                args_model=_DynamicMCPArgs,
                handler=_handler,
                is_mutating=True,
            )
        )

    async def close(self) -> None:
        for conn in list(self._connections.values()):
            try:
                await conn.close()
            except Exception:
                pass
        self._connections.clear()
