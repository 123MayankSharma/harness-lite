"""Phase 4 tests: PermissionManager single-use binding, path guard, hooks, tools, sandboxes & MCP.

Includes adversarial red-team tests for path traversal, shell rule chaining injection,
approval token replay/tampering, ambiguous edit_file, local-LLM coercion, and MCP fault isolation.
"""

from __future__ import annotations

import json
import os
import sys
from pathlib import Path
from typing import Any

import anyio
import httpx
import pytest

from harness_lite.config import AgentsMdLoader, load_settings
from harness_lite.domain import (
    AgentRecord,
    AgentState,
    ApprovalBindingMismatchError,
    CheckpointPhase,
    CheckpointRecord,
    PathBoundaryError,
    PendingRequestRecord,
    PendingRequestStatus,
    PendingRequestType,
    PermissionMode,
    PermissionScope,
    PolicyDecision,
    SessionRecord,
    ToolCallBinding,
    ToolExecutionRecord,
    ToolExecutionStatus,
    ToolOutputStatus,
)
from harness_lite.permissions import PermissionManager, resolve_safe_path
from harness_lite.runtime.hooks import HookManager
from harness_lite.storage import SqliteStateStore
from harness_lite.tools import (
    MCPManager,
    ToolExecutor,
    ToolRegistry,
    register_builtin_tools,
)
from harness_lite.tools.sandboxes import DockerSandbox, MicroVMSandbox, NoneSandbox


class TestPathGuardAndPermissions:
    def test_adversarial_path_traversal_null_byte_and_symlink_escape(self, tmp_path: Path) -> None:
        ws = tmp_path / "workspace"
        outside = tmp_path / "secret_outside"
        ws.mkdir()
        outside.mkdir()
        (outside / "secret.txt").write_text("TOP_SECRET", encoding="utf-8")

        # Valid inside path
        ok = resolve_safe_path("src/app.py", ws)
        assert ok == (ws / "src" / "app.py").resolve()

        # Attack 1: .. traversal
        with pytest.raises(PathBoundaryError):
            resolve_safe_path("../secret_outside/secret.txt", ws)

        # Attack 2: absolute outside path
        with pytest.raises(PathBoundaryError):
            resolve_safe_path(str(outside / "secret.txt"), ws)

        # Attack 3: null byte injection
        with pytest.raises(PathBoundaryError):
            resolve_safe_path("ok.txt\x00../../etc/passwd", ws)

        # Attack 4: symlink pointing outside workspace (skip only if OS denies symlink creation)
        link = ws / "escape_link"
        try:
            os.symlink(outside, link, target_is_directory=True)
        except OSError:
            pass
        else:
            with pytest.raises(PathBoundaryError):
                resolve_safe_path("escape_link/secret.txt", ws)
            with pytest.raises(PathBoundaryError):
                resolve_safe_path("escape_link/new_file_nonexistent.txt", ws)

    async def test_adversarial_shell_chaining_bypass_and_deny_precedence(
        self, tmp_path: Path
    ) -> None:
        store = SqliteStateStore(":memory:")
        await store.open()
        try:
            pm = PermissionManager(store=store)
            scope = PermissionScope(
                mode=PermissionMode.STRICT,
                allow_rules=["shell(pytest*)"],
                deny_rules=["shell(rm -rf*)"],
            )

            def _bind(cmd: str) -> ToolCallBinding:
                return ToolCallBinding(
                    request_id="req_1",
                    session_id="s1",
                    agent_id="ag1",
                    checkpoint_id="chk1",
                    tool_call_id="tc1",
                    tool_name="shell",
                    arguments={"command": cmd},
                    working_directory=str(tmp_path),
                )

            # Clean command matches allow rule
            assert (await pm.evaluate(_bind("pytest -q tests/"), scope)).decision == PolicyDecision.ALLOW

            # Adversarial shell-chaining attacks MUST NOT match `shell(pytest*)` allow rule!
            for attack_cmd in [
                "pytest && whoami",
                "pytest; echo pwned",
                "pytest | cat /etc/passwd",
                "pytest\necho injected",
                "pytest $(whoami)",
            ]:
                res = await pm.evaluate(_bind(attack_cmd), scope)
                assert res.decision == PolicyDecision.ASK, f"Bypass succeeded for: {attack_cmd}"

            # Chained deny rule MUST DENY even in FULL_AUTO mode!
            full_auto_scope = PermissionScope(
                mode=PermissionMode.FULL_AUTO,
                deny_rules=["shell(rm -rf*)"],
            )
            deny_res = await pm.evaluate(_bind("echo hi && rm -rf /tmp/foo"), full_auto_scope)
            assert deny_res.decision == PolicyDecision.DENY
        finally:
            await store.close()

    async def test_adversarial_single_use_approval_replay_and_tamper_attacks(
        self, tmp_path: Path
    ) -> None:
        store = SqliteStateStore(":memory:")
        await store.open()
        try:
            sess = await store.create_session(SessionRecord(workspace_root=str(tmp_path), workspace_id="w"))
            ag = await store.create_agent(
                AgentRecord(
                    agent_id="ag_1",
                    session_id=sess.session_id,
                    model_ref="mock:m",
                    working_directory=str(tmp_path),
                    state=AgentState.READY,
                )
            )
            cp = await store.save_checkpoint(
                CheckpointRecord(
                    session_id=sess.session_id,
                    agent_id=ag.agent_id,
                    step_index=1,
                    phase=CheckpointPhase.PENDING_TOOL_APPROVAL,
                    agent_state=AgentState.WAITING_FOR_APPROVAL,
                    wal_lsn=1,
                    request_id="req_cp",
                )
            )
            binding = ToolCallBinding(
                request_id="req_exact_1",
                session_id=sess.session_id,
                agent_id=ag.agent_id,
                checkpoint_id=cp.checkpoint_id,
                tool_call_id="tc_1",
                tool_name="shell",
                arguments={"command": "echo hello"},
                working_directory=str(tmp_path),
            )
            texec = await store.upsert_tool_execution(
                ToolExecutionRecord(
                    request_id=binding.request_id,
                    session_id=sess.session_id,
                    agent_id=ag.agent_id,
                    checkpoint_id=cp.checkpoint_id,
                    tool_call_id="tc_1",
                    tool_name="shell",
                    arguments={"command": "echo hello"},
                    working_directory=str(tmp_path),
                    policy_decision=PolicyDecision.ASK,
                    status=ToolExecutionStatus.PENDING_APPROVAL,
                )
            )
            preq = await store.create_pending_request(
                PendingRequestRecord(
                    request_id=binding.request_id,
                    session_id=sess.session_id,
                    agent_id=ag.agent_id,
                    checkpoint_id=cp.checkpoint_id,
                    request_type=PendingRequestType.TOOL_APPROVAL,
                    tool_execution_id=texec.tool_execution_id,
                    bound_tool_name=binding.tool_name,
                    bound_args_sha256=binding.args_sha256,
                    bound_working_dir=binding.working_directory,
                    binding_fingerprint=binding.binding_fingerprint(),
                )
            )
            await store.resolve_pending_request(
                preq.pending_request_id,
                new_status=PendingRequestStatus.APPROVED,
                resolution={"approved": True},
            )
            pm = PermissionManager(store=store)

            # Attack 1: Mutated command argument using the same approval -> REJECTED!
            mutated_args = ToolCallBinding(
                request_id=binding.request_id,
                session_id=sess.session_id,
                agent_id=ag.agent_id,
                checkpoint_id=cp.checkpoint_id,
                tool_call_id="tc_1",
                tool_name="shell",
                arguments={"command": "echo evil"},
                working_directory=str(tmp_path),
            )
            with pytest.raises(ApprovalBindingMismatchError):
                await pm.verify_and_consume_approval(
                    mutated_args,
                    pending_request_id=preq.pending_request_id,
                    tool_execution_id=texec.tool_execution_id,
                    execution_id="exec_1",
                )

            # Attack 2: Different checkpoint_id -> REJECTED!
            mutated_cp = ToolCallBinding(
                request_id=binding.request_id,
                session_id=sess.session_id,
                agent_id=ag.agent_id,
                checkpoint_id="chk_other",
                tool_call_id="tc_1",
                tool_name="shell",
                arguments={"command": "echo hello"},
                working_directory=str(tmp_path),
            )
            with pytest.raises(ApprovalBindingMismatchError):
                await pm.verify_and_consume_approval(
                    mutated_cp,
                    pending_request_id=preq.pending_request_id,
                    tool_execution_id=texec.tool_execution_id,
                    execution_id="exec_1",
                )

            # Legitimate single-use consumption succeeds ONCE
            await pm.verify_and_consume_approval(
                binding,
                pending_request_id=preq.pending_request_id,
                tool_execution_id=texec.tool_execution_id,
                execution_id="exec_1",
            )

            # Attack 3: Replaying the EXACT same approval a second time -> REJECTED!
            with pytest.raises(ApprovalBindingMismatchError, match="already consumed"):
                await pm.verify_and_consume_approval(
                    binding,
                    pending_request_id=preq.pending_request_id,
                    tool_execution_id=texec.tool_execution_id,
                    execution_id="exec_2",
                )
        finally:
            await store.close()

    async def test_default_mode_only_asks_for_commands_and_command_config(self, tmp_path: Path) -> None:
        scope = load_settings(workspace_root=tmp_path, env={"HARNESS_HOME": str(tmp_path / "home")}).permissions
        assert scope.mode == PermissionMode.AUTO_EDIT
        pm = PermissionManager(store=SqliteStateStore(":memory:"))

        async def decide(tool: str, scope: PermissionScope = scope, **arguments: str) -> PolicyDecision:
            binding = ToolCallBinding(
                request_id="r", session_id="s", agent_id="a", checkpoint_id="c", tool_call_id="t",
                tool_name=tool, arguments=arguments, working_directory=str(tmp_path),
            )
            return (await pm.evaluate(binding, scope)).decision

        for tool in ("spawn_agent", "wait_agent", "list_agents", "cancel_agent"):
            assert await decide(tool) == PolicyDecision.ALLOW
            assert await decide(tool, PermissionScope(mode=PermissionMode.STRICT)) == PolicyDecision.ALLOW
        no_spawn = PermissionScope(mode=PermissionMode.AUTO_EDIT, deny_rules=["spawn_agent"])
        assert await decide("spawn_agent", no_spawn) == PolicyDecision.DENY

        assert await decide("read_file", path="app.py") == PolicyDecision.ALLOW
        assert await decide("write_file", path="app.py", content="x") == PolicyDecision.ALLOW
        assert await decide("shell", command="echo hi") == PolicyDecision.ASK
        assert await decide("mcp__github__create_issue") == PolicyDecision.ASK
        assert await decide("merge_worktree", worktree_id="wt") == PolicyDecision.ASK
        for path in (".git/hooks/pre-commit", ".GIT/config", ".harness-lite/config.toml", "sub/../.mcp.json"):
            assert await decide("write_file", path=path, content="x") == PolicyDecision.ASK

    async def test_hooks_pre_tool_use_deny_and_diff_preview_coercion(self, tmp_path: Path) -> None:
        store = SqliteStateStore(":memory:")
        await store.open()
        try:
            (tmp_path / "code.py").write_text("x = 1\nx = 1\n", encoding="utf-8")
            hooks = HookManager()

            async def _block_secret(payload: dict) -> dict | None:
                if "secret" in str(payload.get("arguments")):
                    return {"allow": False, "reason": "Secret access blocked by hook"}
                return None

            hooks.register_python_hook("PreToolUse", _block_secret)
            pm = PermissionManager(store=store, hooks=hooks)

            # PreToolUse hook blocks even in full-auto
            b_sec = ToolCallBinding(
                request_id="r1",
                session_id="s1",
                agent_id="a1",
                checkpoint_id="c1",
                tool_call_id="tc1",
                tool_name="read_file",
                arguments={"path": "secret.env"},
                working_directory=str(tmp_path),
            )
            res = await pm.evaluate(b_sec, PermissionScope(mode=PermissionMode.FULL_AUTO))
            assert res.decision == PolicyDecision.DENY and "Secret access" in res.reason

            # Local-LLM string "False" in edit_file diff preview replaces ONLY 1 occurrence (not bool("False")==True!)
            b_edit = ToolCallBinding(
                request_id="r2",
                session_id="s1",
                agent_id="a1",
                checkpoint_id="c1",
                tool_call_id="tc2",
                tool_name="edit_file",
                arguments={"path": "code.py", "old_str": "x = 1", "new_str": "x = 2", "replace_all": "False"},
                working_directory=str(tmp_path),
            )
            res_edit = await pm.evaluate(b_edit, PermissionScope(mode=PermissionMode.STRICT))
            assert res_edit.decision == PolicyDecision.ASK
            assert res_edit.diff_preview is not None
            assert res_edit.diff_preview.count("+x = 2") == 1
        finally:
            await store.close()


class TestBuiltinsExecutorSandboxesAndMCP:
    async def test_builtins_coercion_ambiguity_truncation_idempotency_and_in_memory(
        self, tmp_path: Path
    ) -> None:
        ws = tmp_path / "ws"
        home = tmp_path / "home"
        ws.mkdir()
        home.mkdir()
        (ws / ".gitignore").write_text("ignored_dir/\n*.log\n", encoding="utf-8")
        (ws / "ignored_dir").mkdir()
        (ws / "ignored_dir" / "skip.py").write_text("ignore me", encoding="utf-8")
        (ws / "sub").mkdir()
        (ws / "sub" / "AGENTS.md").write_text("Subdir convention.", encoding="utf-8")
        (ws / "sub" / "mod.py").write_text("alpha = 1\nalpha = 1\nbeta = 2\n", encoding="utf-8")
        (ws / "root.py").write_text("print('root')\n", encoding="utf-8")

        store = SqliteStateStore(":memory:")
        await store.open()
        try:
            sess = await store.create_session(SessionRecord(workspace_root=str(ws), workspace_id="w"))
            ag = await store.create_agent(
                AgentRecord(
                    agent_id="ag_tools",
                    session_id=sess.session_id,
                    model_ref="mock:m",
                    working_directory=str(ws),
                    state=AgentState.RUNNING,
                )
            )
            reg = ToolRegistry()
            sandbox = NoneSandbox()
            agents_md = AgentsMdLoader(harness_home=home, workspace_root=ws)
            register_builtin_tools(reg, sandbox=sandbox, agents_md=agents_md)
            executor = ToolExecutor(
                registry=reg,
                store=store,
                artifacts_dir=tmp_path / "should_not_exist",
                in_memory=True,
                max_chars=500,
                max_lines=20,
            )

            async def _run(req_id: str, name: str, args: dict) -> Any:
                b = ToolCallBinding(
                    request_id=req_id,
                    session_id=sess.session_id,
                    agent_id=ag.agent_id,
                    checkpoint_id="chk1",
                    tool_call_id="tc",
                    tool_name=name,
                    arguments=args,
                    working_directory=str(ws),
                )
                return await executor.execute(
                    b, execution_id="ex1", tool_execution_id="te1", cancel_scope=anyio.CancelScope()
                )

            # 1. read_file loads scoped AGENTS.md + 1-based line numbers
            r_read = await _run("r_read", "read_file", {"path": "sub/mod.py"})
            assert r_read.output.status == ToolOutputStatus.OK
            assert "Subdir convention." in r_read.output.summary_text
            assert "    1 | alpha = 1" in r_read.output.summary_text

            # 2. edit_file with local-LLM string "False" MUST fail loudly on 2 ambiguous matches
            r_ambig = await _run(
                "r_ambig",
                "edit_file",
                {"path": "sub/mod.py", "old_str": "alpha = 1", "new_str": "alpha = 9", "replace_all": "False"},
            )
            assert r_ambig.output.status == ToolOutputStatus.ERROR
            assert "matched 2 locations" in r_ambig.output.summary_text

            # 3. edit_file with local-LLM string "True" succeeds cleanly
            r_edit = await _run(
                "r_edit",
                "edit_file",
                {"path": "sub/mod.py", "old_str": "alpha = 1", "new_str": "alpha = 9", "replace_all": "True"},
            )
            assert r_edit.output.status == ToolOutputStatus.OK
            assert (ws / "sub" / "mod.py").read_text(encoding="utf-8").count("alpha = 9") == 2

            # 4. glob **/*.py finds BOTH root.py and sub/mod.py while ignoring ignored_dir/skip.py
            r_glob = await _run("r_glob", "glob", {"pattern": "**/*.py"})
            assert "root.py" in r_glob.output.summary_text
            assert "sub/mod.py" in r_glob.output.summary_text
            assert "skip.py" not in r_glob.output.summary_text

            # 5. grep finds edited symbol
            r_grep = await _run("r_grep", "grep", {"pattern": "alpha = 9"})
            assert "mod.py" in r_grep.output.summary_text

            # 6. shell runs through NoneSandbox + truncates large output + writes ZERO artifacts in --in-memory
            py = sys.executable
            r_sh = await _run(
                "r_sh",
                "shell",
                {"command": f'"{py}" -c "print(\'LINE \' * 2000)"'},
            )
            assert r_sh.output.status == ToolOutputStatus.OK
            assert r_sh.output.truncated is True
            assert not (tmp_path / "should_not_exist").exists()

            # 7. Idempotency: re-running with same request_id returns cached tool_output_id
            r_sh_dup = await _run(
                "r_sh",
                "shell",
                {"command": f'"{py}" -c "print(\'DIFFERENT\')"'},
            )
            assert r_sh_dup.output.tool_output_id == r_sh.output.tool_output_id

            # 8. Sandbox health checks emit honest host warning / platform remediation
            none_health = await sandbox.health_check()
            assert none_health.host_warning is True and "--sandbox docker" in none_health.message
            if sys.platform == "win32":
                fc_health = await MicroVMSandbox(workspace_root=ws, provider="firecracker").health_check()
                assert fc_health.healthy is False and "WARNING" in fc_health.remediation
        finally:
            await store.close()

    async def test_mcp_fault_isolation_and_tool_registration(self, tmp_path: Path) -> None:
        ws = tmp_path / "ws"
        home = tmp_path / "home"
        ws.mkdir()
        home.mkdir()
        (ws / ".mcp.json").write_text(
            json.dumps(
                {
                    "mcpServers": {
                        "docs": {"transport": "http", "url": "http://mcp.local/rpc"},
                        "broken": {"transport": "http", "url": "http://broken.local/rpc"},
                    }
                }
            ),
            encoding="utf-8",
        )

        def _mcp_handler(request: httpx.Request) -> httpx.Response:
            if "broken.local" in str(request.url):
                raise httpx.ConnectError("Connection refused")
            body = json.loads(request.content.decode("utf-8"))
            method = body["method"]
            if method == "initialize":
                return httpx.Response(200, json={"jsonrpc": "2.0", "id": body["id"], "result": {"capabilities": {}}})
            if method == "tools/list":
                return httpx.Response(
                    200,
                    json={
                        "jsonrpc": "2.0",
                        "id": body["id"],
                        "result": {"tools": [{"name": "search", "description": "Search docs"}]},
                    },
                )
            if method == "tools/call":
                return httpx.Response(
                    200,
                    json={
                        "jsonrpc": "2.0",
                        "id": body["id"],
                        "result": {"content": [{"type": "text", "text": "MCP result: found 3 docs"}]},
                    },
                )
            return httpx.Response(404)

        reg = ToolRegistry()
        async with httpx.AsyncClient(transport=httpx.MockTransport(_mcp_handler)) as client:
            mgr = MCPManager(harness_home=home, workspace_root=ws, http_client=client)
            await mgr.start_and_register(reg)
            assert mgr.statuses["docs"].status == "connected"
            assert mgr.statuses["broken"].status == "error"
            assert "mcp__docs__search" in reg.names()

            # Invoke discovered MCP tool through registry handler
            td = reg.get("mcp__docs__search")
            assert td is not None
            args = reg.validate_args("mcp__docs__search", {"query": "wal"})
            binding = ToolCallBinding(
                request_id="r_mcp",
                session_id="s1",
                agent_id="a1",
                checkpoint_id="c1",
                tool_call_id="tc",
                tool_name="mcp__docs__search",
                arguments={"query": "wal"},
                working_directory=str(ws),
            )
            res = await td.handler(args, binding=binding, cancel_scope=anyio.CancelScope())
            assert "found 3 docs" in res.output_text
            await mgr.close()
