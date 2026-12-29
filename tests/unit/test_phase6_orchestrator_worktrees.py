"""Phase 6 tests: AgentOrchestrator, Scheduler, LifecycleManager, Subagent Profiles & Git Worktrees.

Includes adversarial tests with real Git worktrees (conflict detection + clean abort + selective apply),
fast-child dependency race, zero-held-workers verification, permission escalation & recursive cancellation.
"""

from __future__ import annotations

import asyncio
import subprocess
from pathlib import Path
from typing import Any

import pytest

from harness_lite.config import ModelSpec, load_settings
from harness_lite.domain import (
    AgentRecord,
    AgentState,
    CheckpointPhase,
    CheckpointRecord,
    PathBoundaryError,
    PendingRequestRecord,
    PendingRequestStatus,
    PendingRequestType,
    PermissionDeniedError,
    PermissionMode,
    PermissionScope,
    PolicyDecision,
    PricingStatus,
    SessionRecord,
    ToolCallBinding,
    WorktreeStatus,
)
from harness_lite.orchestrator import (
    AgentOrchestrator,
    LifecycleManager,
    Scheduler,
    WorktreeManager,
)
from harness_lite.permissions import PermissionManager
from harness_lite.queue import (
    AgentRunQueue,
    EventBus,
    OutboxRelay,
    SqliteDurableQueueAdapter,
)
from harness_lite.runtime import AgentRuntime, AgentStateMachine
from harness_lite.runtime.providers import MockProvider, ScriptedTurn
from harness_lite.storage import PageTableWAL, SqliteStateStore
from harness_lite.tools import ToolExecutor, ToolRegistry, register_builtin_tools
from harness_lite.tools.sandboxes import NoneSandbox


def _init_git_repo(repo: Path) -> None:
    repo.mkdir(parents=True, exist_ok=True)
    subprocess.run(["git", "init", "-b", "main"], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "config", "user.name", "tester"], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "config", "user.email", "tester@local"], cwd=repo, check=True, capture_output=True)
    (repo / "app.py").write_text("VERSION = 'base'\n", encoding="utf-8")
    (repo / "utils.py").write_text("def add(a, b): return a + b\n", encoding="utf-8")
    subprocess.run(["git", "add", "."], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "commit", "-m", "init"], cwd=repo, check=True, capture_output=True)


class TestGitWorktreeIsolation:
    async def test_adversarial_parallel_worktrees_conflict_abort_and_selective_merge(
        self, tmp_path: Path
    ) -> None:
        repo = tmp_path / "repo"
        _init_git_repo(repo)

        store = SqliteStateStore(tmp_path / "state.db")
        await store.open()
        wal = PageTableWAL(tmp_path / "wal")
        dq = SqliteDurableQueueAdapter(store)
        outbox = OutboxRelay(wal=wal, store=store, queue=dq)
        try:
            sess = await store.create_session(SessionRecord(workspace_root=str(repo), workspace_id="ws_git"))
            ag1 = await store.create_agent(
                AgentRecord(agent_id="ag_sub1", session_id=sess.session_id, model_ref="mock:m", working_directory=str(repo))
            )
            ag2 = await store.create_agent(
                AgentRecord(agent_id="ag_sub2", session_id=sess.session_id, model_ref="mock:m", working_directory=str(repo))
            )

            wtm = WorktreeManager(repo_root=repo, store=store, outbox=outbox)
            assert await wtm.is_git_repo() is True

            wt1 = await wtm.provision_worktree(session_id=sess.session_id, agent_id=ag1.agent_id)
            wt2 = await wtm.provision_worktree(session_id=sess.session_id, agent_id=ag2.agent_id)
            assert Path(wt1.worktree_path).exists() and Path(wt2.worktree_path).exists()

            # Subagent 1 edits app.py AND adds feature_a.py inside wt1 ONLY
            (Path(wt1.worktree_path) / "app.py").write_text("VERSION = 'subagent_1'\n", encoding="utf-8")
            (Path(wt1.worktree_path) / "feature_a.py").write_text("A = 1\n", encoding="utf-8")

            # Subagent 2 makes a CONFLICTING edit to app.py AND adds feature_b.py inside wt2 ONLY
            (Path(wt2.worktree_path) / "app.py").write_text("VERSION = 'subagent_2'\n", encoding="utf-8")
            (Path(wt2.worktree_path) / "feature_b.py").write_text("B = 2\n", encoding="utf-8")

            fin1 = await wtm.finalize_on_complete(wt1.worktree_id)
            fin2 = await wtm.finalize_on_complete(wt2.worktree_id)
            assert fin1.status == WorktreeStatus.READY_FOR_REVIEW
            assert fin2.status == WorktreeStatus.READY_FOR_REVIEW

            # CRITICAL: Main workspace MUST remain 100% untouched until explicit parent/user decision!
            assert (repo / "app.py").read_text(encoding="utf-8") == "VERSION = 'base'\n"
            assert not (repo / "feature_a.py").exists()
            assert not (repo / "feature_b.py").exists()

            # User/parent explicitly merges wt1 -> lands cleanly!
            m1 = await wtm.apply_decision(worktree_id=wt1.worktree_id, action="merge")
            assert m1["ok"] is True
            assert (repo / "app.py").read_text(encoding="utf-8") == "VERSION = 'subagent_1'\n"
            assert (repo / "feature_a.py").exists()

            # Attempting full merge of wt2 detects conflict, ABORTS cleanly without dirtying main repo!
            m2 = await wtm.apply_decision(worktree_id=wt2.worktree_id, action="merge")
            assert m2["ok"] is False and m2.get("conflict") is True
            assert (repo / "app.py").read_text(encoding="utf-8") == "VERSION = 'subagent_1'\n"
            assert (await store.get_worktree(wt2.worktree_id)).status == WorktreeStatus.CONFLICT

            # Adversarial check: selective apply rejects path traversal!
            with pytest.raises(PathBoundaryError):
                await wtm.apply_decision(
                    worktree_id=wt2.worktree_id, action="selective", files=["../outside.txt"]
                )

            # Selective apply of ONLY feature_b.py succeeds while preserving wt1's app.py!
            m2_sel = await wtm.apply_decision(
                worktree_id=wt2.worktree_id, action="selective", files=["feature_b.py"]
            )
            assert m2_sel["ok"] is True
            assert (repo / "feature_b.py").read_text(encoding="utf-8") == "B = 2\n"
            assert (repo / "app.py").read_text(encoding="utf-8") == "VERSION = 'subagent_1'\n"
        finally:
            wal.close()
            await store.close()


class TestOrchestratorLifecycleAndConcurrency:
    async def test_adversarial_profiles_escalation_depth_and_recursive_cancel(
        self, tmp_path: Path
    ) -> None:
        ws = tmp_path / "ws"
        home = tmp_path / "home"
        (ws / ".harness-lite" / "agents").mkdir(parents=True)
        home.mkdir()
        (ws / ".harness-lite" / "agents" / "auditor.md").write_text(
            "---\nname: auditor\ndescription: Security auditor\nallowed_tools:\n  - read_file\n  - grep\nrequires_worktree: false\n---\nAudit code carefully.\n",
            encoding="utf-8",
        )

        settings = load_settings(
            workspace_root=ws,
            env={"HARNESS_HOME": str(home)},
            cli_overrides={"in_memory": True, "subagents": {"max_depth": 2, "max_concurrent": 3}},
        )
        store = SqliteStateStore(":memory:")
        await store.open()
        wal = PageTableWAL(None)
        dq = SqliteDurableQueueAdapter(store)
        outbox = OutboxRelay(wal=wal, store=store, queue=dq)
        sm = AgentStateMachine(store, outbox)
        rq = AgentRunQueue()
        wtm = WorktreeManager(repo_root=ws, store=store, outbox=outbox)
        lm = LifecycleManager(
            settings=settings,
            store=store,
            outbox=outbox,
            state_machine=sm,
            run_queue=rq,
            worktree_manager=wtm,
        )
        pm = PermissionManager(store=store)

        try:
            assert "auditor" in lm.profiles
            sess = await store.create_session(SessionRecord(workspace_root=str(ws), workspace_id=settings.workspace_id))
            root = await store.create_agent(
                AgentRecord(
                    agent_id="ag_root",
                    session_id=sess.session_id,
                    model_ref="mock:m",
                    working_directory=str(ws),
                    state=AgentState.RUNNING,
                    depth=0,
                    tool_permissions=PermissionScope(mode=PermissionMode.FULL_AUTO),
                )
            )

            # 1. Spawn read-only explorer subagent -> attempting write_file MUST be DENIED even if parent is FULL_AUTO!
            exp = await lm.spawn_subagent(
                parent_agent_id=root.agent_id,
                session_id=sess.session_id,
                name="exp-1",
                task="inspect repo",
                profile_name="explorer",
            )
            write_binding = ToolCallBinding(
                request_id="r_esc",
                session_id=sess.session_id,
                agent_id=exp.subagent_id,
                checkpoint_id=exp.checkpoint_id or "c1",
                tool_call_id="tc",
                tool_name="write_file",
                arguments={"path": "pwn.py", "content": "x"},
                working_directory=str(ws),
            )
            eval_res = await pm.evaluate(write_binding, exp.tool_permissions)
            assert eval_res.decision == PolicyDecision.DENY

            # 2. Spawn depth=2 grandchild under exp-1, then verify depth=3 is BLOCKED by max_depth=2!
            grandchild = await lm.spawn_subagent(
                parent_agent_id=exp.subagent_id,
                session_id=sess.session_id,
                name="aud-grandchild",
                task="audit",
                profile_name="auditor",
            )
            with pytest.raises(PermissionDeniedError, match="max_depth"):
                await lm.spawn_subagent(
                    parent_agent_id=grandchild.subagent_id,
                    session_id=sess.session_id,
                    name="too-deep",
                    task="nope",
                    profile_name="explorer",
                )

            # 3. Put a PENDING HITL request on grandchild, then cancel exp-1 -> cascades to grandchild + HITL request!
            preq = await store.create_pending_request(
                PendingRequestRecord(
                    request_id="r_gc_hitl",
                    session_id=sess.session_id,
                    agent_id=grandchild.subagent_id,
                    checkpoint_id=grandchild.checkpoint_id or "c1",
                    request_type=PendingRequestType.USER_INPUT,
                    payload={"question": "Confirm?"},
                )
            )
            cancelled = await lm.cancel_agent_tree(session_id=sess.session_id, target_agent_id=exp.subagent_id)
            assert exp.subagent_id in cancelled and grandchild.subagent_id in cancelled
            assert (await store.get_agent(exp.subagent_id)).state == AgentState.CANCELLED
            assert (await store.get_agent(grandchild.subagent_id)).state == AgentState.CANCELLED
            assert (await store.get_pending_request(preq.pending_request_id)).status == PendingRequestStatus.CANCELLED
        finally:
            wal.close()
            await store.close()

    async def test_adversarial_sync_subagent_fast_child_race_and_worker_release(
        self, tmp_path: Path
    ) -> None:
        ws = tmp_path / "ws"
        home = tmp_path / "home"
        ws.mkdir()
        home.mkdir()
        settings = load_settings(
            workspace_root=ws,
            env={"HARNESS_HOME": str(home)},
            cli_overrides={
                "in_memory": True,
                "permission_mode": "full-auto",
                "subagents": {"max_concurrent": 3, "use_git_worktrees": False},
            },
        )
        store = SqliteStateStore(":memory:")
        await store.open()
        wal = PageTableWAL(None)
        dq = SqliteDurableQueueAdapter(store)
        outbox = OutboxRelay(wal=wal, store=store, queue=dq)
        sm = AgentStateMachine(store, outbox)
        rq = AgentRunQueue()
        bus = EventBus()
        wtm = WorktreeManager(repo_root=ws, store=store, outbox=outbox)
        lm = LifecycleManager(
            settings=settings,
            store=store,
            outbox=outbox,
            state_machine=sm,
            run_queue=rq,
            worktree_manager=wtm,
        )
        pm = PermissionManager(store=store)

        # Provider dynamically responds based on whether this is root or subagent
        root_turn = 0

        def _responder(messages: list[Any], tools: list[Any]) -> ScriptedTurn:
            nonlocal root_turn
            first_user = messages[0].content if messages else ""
            if "[Profile: explorer]" in first_user:
                return ScriptedTurn(text="Explorer found auth.py", delay_per_chunk_s=0.02)
            root_turn += 1
            if root_turn == 1:
                return ScriptedTurn(
                    tool_calls=[
                        {
                            "id": "tc_spawn",
                            "name": "spawn_agent",
                            "arguments": {
                                "name": "fast-exp",
                                "profile": "explorer",
                                "task": "Find auth file",
                                "mode": "sync",
                            },
                        }
                    ]
                )
            return ScriptedTurn(text="Parent received child result and finished!")

        provider = MockProvider(responder=_responder)
        spec = ModelSpec(provider="mock", model_id="m", pricing_status=PricingStatus.FREE)

        class _HitlUnused:
            async def suspend_for_approval(self, **kw: Any) -> str: raise AssertionError
            async def suspend_for_user_input(self, **kw: Any) -> str: raise AssertionError

        try:
            sess = await store.create_session(SessionRecord(workspace_root=str(ws), workspace_id=settings.workspace_id))
            sched = Scheduler(
                session_id=sess.session_id, store=store, durable_queue=dq, run_queue=rq, outbox=outbox
            )
            reg = ToolRegistry()
            executor = ToolExecutor(registry=reg, store=store, in_memory=True)

            orch = AgentOrchestrator(
                settings=settings,
                session_id=sess.session_id,
                store=store,
                run_queue=rq,
                scheduler=sched,
                lifecycle=lm,
                worktree_manager=wtm,
                runtime_factory=lambda _s: AgentRuntime(
                    store=store,
                    outbox=outbox,
                    state_machine=sm,
                    event_bus=bus,
                    provider=provider,
                    permission_evaluator=pm,
                    tool_runner=executor,
                    hitl_bridge=_HitlUnused(),
                ),
                model_resolver=lambda _ref: spec,
                event_bus=bus,
            )
            register_builtin_tools(reg, sandbox=NoneSandbox(), orchestrator_bridge=orch)

            root = await store.create_agent(
                AgentRecord(
                    agent_id="ag_root",
                    session_id=sess.session_id,
                    model_ref="mock:m",
                    working_directory=str(ws),
                    state=AgentState.READY,
                    tool_permissions=PermissionScope(mode=PermissionMode.FULL_AUTO),
                )
            )
            await store.save_checkpoint(
                CheckpointRecord(
                    session_id=sess.session_id,
                    agent_id=root.agent_id,
                    step_index=0,
                    phase=CheckpointPhase.BEFORE_LLM,
                    agent_state=AgentState.READY,
                    wal_lsn=0,
                    request_id="req_init",
                    messages_ref=[{"role": "user", "content": "Spawn explorer and summarize"}],
                )
            )

            await orch.start()
            try:
                outcome = await orch.wait_for_agent_terminal(root.agent_id, timeout_s=10.0)
                assert outcome is not None
                assert outcome.final_state == AgentState.COMPLETED
                assert "Parent received child result" in outcome.final_text

                # Allow brief tick for worker slot cleanup -> active_worker_count MUST be 0!
                await asyncio.sleep(0.05)
                assert orch.active_worker_count == 0
                all_agents = await store.list_agents(sess.session_id)
                assert len(all_agents) == 2
                assert all(a.state == AgentState.COMPLETED for a in all_agents)
            finally:
                await orch.stop()
        finally:
            wal.close()
            await store.close()
