"""Phase 3 tests: Config precedence, dynamic models catalog, providers, state machine & AgentRuntime.

Includes adversarial tests for credential isolation, model mismatch prevention, cost honesty,
multi-tool approval resumption without re-execution, Anthropic tool_result coalescing, and cancellation.
"""

from __future__ import annotations

import asyncio
import json
from pathlib import Path
from typing import Any

import anyio
import httpx
import pytest

from harness_lite.config import (
    AgentsMdLoader,
    ModelCatalog,
    ModelSpec,
    format_cost_summary,
    load_settings,
)
from harness_lite.domain import (
    AgentRecord,
    AgentState,
    ConfigurationError,
    ContextWindowProvenance,
    EventEnvelope,
    EventType,
    PendingRequestRecord,
    PendingRequestStatus,
    PendingRequestType,
    PermissionMode,
    PermissionScope,
    PolicyDecision,
    PricingStatus,
    SessionRecord,
    ToolCallBinding,
    ToolExecutionRecord,
    ToolOutputRecord,
    ToolOutputStatus,
)
from harness_lite.queue import EventBus, InMemoryQueueAdapter, OutboxRelay
from harness_lite.runtime import AgentRuntime, AgentStateMachine, ReentrantTimeoutClock
from harness_lite.runtime.agent_runtime import PermissionEvalOutcome, ToolRunResult
from harness_lite.runtime.providers import (
    AnthropicProvider,
    CanonicalMessage,
    MockProvider,
    OpenAICompatProvider,
    ScriptedTurn,
    SystemBlock,
    ToolCallIntent,
    ToolSchema,
    accumulate_stream,
)
from harness_lite.storage import InMemoryPageTableWAL, SqliteStateStore


class TestConfigAndAgentsMd:
    def test_five_layer_config_precedence(self, tmp_path: Path) -> None:
        home = tmp_path / "home"
        ws = tmp_path / "ws"
        home.mkdir()
        (ws / ".harness-lite").mkdir(parents=True)

        (home / "config.toml").write_text(
            'provider = "openai"\nmodel = "gpt-4o"\ntimeout_s = 120.0\n[permissions]\nmode = "ask"\n',
            encoding="utf-8",
        )
        (ws / ".harness-lite" / "config.toml").write_text(
            'model = "gpt-4o-mini"\n[permissions]\nmode = "auto-edit"\n',
            encoding="utf-8",
        )
        settings = load_settings(
            workspace_root=ws,
            env={
                "HARNESS_HOME": str(home),
                "HARNESS_TIMEOUT": "45",
                "HARNESS_PERMISSION_MODE": "strict",
            },
            cli_overrides={"model": "override-cli-model", "sandbox": "docker"},
        )
        assert settings.provider == "openai"  # From user config
        assert settings.model == "override-cli-model"  # CLI > project > user
        assert settings.timeout_s == 45.0  # Env > user
        assert settings.permissions.mode == PermissionMode.STRICT  # Env > project > user
        assert settings.sandbox == "docker"  # CLI > default

    def test_hierarchical_agents_md_lazy_subdir(self, tmp_path: Path) -> None:
        home = tmp_path / "home"
        ws = tmp_path / "ws"
        sub = ws / "packages" / "api"
        home.mkdir()
        sub.mkdir(parents=True)
        (home / "AGENTS.md").write_text("Global rule.", encoding="utf-8")
        (ws / "AGENTS.md").write_text("Root rule.", encoding="utf-8")
        (sub / "AGENTS.md").write_text("API subdir rule.", encoding="utf-8")

        loader = AgentsMdLoader(harness_home=home, workspace_root=ws)
        base = loader.load_base_instructions()
        assert "Global rule." in base and "Root rule." in base and "API subdir rule." not in base

        # First read inside subdir loads scoped AGENTS.md once
        first = loader.maybe_load_for_file(sub / "routes.py")
        assert len(first) == 1 and "API subdir rule." in first[0][1]
        # Second read inside same subdir does NOT duplicate it
        assert loader.maybe_load_for_file(sub / "models.py") == []


class TestModelCatalogHonestyAndIsolation:
    async def test_adversarial_credential_isolation_and_fail_fast(self, tmp_path: Path) -> None:
        home = tmp_path / "home"
        ws = tmp_path / "ws"
        home.mkdir()
        (ws / ".harness-lite").mkdir(parents=True)

        # 1. Zero credentials & zero models -> MUST fail fast clearly!
        settings_empty = load_settings(workspace_root=ws, env={"HARNESS_HOME": str(home)})
        cat_empty = ModelCatalog(settings_empty, env={"HARNESS_HOME": str(home)})
        await cat_empty.discover()
        with pytest.raises(ConfigurationError, match="No registered models"):
            cat_empty.resolve_initial_model()

        # 2. --provider openai-compat without --model MUST NOT fall back to cloud Claude/GPT!
        settings_compat = load_settings(
            workspace_root=ws,
            env={"HARNESS_HOME": str(home), "ANTHROPIC_API_KEY": "sk-ant-secret"},
            cli_overrides={"provider": "openai-compat"},
        )
        cat_compat = ModelCatalog(
            settings_compat,
            env={"HARNESS_HOME": str(home), "ANTHROPIC_API_KEY": "sk-ant-secret"},
        )
        await cat_compat.discover()
        with pytest.raises(ConfigurationError, match="never silently send a cloud default"):
            cat_compat.resolve_initial_model()

        # 3. Strict per-endpoint credential isolation & pricing/context honesty via mock HTTP transport
        (ws / ".harness-lite" / "models.json").write_text(
            json.dumps(
                {
                    "endpoints": [
                        {
                            "name": "openrouter",
                            "provider": "openai-compat",
                            "base_url": "https://openrouter.ai/api/v1",
                            "api_key_env": "OPENROUTER_API_KEY",
                        },
                        {
                            "name": "local-ollama",
                            "provider": "ollama",
                            "base_url": "http://localhost:11434",
                        },
                        {
                            "name": "dead-endpoint",
                            "provider": "openai-compat",
                            "base_url": "http://127.0.0.1:59999",
                        },
                    ]
                }
            ),
            encoding="utf-8",
        )

        captured_auth_headers: dict[str, str | None] = {}

        def _handler(request: httpx.Request) -> httpx.Response:
            url = str(request.url)
            if "openrouter.ai" in url:
                captured_auth_headers["openrouter"] = request.headers.get("Authorization")
                return httpx.Response(200, json={"data": [{"id": "qwen/qwen3-coder"}]})
            if "localhost:11434/api/tags" in url:
                return httpx.Response(200, json={"models": [{"name": "qwen3:14b"}]})
            if "localhost:11434/api/show" in url:
                return httpx.Response(200, json={"model_info": {"qwen3.context_length": 40960}})
            raise httpx.ConnectError("Connection refused")

        transport = httpx.MockTransport(_handler)
        env = {
            "HARNESS_HOME": str(home),
            "OPENAI_API_KEY": "sk-openai-MUST-NOT-LEAK",
            "ANTHROPIC_API_KEY": "sk-ant-MUST-NOT-LEAK",
            # OPENROUTER_API_KEY intentionally NOT set!
        }
        settings = load_settings(workspace_root=ws, env=env)
        async with httpx.AsyncClient(transport=transport) as client:
            cat = ModelCatalog(settings, env=env, http_client=client)
            await cat.discover()

        # Dead endpoint recorded error gracefully without breaking healthy endpoints
        assert len(cat.errors) == 1 and cat.errors[0].endpoint_name == "dead-endpoint"
        # OpenRouter did NOT receive OPENAI_API_KEY or ANTHROPIC_API_KEY!
        assert captured_auth_headers["openrouter"] is None
        or_spec = cat.models["openai-compat:qwen/qwen3-coder"]
        assert or_spec.resolve_api_key(env) is None
        assert or_spec.pricing_status == PricingStatus.UNKNOWN
        assert or_spec.context_provenance == ContextWindowProvenance.FALLBACK
        assert "model_overrides" in or_spec.context_hint()

        # Local Ollama discovered reported context window (40960) and honest FREE status
        ol_spec = cat.models["openai-compat:qwen3:14b"]
        assert ol_spec.context_window == 40960
        assert ol_spec.context_provenance == ContextWindowProvenance.REPORTED
        assert ol_spec.pricing_status == PricingStatus.FREE

        # Mixed cost summary honesty
        assert format_cost_summary(0.01, has_priced=True, has_free=False, has_unknown=True) == "$0.01000 (+ unknown)"
        assert format_cost_summary(0.0, has_priced=False, has_free=False, has_unknown=True) == "unknown"
        assert format_cost_summary(0.0, has_priced=False, has_free=True, has_unknown=False) == "free"


class TestProvidersAndRuntime:
    async def test_anthropic_merges_consecutive_tool_results_and_openai_reasoning(self) -> None:
        anth = AnthropicProvider(env={"ANTHROPIC_API_KEY": "sk-test"})
        spec = ModelSpec(provider="anthropic", model_id="claude-sonnet-4-5")
        payload = anth._build_payload(
            spec,
            [SystemBlock(text="sys", cacheable=True)],
            [
                CanonicalMessage(role="user", content="do two reads"),
                CanonicalMessage(
                    role="assistant",
                    tool_calls=[
                        ToolCallIntent(tool_call_id="t1", name="read_file", arguments={"path": "a.py"}),
                        ToolCallIntent(tool_call_id="t2", name="read_file", arguments={"path": "b.py"}),
                    ],
                ),
                CanonicalMessage(role="tool", tool_call_id="t1", content="content A"),
                CanonicalMessage(role="tool", tool_call_id="t2", content="content B"),
            ],
            [ToolSchema(name="read_file", description="read", input_schema={"type": "object"})],
        )
        # Critical Anthropic API invariant: consecutive tool_result blocks MUST be merged into ONE user message
        assert len(payload["messages"]) == 3
        assert payload["messages"][2]["role"] == "user"
        assert len(payload["messages"][2]["content"]) == 2
        assert payload["system"][0]["cache_control"] == {"type": "ephemeral"}

        # Verify OpenAI-compat SSE parses reasoning_content from local reasoning models
        sse_body = (
            'data: {"choices":[{"delta":{"reasoning_content":"Let me think... "}}]}\n\n'
            'data: {"choices":[{"delta":{"content":"Answer is 42."},"finish_reason":"stop"}]}\n\n'
            'data: {"usage":{"prompt_tokens":10,"completion_tokens":5},"choices":[]}\n\n'
            "data: [DONE]\n\n"
        )

        def _oai_handler(request: httpx.Request) -> httpx.Response:
            return httpx.Response(200, text=sse_body, headers={"content-type": "text/event-stream"})

        local_spec = ModelSpec(
            provider="openai-compat",
            model_id="qwen3:14b",
            base_url="http://localhost:11434/v1",
            pricing_status=PricingStatus.FREE,
        )
        async with httpx.AsyncClient(transport=httpx.MockTransport(_oai_handler)) as client:
            prov = OpenAICompatProvider(env={}, http_client=client)
            turn = await accumulate_stream(
                prov.stream_turn(
                    model=local_spec,
                    system_blocks=[],
                    messages=[CanonicalMessage(role="user", content="hi")],
                    tools=[],
                ),
                model=local_spec,
            )
        assert turn.reasoning == "Let me think... "
        assert turn.text == "Answer is 42."
        assert turn.usage.pricing_status == PricingStatus.FREE

    async def test_adversarial_multi_tool_approval_resume_never_reexecutes_tool1(self) -> None:
        store = SqliteStateStore(":memory:")
        await store.open()
        wal = InMemoryPageTableWAL()
        queue = InMemoryQueueAdapter()
        bus = EventBus()
        outbox = OutboxRelay(wal=wal, store=store, queue=queue)
        sm = AgentStateMachine(store, outbox)

        try:
            sess = await store.create_session(SessionRecord(workspace_root="/repo", workspace_id="ws"))
            root = await store.create_agent(
                AgentRecord(
                    agent_id="ag_root",
                    session_id=sess.session_id,
                    model_ref="mock:m1",
                    working_directory="/repo",
                    state=AgentState.READY,
                )
            )
            exec_counts: dict[str, int] = {"t1": 0, "t2": 0, "t3": 0}

            class _PermStub:
                async def evaluate(self, binding: ToolCallBinding, scope: PermissionScope) -> PermissionEvalOutcome:
                    if binding.tool_name == "shell":
                        return PermissionEvalOutcome(decision=PolicyDecision.ASK, reason="requires approval")
                    return PermissionEvalOutcome(decision=PolicyDecision.ALLOW)

                async def verify_and_consume_approval(
                    self, binding: ToolCallBinding, *, pending_request_id: str, tool_execution_id: str, execution_id: str
                ) -> None:
                    ok = await store.consume_single_use_approval(
                        pending_request_id=pending_request_id,
                        expected_fingerprint=binding.binding_fingerprint(),
                        tool_execution_id=tool_execution_id,
                        execution_id=execution_id,
                    )
                    assert ok, "Single-use approval verification failed!"

            class _ToolStub:
                def list_schemas(self, scope: PermissionScope) -> list[ToolSchema]:
                    return []

                async def execute(
                    self, binding: ToolCallBinding, *, execution_id: str, tool_execution_id: str, cancel_scope: anyio.CancelScope
                ) -> ToolRunResult:
                    exec_counts[binding.tool_call_id] += 1
                    return ToolRunResult(
                        output=ToolOutputRecord(
                            session_id=binding.session_id,
                            agent_id=binding.agent_id,
                            tool_name=binding.tool_name,
                            summary_text=f"ran {binding.tool_call_id}",
                        )
                    )

            class _HitlStub:
                async def suspend_for_approval(
                    self, *, agent: AgentRecord, binding: ToolCallBinding, tool_exec: ToolExecutionRecord, checkpoint: Any, diff_preview: str | None
                ) -> str:
                    preq = await store.create_pending_request(
                        PendingRequestRecord(
                            request_id=binding.request_id,
                            session_id=agent.session_id,
                            agent_id=agent.agent_id,
                            checkpoint_id=checkpoint.checkpoint_id,
                            request_type=PendingRequestType.TOOL_APPROVAL,
                            tool_execution_id=tool_exec.tool_execution_id,
                            bound_tool_name=binding.tool_name,
                            bound_args_sha256=binding.args_sha256,
                            bound_working_dir=binding.working_directory,
                            binding_fingerprint=binding.binding_fingerprint(),
                        )
                    )
                    await sm.transition(
                        agent=agent,
                        next_state=AgentState.WAITING_FOR_APPROVAL,
                        event_type=EventType.TOOL_REQUESTED,
                        expected_execution_id=agent.active_execution_id,
                        clear_execution_id=True,
                        checkpoint_id=checkpoint.checkpoint_id,
                        payload={"policy_decision": "ASK", "pending_request_id": preq.pending_request_id},
                    )
                    return preq.pending_request_id

                async def suspend_for_user_input(self, **kwargs: Any) -> str:
                    raise NotImplementedError

            provider = MockProvider(
                turns=[
                    ScriptedTurn(
                        tool_calls=[
                            {"id": "t1", "name": "read_file", "arguments": {"path": "a.py"}},
                            {"id": "t2", "name": "shell", "arguments": {"command": "pytest"}},
                            {"id": "t3", "name": "read_file", "arguments": {"path": "b.py"}},
                        ]
                    ),
                    ScriptedTurn(text="All three tools completed!"),
                ]
            )
            model_spec = ModelSpec(provider="mock", model_id="m1", pricing_status=PricingStatus.FREE)
            rt = AgentRuntime(
                store=store,
                outbox=outbox,
                state_machine=sm,
                event_bus=bus,
                provider=provider,
                permission_evaluator=_PermStub(),
                tool_runner=_ToolStub(),
                hitl_bridge=_HitlStub(),
            )

            # Run 1: t1 runs, t2 suspends to WAITING_FOR_APPROVAL and RELEASES WORKER
            out1 = await rt.run_agent(agent=root, model_spec=model_spec)
            assert out1.final_state == AgentState.WAITING_FOR_APPROVAL
            assert out1.pending_request_id is not None
            assert exec_counts == {"t1": 1, "t2": 0, "t3": 0}
            ag_wait = await store.get_agent(root.agent_id)
            assert ag_wait is not None and ag_wait.active_execution_id is None

            # User approves t2 -> transition WAITING_FOR_APPROVAL -> READY
            await store.resolve_pending_request(
                out1.pending_request_id,
                new_status=PendingRequestStatus.APPROVED,
                resolution={"approved": True},
            )
            ag_ready, _ = await sm.transition(
                agent=ag_wait,
                next_state=AgentState.READY,
                event_type=EventType.TOOL_APPROVED,
                payload={"pending_request_id": out1.pending_request_id},
            )

            # Run 2: Resumes from checkpoint -> t2 & t3 run, t1 MUST NOT RE-EXECUTE!
            out2 = await rt.run_agent(agent=ag_ready, model_spec=model_spec)
            assert out2.final_state == AgentState.COMPLETED
            assert out2.final_text == "All three tools completed!"
            assert exec_counts == {"t1": 1, "t2": 1, "t3": 1}
        finally:
            wal.close()
            await store.close()

    async def test_adversarial_cancel_scope_and_reentrant_timeout_clock(self) -> None:
        # 1. Reentrant timeout clock pauses across nested modals and never unpauses early
        clock = ReentrantTimeoutClock(budget_s=1.0)
        clock.pause()
        clock.pause()
        t_paused = clock.elapsed_s()
        await asyncio.sleep(0.05)
        clock.resume()
        assert clock.is_paused is True  # Still paused (depth 2 -> 1)
        await asyncio.sleep(0.05)
        assert abs(clock.elapsed_s() - t_paused) < 0.01
        clock.resume()
        assert clock.is_paused is False

        # 2. Mid-stream CancelScope cancellation transitions agent cleanly to CANCELLED
        store = SqliteStateStore(":memory:")
        await store.open()
        wal = InMemoryPageTableWAL()
        outbox = OutboxRelay(wal=wal, store=store, queue=InMemoryQueueAdapter())
        sm = AgentStateMachine(store, outbox)
        try:
            sess = await store.create_session(SessionRecord(workspace_root="/repo", workspace_id="ws"))
            root = await store.create_agent(
                AgentRecord(
                    agent_id="ag_cancel",
                    session_id=sess.session_id,
                    model_ref="mock:slow",
                    working_directory="/repo",
                    state=AgentState.READY,
                )
            )
            provider = MockProvider(
                turns=[ScriptedTurn(text="slow " * 40, delay_per_chunk_s=0.05)]
            )

            class _Noop:
                def list_schemas(self, s: Any) -> list: return []
                async def evaluate(self, *a: Any, **k: Any) -> Any: raise AssertionError
                async def verify_and_consume_approval(self, *a: Any, **k: Any) -> Any: raise AssertionError
                async def execute(self, *a: Any, **k: Any) -> Any: raise AssertionError
                async def suspend_for_approval(self, *a: Any, **k: Any) -> Any: raise AssertionError
                async def suspend_for_user_input(self, *a: Any, **k: Any) -> Any: raise AssertionError

            noop = _Noop()
            rt = AgentRuntime(
                store=store,
                outbox=outbox,
                state_machine=sm,
                event_bus=EventBus(),
                provider=provider,
                permission_evaluator=noop,
                tool_runner=noop,
                hitl_bridge=noop,
            )
            scope = anyio.CancelScope()

            async def _cancel_soon() -> None:
                await asyncio.sleep(0.06)
                scope.cancel()

            task = asyncio.create_task(_cancel_soon())
            outcome = await rt.run_agent(
                agent=root,
                model_spec=ModelSpec(provider="mock", model_id="slow"),
                cancel_scope=scope,
            )
            await task
            assert outcome.final_state == AgentState.CANCELLED
            final_ag = await store.get_agent(root.agent_id)
            assert final_ag is not None and final_ag.state == AgentState.CANCELLED
            assert final_ag.active_execution_id is None
        finally:
            wal.close()
            await store.close()

    async def test_ollama_v1_ps_runtime_context_and_overflow_auto_retry(
        self, tmp_path: Path
    ) -> None:
        from harness_lite.domain import ContextOverflowError

        ws = tmp_path / "ws"
        home = tmp_path / "home"
        ws.mkdir()
        home.mkdir()

        # 1. --provider openai-compat --base-url http://localhost:11434/v1 MUST detect Ollama /api/ps runtime context_length (4096)!
        def _ollama_handler(request: httpx.Request) -> httpx.Response:
            url = str(request.url)
            if url.endswith("/api/tags"):
                return httpx.Response(200, json={"models": [{"name": "qwen3.5:0.8b"}]})
            if url.endswith("/api/ps"):
                return httpx.Response(
                    200, json={"models": [{"name": "qwen3.5:0.8b", "context_length": 4096}]}
                )
            if url.endswith("/api/show"):
                return httpx.Response(
                    200, json={"model_info": {"qwen35.context_length": 262144}}
                )
            if url.endswith("/v1/chat/completions"):
                return httpx.Response(
                    400,
                    json={
                        "error": {
                            "message": "the prompt is longer than the context length currently available to the model; shorten the prompt, adjust the context length in settings, or use a model with a longer context length",
                            "type": "invalid_request_error",
                        }
                    },
                )
            return httpx.Response(404)

        settings = load_settings(
            workspace_root=ws,
            env={"HARNESS_HOME": str(home)},
            cli_overrides={
                "provider": "openai-compat",
                "base_url": "http://localhost:11434/v1",
            },
        )
        async with httpx.AsyncClient(transport=httpx.MockTransport(_ollama_handler)) as client:
            cat = ModelCatalog(settings, env={"HARNESS_HOME": str(home)}, http_client=client)
            await cat.discover()
            spec = cat.resolve_initial_model()
            assert spec.model_id == "qwen3.5:0.8b"
            assert spec.context_window == 4096  # Real /api/ps runtime limit, NOT 262144 or 128000!
            assert spec.context_provenance == ContextWindowProvenance.REPORTED

            # 2. Ollama's exact 400 error message MUST raise ContextOverflowError (not generic ProviderError)
            prov = OpenAICompatProvider(env={}, http_client=client)
            with pytest.raises(ContextOverflowError, match="OLLAMA_CONTEXT_LENGTH"):
                await accumulate_stream(
                    prov.stream_turn(
                        model=spec,
                        system_blocks=[],
                        messages=[CanonicalMessage(role="user", content="spawn 3 subagents")],
                        tools=[],
                    ),
                    model=spec,
                )

        # 3. AgentRuntime automatically retries ONCE with minimal context on ContextOverflowError and succeeds!
        store = SqliteStateStore(":memory:")
        await store.open()
        wal = InMemoryPageTableWAL()
        outbox = OutboxRelay(wal=wal, store=store, queue=InMemoryQueueAdapter())
        sm = AgentStateMachine(store, outbox)
        try:
            sess = await store.create_session(SessionRecord(workspace_root=str(ws), workspace_id="w"))
            root = await store.create_agent(
                AgentRecord(
                    agent_id="ag_retry",
                    session_id=sess.session_id,
                    model_ref="mock:qwen",
                    working_directory=str(ws),
                    state=AgentState.READY,
                )
            )
            mock_prov = MockProvider(
                turns=[
                    ScriptedTurn(error=ContextOverflowError("prompt longer than context length")),
                    ScriptedTurn(text="Recovered after emergency context trim!"),
                ]
            )

            class _Noop:
                def list_schemas(self, s: Any) -> list: return []
                async def evaluate(self, *a: Any, **k: Any) -> Any: raise AssertionError
                async def verify_and_consume_approval(self, *a: Any, **k: Any) -> Any: raise AssertionError
                async def execute(self, *a: Any, **k: Any) -> Any: raise AssertionError
                async def suspend_for_approval(self, *a: Any, **k: Any) -> Any: raise AssertionError
                async def suspend_for_user_input(self, *a: Any, **k: Any) -> Any: raise AssertionError

            noop = _Noop()
            rt = AgentRuntime(
                store=store,
                outbox=outbox,
                state_machine=sm,
                event_bus=EventBus(),
                provider=mock_prov,
                permission_evaluator=noop,
                tool_runner=noop,
                hitl_bridge=noop,
            )
            out = await rt.run_agent(
                agent=root,
                model_spec=ModelSpec(provider="mock", model_id="qwen", context_window=4096),
            )
            assert out.final_state == AgentState.COMPLETED
            assert "Recovered after emergency context trim!" in out.final_text
            assert len(mock_prov.recorded_calls) == 2
        finally:
            wal.close()
            await store.close()
