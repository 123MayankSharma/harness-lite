# 03 — Event System, Pluggable Queue Architecture & Idempotency

## 1. Event Taxonomy

`harness-lite` strictly separates **Durable Domain Events** (written to the Page-Table WAL, published to the Durable Queue, and projected into SQLite) from **Ephemeral UI Telemetry Events** (pushed directly to UI subscribers via in-memory bounded fan-out queues so token streaming never bloats disk or blocks the LLM).

### 1.1 Canonical `EventEnvelope`

```python
class EventEnvelope(BaseModel):
    event_id: str                 # UUIDv7 (time-sortable unique ID)
    event_type: EventType         # Enum value
    schema_version: int = 1
    session_id: str
    agent_id: str
    request_id: str               # Idempotency key for the logical intent/command
    execution_id: str | None      # Active worker attempt fencing token
    checkpoint_id: str | None     # Associated checkpoint snapshot ID
    wal_lsn: int | None = None    # Assigned synchronously when appended to Page-Table WAL
    causation_id: str | None      # Parent event_id that caused this event
    correlation_id: str           # Root user turn / task trace ID
    is_landmark: bool = False     # True => synchronous fsync + immediate memory landmark record
    occurred_at: datetime         # UTC ISO-8601 timestamp
    payload: dict[str, Any]       # Typed per-event payload
```

### 1.2 Core Durable Domain Events

All 16 primary events are first-class durable events:

| Event Type | Landmark (`fsync`) | Triggered By | Key Payload Fields | State Machine Effect |
|---|---|---|---|---|
| `TASK_CREATED` | **Yes** | User input / CLI `-p` / programmatic API | `prompt`, `workspace_root`, `model_ref`, `timeout_s` | Creates/arms root agent → `READY` |
| `AGENT_SPAWNED` | **Yes** | `LifecycleManager` (`spawn_agent`) | `subagent_id`, `parent_agent_id`, `profile`, `working_dir`, `worktree_branch`, `tool_permissions` | Creates agent in `CREATED` → `READY` |
| `AGENT_STARTED` | No (buffered) | `Scheduler` / `AgentRuntime` worker | `worker_id`, `execution_id`, `checkpoint_id`, `step_index` | `READY → RUNNING` |
| `AGENT_FAILED` | **Yes** | `AgentRuntime` / `LifecycleManager` | `error_code`, `error_message`, `recoverable`, `checkpoint_id` | `* → FAILED`; wakes `BLOCKED` parent |
| `AGENT_COMPLETED` | **Yes** | `AgentRuntime` | `final_output`, `usage`, `cost`, `worktree_diff_ref`, `checkpoint_id` | `RUNNING → COMPLETED`; wakes `BLOCKED` parent |
| `AGENT_PAUSED` | **Yes** | User pause / timeout guardrail | `reason`, `remaining_timeout_s`, `checkpoint_id` | `RUNNING\|READY → PAUSED`; releases worker |
| `AGENT_RESUMED` | **Yes** | User resume / timeout extension | `reason`, `extended_timeout_s` | `PAUSED → READY`; enqueues on `AgentRunQueue` |
| `CONTEXT_COMPACTED` | **Yes** | `IncrementalCompactor` / `/compact` | `tier`, `tokens_before`, `tokens_after`, `degraded`, `summary_source`, `checkpoint_id` | Updates active context boundary |
| `MEMORY_UPDATED` | No (async) | `MemoryConsolidator` / landmark hook | `tier` (`short`\|`medium`\|`long`), `memory_ids`, `operation` (`upsert`\|`merge`\|`prune`) | Records curated memory mutation |
| `USER_INPUT_REQUIRED` | **Yes** | `HITLOrchestrator` (`ask_user`) | `pending_request_id`, `question`, `choices`, `default`, `checkpoint_id` | `RUNNING → WAITING_FOR_INPUT`; releases worker |
| `USER_INPUT_RECEIVED` | **Yes** | `HITLOrchestrator` (UI response) | `pending_request_id`, `answer`, `selected_choice`, `answered_at` | `WAITING_FOR_INPUT → READY`; enqueues agent |
| `MODEL_RESPONSE` | **Yes** | `AgentRuntime` | `step_index`, `assistant_text`, `reasoning_summary`, `tool_calls`, `usage`, `cost_status` | Persists turn output before tool routing |
| `TOOL_REQUESTED` | **Yes** | `PermissionManager` | `tool_execution_id`, `pending_request_id`, `tool_name`, `args_hash`, `working_dir`, `policy_decision`, `diff_preview` | If `ASK`: `RUNNING → WAITING_FOR_APPROVAL`; releases worker |
| `TOOL_APPROVED` | **Yes** | `HITLOrchestrator` / `PermissionManager` | `pending_request_id`, `tool_execution_id`, `args_hash`, `approver`, `single_use_token` | `WAITING_FOR_APPROVAL → READY`; enqueues agent |
| `TOOL_DENIED` | **Yes** | `HITLOrchestrator` / `PermissionManager` | `pending_request_id`, `tool_execution_id`, `reason`, `denied_by` | `WAITING_FOR_APPROVAL → READY` (with denial result) |
| `TOOL_COMPLETED` | **Yes** | `ToolExecutor` | `tool_execution_id`, `tool_output_id`, `status`, `duration_ms`, `truncated`, `exit_code` | Records tool output FK; advances checkpoint |

> **Supporting Durable Events:** `AGENT_BLOCKED` (parent waiting on child IDs), `AGENT_CANCELLED` (explicit cancel cascade), `CHECKPOINT_SAVED` (explicit checkpoint pointer commit), and `WORKTREE_MERGED` / `WORKTREE_DISCARDED` (subagent code-merge decision) follow the exact same `EventEnvelope` contract.

### 1.3 Ephemeral UI Telemetry Events (Non-WAL)

Delivered over an in-memory per-subscriber `asyncio.Queue` bus (`EventBus`) so slow UI rendering never slows down LLM streaming or disk I/O:
- `STREAM_TEXT_DELTA`, `STREAM_REASONING_DELTA`, `STREAM_TOOL_ARGS_DELTA`
- `SPINNER_STATE_CHANGED` (phase, label, started_at)
- `SUBAGENT_METRICS_TICK` (turns, tool_calls, active_tool, elapsed_s, cost)
- `COMPACTION_BACKGROUND_STARTED` / `COMPACTION_BACKGROUND_READY`

---

## 2. Two-Tier Queue Architecture

```mermaid
flowchart LR
    PRODUCERS["Producers<br/>(CLI / HITL / Runtime / ToolExecutor)"] -->|"1. Append to WAL (SoT)<br/>2. Publish Envelope"| DQ

    subgraph Tier1["Tier 1 — Pluggable Durable Queue (DurableQueueAdapter)"]
        DQ["Interface:<br/>publish · consume · ack · nack · reclaim_stale"]
        REDIS["RedisStreamsQueueAdapter<br/>(XADD / XREADGROUP / XACK / XAUTOCLAIM)"]
        SQLQ["SqliteDurableQueueAdapter<br/>(Default CLI: zero external broker)"]
        MEMQ["InMemoryQueueAdapter<br/>(--in-memory & tests)"]
        DQ -.-> REDIS
        DQ -.-> SQLQ
        DQ -.-> MEMQ
    end

    DQ -->|"3. Durable event delivery<br/>(at-least-once)"| SCHED["Scheduler Loop<br/>(Idempotent Handler + State Projection)"]

    subgraph Tier2["Tier 2 — In-Memory Async Scheduler Queue"]
        RUNQ["AgentRunQueue<br/>(asyncio.PriorityQueue + Dedup Set)"]
        POOL["Bounded Async Worker Pool<br/>(Semaphore: max_concurrent)"]
        RUNQ --> POOL
    end

    SCHED -->|"4. Enqueue READY agent_id"| RUNQ
    POOL -->|"5. Run AgentRuntime step"| RT["AgentRuntime"]
```

### 2.1 Tier 1: Pluggable `DurableQueueAdapter` Protocol

Any message broker or local durable queue can be plugged in via configuration (`queue.backend = "sqlite" | "redis" | "memory" | "custom:module.Class"`) by implementing a narrow, 7-method async protocol:

```python
class QueueMessage(BaseModel):
    delivery_id: str          # Broker-assigned ID (e.g., Redis Stream ID "1734800000-0" or SQLite row ID)
    topic: str                # Logical stream/channel (e.g., "harness.events.<session_id>")
    envelope: EventEnvelope
    attempt: int = 1
    enqueued_at: datetime

class DurableQueueAdapter(Protocol):
    async def start(self) -> None: ...
    async def close(self) -> None: ...

    async def publish(
        self,
        topic: str,
        envelope: EventEnvelope,
        *,
        dedup_key: str | None = None,
    ) -> str:
        """Persist event to durable queue and return broker delivery_id."""

    async def consume(
        self,
        topic: str,
        group: str,
        consumer: str,
        *,
        batch_size: int = 16,
        block_ms: int = 1000,
    ) -> list[QueueMessage]:
        """Fetch next batch of unacknowledged messages for consumer group."""

    async def ack(self, topic: str, group: str, delivery_id: str) -> None:
        """Mark message as durably processed."""

    async def nack(
        self,
        topic: str,
        group: str,
        delivery_id: str,
        *,
        requeue: bool = True,
        delay_ms: int = 0,
        error: str | None = None,
    ) -> None:
        """Reject message; optionally schedule retry with backoff or move to DLQ."""

    async def reclaim_stale(
        self,
        topic: str,
        group: str,
        consumer: str,
        *,
        min_idle_ms: int = 30_000,
        count: int = 32,
    ) -> list[QueueMessage]:
        """Reclaim orphaned messages from crashed consumers (e.g., Redis XAUTOCLAIM)."""
```

### 2.2 Built-In Queue Adapters

| Adapter | Transport | Delivery Semantics | Use Case |
|---|---|---|---|
| **`RedisStreamsQueueAdapter`** | Redis Streams (`XADD`, `XGROUP CREATE`, `XREADGROUP`, `XACK`, `XAUTOCLAIM`) + Dead-Letter Stream (`<topic>:dlq`) | At-least-once across multiple processes/hosts | Production distributed/daemon mode, multi-worker deployments, external observers |
| **`SqliteDurableQueueAdapter`** | `durable_queue_messages` SQLite table with transactional lease claiming (`claimed_by`, `lease_until`, `attempt`, `status`) | At-least-once, zero external infrastructure | **Default for local CLI** — single binary/process, survives crashes & restarts with zero Redis setup |
| **`InMemoryQueueAdapter`** | In-process `asyncio.Queue` + pending lease dict | In-memory at-least-once | `--in-memory` ephemeral mode and deterministic unit/integration tests |

#### Outbox / WAL-First Publication Guarantee
To prevent the classic dual-write gap (WAL succeeds, queue publish fails before crash):
1. Events are **always appended to the Page-Table WAL first** (getting a monotonic `wal_lsn`) and recorded in SQLite `events` with `published_to_queue = 0`.
2. A lightweight outbox relay publishes unpublished events to `DurableQueueAdapter.publish(...)` (using `dedup_key = event_id`) and sets `published_to_queue = 1`.
3. On startup after a crash, any `events` rows with `published_to_queue = 0` are immediately relayed to the durable queue. Because consumers are idempotent, duplicate publication is completely safe.

### 2.3 Tier 2: In-Memory Async Scheduler Queue (`AgentRunQueue`)

Once the `Scheduler` projects an event that moves an agent to `READY`, it pushes a lightweight `RunnableAgentTicket` into the in-memory `AgentRunQueue`:

```python
@dataclass(order=True)
class RunnableAgentTicket:
    priority: int                     # 0 = resumed HITL/approval, 10 = root agent, 20 = sync subagent, 30 = async subagent
    enqueued_monotonic: float         # FIFO tie-breaker within same priority
    agent_id: str = field(compare=False)
    session_id: str = field(compare=False)
    expected_version: int = field(compare=False)
```

Key properties of `AgentRunQueue`:
- **Deduplication Set (`_queued_agent_ids: set[str]`):** Prevents scheduling the same `agent_id` twice concurrently even if multiple wake-up events arrive in quick succession.
- **Fairness & Starvation Avoidance:** Resumed HITL tasks get highest priority (`0`) so the user sees immediate responsiveness after approving a tool or answering a question; subagents never starve the root agent.
- **Bounded Concurrency:** Workers acquire a slot from `anyio.Semaphore(max_concurrent)` before pulling the next ticket and transitioning `READY → RUNNING`.
- **Rehydratable on Restart:** Because `AgentRunQueue` is purely ephemeral RAM state, on startup the `Scheduler` simply queries SQLite for `SELECT agent_id, version FROM agents WHERE state = 'READY'` and repopulates `AgentRunQueue` immediately!

---

## 3. Idempotent Event Processing & Crash-Safe Execution

Because durable queues provide **at-least-once** delivery and any step can fail mid-execution, every consumer and side-effecting step enforces **idempotency** using two complementary keys:

| Key | Scope | Generated When | Purpose |
|---|---|---|---|
| **`request_id`** | Logical intent / command (deterministic for a step, e.g., `sha256(agent_id + checkpoint_id + step_index + call_index)` or client-supplied UUID) | When a command, tool call, approval request, or input prompt is first created | Prevents executing the **same logical action twice** across retries or duplicate deliveries |
| **`execution_id`** | Single worker attempt (fresh UUIDv7 on every `READY → RUNNING` transition) | When a worker claims an agent | **Fencing token**: rejects writes from a zombie/stale worker if another worker has already reclaimed the agent |

### 3.1 Idempotency Guard Algorithm

Every failable handler claims its work with `IdempotencyLedger.claim(scope, request_id, execution_id)` and finishes with `complete()` or `fail()`:

```text
1. BEGIN IMMEDIATE TRANSACTION (SQLite)
2. Look up (scope, request_id) in `idempotency_keys`:
   - If status == 'COMPLETED':
       → Return cached `result_ref` immediately (NO-OP; ack queue message).
   - If status == 'IN_PROGRESS' and lease_expires_at > now and owner_execution_id != execution_id:
       → Another active worker owns this step; skip/nack with short delay.
   - If missing OR lease expired:
       → UPSERT row with status = 'IN_PROGRESS', owner_execution_id = execution_id, lease_expires_at = now + lease_ttl.
3. COMMIT claim.
4. Perform the failable operation (e.g., LLM call, tool execution, worktree creation),
   passing `execution_id` as a fencing check on any DB writes.
5. BEGIN IMMEDIATE TRANSACTION:
   - Verify `agents.active_execution_id == execution_id` (fencing check).
   - Persist resulting state / `tool_outputs` row / checkpoint.
   - Mark `idempotency_keys.status = 'COMPLETED'`, store `result_ref`.
   - COMMIT.
6. ACK durable queue message.
```

### 3.2 Idempotency Matrix Across Failable Steps

| Failable Step | `request_id` Derivation | What Happens on Mid-Step Crash & Replay |
|---|---|---|
| Event Projection (WAL → SQLite) | `event_id` | `INSERT OR IGNORE` on `events(event_id)` + optimistic `agents.version` check; replayed event is a safe no-op |
| Tool Approval Creation | `hash(agent_id, step_index, call_index, "approval")` | `UNIQUE(request_id)` on `pending_requests`; never creates duplicate approval modals |
| Tool Approval Resolution | `pending_request_id` | Atomic `UPDATE pending_requests SET status='APPROVED' WHERE id=? AND status='PENDING'`; second resolution rejected |
| Tool Execution | `hash(agent_id, step_index, call_index, "exec")` | Checks `tool_executions(request_id)`: if `COMPLETED`, reuses persisted `tool_output_id`. If `EXECUTING` when crashed (uncertain side effect on a non-idempotent tool like `shell`), marks `INTERRUPTED_UNKNOWN` and tells the agent instead of re-running it |
| Checkpoint Commit | `hash(agent_id, step_index, phase)` | `UNIQUE(agent_id, step_index, phase)`; safe idempotent upsert |
| Subagent Spawn | `hash(parent_agent_id, step_index, call_index, "spawn")` | Returns existing `subagent_id` instead of spawning duplicate subagents/worktrees |
| Memory Consolidation | `hash(session_id, consolidation_window_end_lsn)` | Consolidates each WAL LSN window at most once |

> **Important Safety Rule for Non-Idempotent Tools (`shell`, mutating MCP tools):** If the process crashes *after* launching a shell command (`tool_executions.status = 'EXECUTING'`) and *before* recording `TOOL_COMPLETED`, blind automatic re-execution could run a destructive command twice. On recovery, the harness detects `EXECUTING` with a dead `execution_id`, transitions the tool execution to `INTERRUPTED_UNKNOWN`, and resumes the agent with a tool result saying the command may have partly completed. The agent decides what to do next, and any rerun goes through the normal permission check. Policy-allowed read-only tools (`read_file`, `glob`, `grep`, `list_agents`) retry automatically.
