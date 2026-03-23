# Production-Grade Distributed Operation Processing System Design

## 1. Architecture Overview

### Chosen approach: PostgreSQL as the system of record + queue, with transactional outbox

I recommend **PostgreSQL as the primary queue and consistency boundary**, using:

- `operations` table as the durable work queue
- `SELECT ... FOR UPDATE SKIP LOCKED` for distributed claiming
- `operation_steps` (or embedded step state) for resumable workflows
- `idempotency_keys` / `external_effects` tables for deduplication
- `outbox` table for all externally visible side effects
- optional Redis only for caching and rate limiting, **not** for correctness

### Why PostgreSQL wins here

Given the stated load (~10 RPS, steady, latency budget up to 10 seconds), PostgreSQL is the strongest choice because:

1. **Financial consistency is the primary requirement**, not throughput.
2. The queue must share the same transaction boundary as balances, reservations, operation state, and idempotency records.
3. `SKIP LOCKED` gives a simple and robust distributed work distribution mechanism without global locks.
4. Crash recovery becomes much simpler when queue state, workflow progress, balance mutations, idempotency markers, and outbox events all live in the same ACID database.
5. Redis Streams would add another failure domain and force cross-system coordination for exactly-once behavior.

### Why not Redis Streams as the main queue

Redis Streams is attractive for throughput, but here it is inferior because:

- it does **not** naturally share ACID boundaries with PostgreSQL balance mutations
- exact deduplication for financial effects still ends up being enforced in PostgreSQL
- pending-entry recovery + external side effect safety becomes more operationally complex
- the system would still need PostgreSQL-based business locking and idempotency

### Why not a hybrid queue-first design

A hybrid design adds complexity without meaningful gain at 10 RPS. It only becomes justified when the system later needs significantly higher throughput, looser latency, or fan-out event distribution. For current requirements, the hybrid approach would mostly duplicate state handling.

### Core architectural principles

1. **All financial truth and wallet state live in PostgreSQL.**
2. **External side effects are never executed directly from inside the operation DB transaction.**
3. **Every externally visible effect has its own idempotency identity.**
4. **Long-running operations are modeled as resumable workflows with explicit persisted steps.**
5. **Wallet state is stored locally in PostgreSQL with explicit reservations and versioned updates, not derived from an external provider on demand.**

---

## 2. Execution Model

### Chosen model: Step-based workflow engine (state machine) with saga-style compensation where applicable

I would redesign operation execution as a **persisted step machine**:

- each operation type defines a deterministic workflow
- each workflow is broken into explicit steps
- each step has:
  - name
  - status
  - input/output payload
  - retry policy
  - idempotency scope
  - whether it is local or external
- progress is persisted after each committed step

This is effectively a **lightweight workflow engine** implemented in the application, with saga ideas for compensation when needed.

### Why this model

A single `process(operation)` call is too coarse for complex operations like blockchain transfers. It hides partial progress and makes crash recovery dangerous. A step machine gives:

- safe resume after crash
- exact knowledge of whether an external call was only prepared, dispatched, acknowledged, or confirmed
- per-step retry semantics
- deterministic replay
- auditable execution history

### Example workflow: ERC20 transfer

1. `VALIDATE_REQUEST`
2. `LOCK_FUNDS` (reserve balance)
3. `CALCULATE_GAS`
4. `CREATE_BLOCKCHAIN_INTENT`
5. `LOAD_SIGNING_MATERIAL_REFERENCE`
6. `ENQUEUE_BROADCAST_EFFECT`
7. `WAIT_BROADCAST_RESULT`
8. `WAIT_CHAIN_CONFIRMATION`
9. `FINALIZE_WALLET_STATE`
10. `COMPLETE_OPERATION`

Important: the actual blockchain broadcast is **not** performed inline by the worker while holding a DB transaction. Instead, the worker records an outbox command that a relay executes safely.

### Saga semantics

Use compensation only where the domain permits it:

- reserve funds -> compensate by releasing reservation
- create pending transaction -> compensate by marking canceled
- blockchain broadcast -> generally **cannot** be compensated after on-chain submission; therefore the workflow must treat broadcast as a point-of-no-return and model post-broadcast recovery explicitly

---

## 3. Idempotency System

A fintech-safe design needs idempotency at multiple layers.

### 3.1 Request-level idempotency

For externally triggered operations, require an ingress `idempotency_key` (or derive one from the upstream event id) for any command with monetary effect.

Example uniqueness scope:

- `(tenant_id, operation_type, idempotency_key)` unique

Behavior:

- if first request: create root operation
- if duplicate request with identical payload hash: return existing operation/result
- if same key with different payload: reject as conflict

### 3.2 Operation-level idempotency

Each operation gets a stable internal `operation_id` and a deterministic `operation_key` where possible.

Examples:

- transfer from wallet A to B with upstream event key X -> stable root operation key
- confirm_transaction(txHash) -> unique on `(type, txHash)`
- activate_wallet(walletId) -> unique on `(type, walletId)`

This prevents duplicate operation creation from internal fan-out or repeated upstream events.

### 3.3 Step-level idempotency

Each workflow step gets a unique identity:

- `(operation_id, step_name, attempt_group)`

For logical steps that must execute once, enforce uniqueness via a `operation_effects` / `step_executions` table.

### 3.4 External-call idempotency

For every external side effect, create a stable `effect_key` before dispatch.

Examples:

- blockchain broadcast intent ID
- provider payment request key
- wallet activation provider command key

Table constraint:

- `external_effects(effect_key)` unique

This key is passed to the provider whenever the provider supports idempotency. If provider does not support it, the system still uses the effect key locally to guarantee it will never intentionally send a second distinct request for the same logical effect.

### 3.5 Deduplication table design intent

The dedup layer stores:

- idempotency key
- payload hash
- created operation id
- final response snapshot or operation reference
- state (`IN_PROGRESS`, `COMPLETED`, `FAILED_DETERMINISTIC`)

This lets the ingress layer deduplicate repeated external triggers and avoid creating duplicate workflows.

---

## 4. External Call Safety (Most Important Part)

### Chosen pattern: Transactional outbox + effect registry + provider correlation key

This is the critical solution to the crash-after-external-call problem.

### Non-negotiable rule

**The worker that mutates business state must never execute an irreversible external side effect before durably recording that side effect intent in PostgreSQL.**

### External effect state machine

For every external side effect create an `external_effects` row with states such as:

- `NEW`
- `DISPATCHING`
- `SENT`
- `ACKNOWLEDGED`
- `CONFIRMED`
- `UNKNOWN`
- `FAILED_RETRYABLE`
- `FAILED_FINAL`

And an `outbox` row referencing that effect.

### Step-by-step flow for safe external execution

#### Phase A: prepare effect inside DB transaction

Inside a single DB transaction the worker:

1. locks the operation row
2. verifies current workflow step
3. writes or upserts `external_effects(effect_key=...)`
4. writes an `outbox` row for `BLOCKCHAIN_BROADCAST_REQUESTED`
5. updates operation step to `WAIT_BROADCAST_RESULT`
6. commits

At this point, **no external call has happened yet**, but the system has durably recorded that exactly one logical broadcast should occur.

#### Phase B: relay dispatches outbox

A separate outbox relay process:

1. claims outbox rows with `SKIP LOCKED`
2. atomically marks the outbox row as in-flight
3. reads referenced `external_effects`
4. if effect already in terminal sent/acknowledged state, skip duplicate dispatch
5. otherwise sends request to provider using the stable `effect_key`
6. records provider response in `external_effects`
7. marks outbox item delivered or schedules retry

#### Phase C: operation resumes based on effect state

The operation worker later resumes the workflow:

- if broadcast acknowledged and tx hash known -> persist tx hash and move to confirmation wait step
- if status unknown due to timeout -> reconcile using provider lookup or chain query
- if retryable failure before confirmed send -> relay retries same effect key

### Why this prevents double-send after crash

Consider the dangerous case:

1. relay sends blockchain transaction
2. process crashes before DB update

To handle this safely, **the relay itself must use a two-phase dispatch discipline**:

#### Relay dispatch discipline

1. In DB transaction:
   - lock effect row
   - if state terminal, stop
   - set state = `DISPATCHING`
   - increment dispatch attempt
   - commit
2. Outside transaction:
   - call provider with `effect_key`
3. In DB transaction:
   - persist provider response and set state accordingly

If crash happens after step 2 but before step 3, effect remains `DISPATCHING`. On recovery, the system must **not blindly resend**. It must first reconcile.

### Recovery rule for `DISPATCHING`

A sweeper handles stale `DISPATCHING` rows:

1. if provider supports idempotent lookup by request key -> query provider using `effect_key`
2. if blockchain submission may have happened -> query by preallocated nonce / wallet sequence / correlation metadata
3. if found -> mark `SENT` or `ACKNOWLEDGED`
4. only if proven not sent may it transition back to retryable dispatch

### How to make blockchain broadcasting truly safe

For blockchain sends, you need a **deterministic chain-level uniqueness anchor**.

Best approach for account-based chains like Ethereum/ERC20:

- allocate the sender nonce in PostgreSQL before broadcast
- persist a `blockchain_intent` row with `(wallet_id, chain_id, nonce)` unique
- sign and send the transaction for exactly that nonce

This is extremely important. Even if the relay crashes after sending, a retry must never create a second economic transfer with a new nonce. Recovery must inspect whether nonce N was already used or transaction hash exists. The unique nonce acts as the chain-level idempotency anchor.

#### ERC20 safe flow

1. reserve funds in local wallet state
2. allocate chain nonce in DB (`wallet_nonce_allocations`)
3. create blockchain intent with unique `(wallet, nonce)`
4. enqueue outbox broadcast
5. relay signs/sends exactly transaction for that nonce
6. if crash after send, recovery checks chain/provider for nonce usage
7. once tx hash observed, persist it and continue

This solves the specific crash scenario: crash after provider send but before DB commit cannot lead to sending a second transfer with a new nonce, because the intent is bound to the same nonce and effect key.

### Provider timeout handling

Timeout is never treated as “definitely failed”. It is treated as `UNKNOWN`.

For `UNKNOWN` external effects:

1. stop automatic blind resend
2. reconcile with provider/chain using correlation key, nonce, or provider reference
3. resend only when proven absent

This is the single most important discipline for avoiding double charge / double spend.

---

## 5. Operation Claiming Strategy

### Claiming with PostgreSQL

Workers poll for executable operations:

- status in (`NEW`, maybe retryable `ERROR` converted back to `NEW`)
- `start_at <= now()`
- not blocked by dependency / awaiting external event
- ordered by `start_at`, `priority`, `created_at`

Use:

```sql
SELECT id
FROM operations
WHERE status = 'NEW'
  AND start_at <= now()
ORDER BY start_at, created_at
FOR UPDATE SKIP LOCKED
LIMIT :batchSize;
```

Then immediately update claimed rows:

- `claimed_by`
- `claim_token`
- `claim_expires_at`
- `worker_heartbeat_at`
- `status` remains `NEW` or becomes `IN_PROGRESS` (recommended to add explicit `IN_PROGRESS`)

### Important note on status model

Your current statuses are minimal. For production I strongly recommend extending them with:

- `IN_PROGRESS`
- `WAITING_EXTERNAL`
- `CANCELLED` (optional)

If that is politically impossible, then emulate them via step state + claim lease fields, but operationally this is worse.

### Lock duration

The row lock from `FOR UPDATE SKIP LOCKED` should live **only for the short claiming transaction**, typically milliseconds. Never hold DB locks for the actual business execution.

### Claim lease

After claiming, execution ownership is represented by a **lease**, not a DB lock.

Fields:

- `claim_token`
- `claimed_by`
- `claim_expires_at`
- `worker_heartbeat_at`

A worker periodically extends the lease while processing. If the pod dies, the lease expires and another worker may safely resume.

### Avoiding starvation

Use:

- ordered polling by `start_at, created_at`
- bounded batch size
- periodic sweep for stuck expired leases
- occasional randomization or shard partitioning if one class dominates
- separate lanes/queues by operation type if needed later

At 10 RPS, starvation should be easy to control with straightforward ordering and modest batch sizes.

---

## 6. Transaction Boundaries

### Inside DB transaction

Keep only short, deterministic, ACID-safe work inside a transaction:

- claim operation
- load operation + current step + related rows
- validate state preconditions
- create/update wallet reservations and local wallet state
- allocate blockchain nonce
- create child operations
- upsert idempotency rows
- append outbox rows
- persist workflow step transition
- persist retry schedule

### Outside DB transaction

Run outside the transaction:

- external HTTP/RPC/provider calls
- waiting for blockchain confirmations
- AWS Secrets retrieval if remote and slow (prefer cached reference or local secret injection)
- expensive CPU work if it can be precomputed separately

### Consistency rule

The database transaction records the **intent** and **resulting state transition**, while external work happens asynchronously via outbox or wait/reconcile steps.

This yields a durable recovery point after every step.

---

## 7. Failure Scenarios

### 7.1 Pod crash during local execution

If the pod crashes after claiming but before committing any state transition:

- claim lease eventually expires
- another worker reclaims operation
- since no step commit occurred, workflow restarts from last committed step

### 7.2 Crash after external call

This is handled by the external effect state machine.

- if crash occurs after provider send but before DB update, effect remains `DISPATCHING` or `UNKNOWN`
- sweeper reconciles using effect key / nonce / provider lookup
- system never blindly issues a second economically distinct effect

### 7.3 Duplicate retries

Retries are safe because:

- operation creation is idempotent
- step transitions are idempotent
- wallet state mutations use unique business event keys
- external effect uses stable `effect_key`
- timeout means reconcile-first, not resend-first

### 7.4 Partial execution of multi-step operation

Each committed step stores progress. Resume logic:

- load current step pointer
- inspect step result payload
- continue from next unfinished step
- if step is external and in ambiguous state, reconcile before advancing

### 7.5 DB deadlocks

Mitigations:

- strict lock ordering across tables (e.g. operation -> wallet_state -> balance_reservation -> nonce allocation)
- keep transactions short
- use retriable transaction wrapper for SQLSTATE deadlock / serialization failures
- partition hot rows if needed

Deadlock retries must be safe because local writes are idempotent and no external effect occurs inside the transaction.

### 7.6 Duplicate message/event delivery from upstream

Handled by request-level idempotency and unique business keys.

### 7.7 External provider returns success but response is lost

Treat as `UNKNOWN`, then reconcile via provider query or blockchain nonce/tx lookup.

### 7.8 Kubernetes termination during processing

- readiness set to failed immediately
- stop claiming new work
- continue heartbeating active leases for grace period
- finish current local transaction and persist checkpoint
- allow long external waits to be resumed by another pod after lease expiration

---

## 8. Worker Design Pseudocode

### 8.1 Polling loop

```kotlin
class OperationPollingWorker(
    private val claimService: ClaimService,
    private val executor: OperationExecutor,
    private val concurrency: Int
) {
    suspend fun run() = coroutineScope {
        repeat(concurrency) { workerIndex ->
            launch {
                while (currentCoroutineContext().isActive) {
                    val claimed = claimService.claimBatch(limit = 10)

                    if (claimed.isEmpty()) {
                        delay(250)
                        continue
                    }

                    claimed.forEach { claimedOp ->
                        launch {
                            executor.executeClaimed(claimedOp)
                        }
                    }
                }
            }
        }
    }
}
```

### 8.2 Claim batch

```kotlin
suspend fun claimBatch(limit: Int): List<ClaimedOperation> =
    tx {
        val ids = operationRepo.selectClaimableForUpdateSkipLocked(limit)
        val token = UUID.randomUUID().toString()
        val now = clock.instant()
        val leaseUntil = now.plusSeconds(30)

        ids.map { id ->
            operationRepo.markClaimed(
                id = id,
                claimToken = token,
                claimedBy = podInfo.instanceId,
                claimExpiresAt = leaseUntil
            )
        }
    }
```

### 8.3 Execute claimed operation

```kotlin
suspend fun executeClaimed(claimed: ClaimedOperation) {
    try {
        while (true) {
            val decision = tx {
                val op = operationRepo.getForExecution(claimed.id, claimed.claimToken)
                    ?: return@tx ExecutionDecision.LeaseLost

                val workflow = workflowRegistry.get(op.type)
                val step = workflow.nextExecutableStep(op)
                    ?: return@tx ExecutionDecision.NothingToDo

                when (step.kind) {
                    StepKind.LOCAL -> {
                        step.executeInsideTransaction(op)
                    }
                    StepKind.PREPARE_EXTERNAL -> {
                        step.prepareExternalEffectInsideTransaction(op)
                    }
                    StepKind.WAIT_EXTERNAL -> {
                        step.checkExternalStateInsideTransaction(op)
                    }
                }
            }

            when (decision) {
                is ExecutionDecision.Completed -> return
                is ExecutionDecision.WaitingExternal -> return
                is ExecutionDecision.RetryAt -> return
                is ExecutionDecision.Continue -> continue
                is ExecutionDecision.LeaseLost -> return
                is ExecutionDecision.Failed -> return
                is ExecutionDecision.NothingToDo -> return
            }
        }
    } catch (e: Throwable) {
        handleExecutionFailure(claimed, e)
    }
}
```

### 8.4 Retry scheduling

```kotlin
suspend fun handleExecutionFailure(claimed: ClaimedOperation, error: Throwable) {
    tx {
        val op = operationRepo.getForUpdate(claimed.id) ?: return@tx
        val processor = workflowRegistry.get(op.type)

        if (!processor.isRepeatable(op) || op.retryCount >= op.maxRetries) {
            operationRepo.markError(op.id, reason = error.message)
            return@tx
        }

        val nextStartAt = backoffPolicy.nextTime(op.retryCount)
        operationRepo.scheduleRetry(
            id = op.id,
            retryCount = op.retryCount + 1,
            startAt = nextStartAt,
            lastError = error.message
        )
    }
}
```

### 8.5 Outbox relay

```kotlin
suspend fun relayLoop() {
    while (currentCoroutineContext().isActive) {
        val items = tx { outboxRepo.claimBatch(limit = 50) }
        if (items.isEmpty()) {
            delay(200)
            continue
        }

        items.forEach { item ->
            launch {
                dispatchOutboxItem(item)
            }
        }
    }
}

suspend fun dispatchOutboxItem(item: OutboxItem) {
    val effect = tx { effectRepo.markDispatching(item.effectId) } ?: return

    val sendResult = try {
        providerClient.send(effect.requestPayload, effect.effectKey)
    } catch (e: TimeoutException) {
        tx { effectRepo.markUnknown(effect.id, e.message) }
        return
    } catch (e: Throwable) {
        tx { effectRepo.markRetryableFailure(effect.id, e.message) }
        return
    }

    tx {
        effectRepo.recordSendResult(
            effectId = effect.id,
            providerRef = sendResult.providerRef,
            externalId = sendResult.externalId,
            txHash = sendResult.txHash,
            status = EffectStatus.ACKNOWLEDGED
        )
        outboxRepo.markDelivered(item.id)
    }
}
```

### 8.6 Stale dispatch reconciliation

```kotlin
suspend fun reconcileStaleDispatches() {
    val staleEffects = tx { effectRepo.findStaleDispatching(olderThan = Duration.ofSeconds(30)) }

    staleEffects.forEach { effect ->
        val state = providerReconciliationService.lookup(effect)

        tx {
            when (state) {
                is ReconciledState.Found -> effectRepo.markAcknowledged(effect.id, state.reference)
                is ReconciledState.NotFound -> effectRepo.returnToRetryable(effect.id)
                is ReconciledState.StillUnknown -> effectRepo.bumpReconcileSchedule(effect.id)
            }
        }
    }
}
```

---

## 9. Concurrency Model

### Recommendation: Coroutines for orchestration, Reactor at integration boundaries if needed

Since the stack includes both Reactor and Coroutines, my recommendation is:

- use **Kotlin Coroutines** as the primary execution model for workers and workflow orchestration
- keep reactive drivers/clients where useful (R2DBC, WebClient)
- convert Reactor publishers to suspending functions at service boundaries

### Why Coroutines are a better fit here

This system is workflow-heavy, not stream-heavy. Coroutines give:

- clearer sequential step logic
- easier transaction demarcation
- better readability for retry/reconcile branches
- fewer footguns than deeply chained reactive pipelines

Use Reactor only where the underlying library already exposes it efficiently.

### Thread model

- small fixed set of poller coroutines
- bounded execution concurrency per pod
- IO-bound work on non-blocking clients when possible
- blocking provider SDKs isolated on dedicated dispatcher
- lease heartbeat on separate lightweight coroutine

### Backpressure

Backpressure is enforced by:

- claim batch size
- max concurrent claimed operations per pod
- per-provider concurrency limits
- outbox relay concurrency limits
- bounded retry rate

At 10 RPS, simple semaphore-based concurrency control is enough.

---

## 10. Database Design

### 10.1 `operations`

```sql
CREATE TABLE operations (
    id UUID PRIMARY KEY,
    tenant_id UUID NOT NULL,
    type TEXT NOT NULL,
    status TEXT NOT NULL,
    current_step TEXT,
    payload JSONB NOT NULL,
    result_payload JSONB,
    start_at TIMESTAMPTZ NOT NULL,
    retry_count INT NOT NULL DEFAULT 0,
    max_retries INT NOT NULL DEFAULT 0,
    idempotency_key TEXT,
    payload_hash TEXT,
    parent_operation_id UUID,
    claimed_by TEXT,
    claim_token TEXT,
    claim_expires_at TIMESTAMPTZ,
    worker_heartbeat_at TIMESTAMPTZ,
    last_error_code TEXT,
    last_error_message TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    version BIGINT NOT NULL DEFAULT 0,
    CONSTRAINT fk_parent_operation
        FOREIGN KEY (parent_operation_id) REFERENCES operations(id)
);
```

Indexes:

```sql
CREATE INDEX idx_operations_claimable
    ON operations (status, start_at, created_at)
    WHERE status = 'NEW';

CREATE INDEX idx_operations_expired_lease
    ON operations (claim_expires_at)
    WHERE claim_expires_at IS NOT NULL;

CREATE UNIQUE INDEX uq_operations_request_idempotency
    ON operations (tenant_id, type, idempotency_key)
    WHERE idempotency_key IS NOT NULL;
```

### 10.2 `operation_steps`

```sql
CREATE TABLE operation_steps (
    id BIGSERIAL PRIMARY KEY,
    operation_id UUID NOT NULL REFERENCES operations(id),
    step_name TEXT NOT NULL,
    step_status TEXT NOT NULL,
    attempt_no INT NOT NULL DEFAULT 0,
    step_input JSONB,
    step_output JSONB,
    next_retry_at TIMESTAMPTZ,
    last_error TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (operation_id, step_name)
);
```

### 10.3 `idempotency_keys`

```sql
CREATE TABLE idempotency_keys (
    id BIGSERIAL PRIMARY KEY,
    tenant_id UUID NOT NULL,
    scope TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    payload_hash TEXT NOT NULL,
    operation_id UUID NOT NULL REFERENCES operations(id),
    state TEXT NOT NULL,
    response_snapshot JSONB,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (tenant_id, scope, idempotency_key)
);
```

### 10.4 `external_effects`

```sql
CREATE TABLE external_effects (
    id UUID PRIMARY KEY,
    operation_id UUID NOT NULL REFERENCES operations(id),
    effect_type TEXT NOT NULL,
    effect_key TEXT NOT NULL,
    status TEXT NOT NULL,
    provider_name TEXT NOT NULL,
    request_payload JSONB NOT NULL,
    provider_reference TEXT,
    external_id TEXT,
    tx_hash TEXT,
    dispatch_attempts INT NOT NULL DEFAULT 0,
    last_error TEXT,
    reconcile_after TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (effect_key)
);
```

Indexes:

```sql
CREATE INDEX idx_external_effects_status_reconcile
    ON external_effects (status, reconcile_after);

CREATE INDEX idx_external_effects_operation
    ON external_effects (operation_id);
```

### 10.5 `outbox`

```sql
CREATE TABLE outbox (
    id BIGSERIAL PRIMARY KEY,
    aggregate_type TEXT NOT NULL,
    aggregate_id UUID NOT NULL,
    event_type TEXT NOT NULL,
    effect_id UUID,
    payload JSONB NOT NULL,
    status TEXT NOT NULL,
    available_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    claimed_by TEXT,
    claim_token TEXT,
    claim_expires_at TIMESTAMPTZ,
    delivery_attempts INT NOT NULL DEFAULT 0,
    last_error TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    FOREIGN KEY (effect_id) REFERENCES external_effects(id)
);
```

Indexes:

```sql
CREATE INDEX idx_outbox_available
    ON outbox (status, available_at, created_at)
    WHERE status IN ('NEW', 'RETRY');
```

### 10.6 `wallet_state`

For a custodial platform, the service must keep the authoritative wallet state locally in PostgreSQL. External systems are integration points, not the source of truth for available balances or operation progress.

```sql
CREATE TABLE wallet_state (
    wallet_id UUID NOT NULL,
    asset_code TEXT NOT NULL,
    available_amount NUMERIC(36, 18) NOT NULL,
    reserved_amount NUMERIC(36, 18) NOT NULL DEFAULT 0,
    pending_outgoing_amount NUMERIC(36, 18) NOT NULL DEFAULT 0,
    pending_incoming_amount NUMERIC(36, 18) NOT NULL DEFAULT 0,
    version BIGINT NOT NULL DEFAULT 0,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (wallet_id, asset_code),
    CHECK (available_amount >= 0),
    CHECK (reserved_amount >= 0),
    CHECK (pending_outgoing_amount >= 0),
    CHECK (pending_incoming_amount >= 0)
);
```

### 10.7 `wallet_state_transitions`

This table records every logical balance mutation applied to local wallet state and protects it with a unique business key. It is the durable audit trail for local wallet-state changes in this custodial platform.

```sql
CREATE TABLE wallet_state_transitions (
    id UUID PRIMARY KEY,
    wallet_id UUID NOT NULL,
    asset_code TEXT NOT NULL,
    operation_id UUID NOT NULL REFERENCES operations(id),
    transition_type TEXT NOT NULL,
    delta_available NUMERIC(36, 18) NOT NULL DEFAULT 0,
    delta_reserved NUMERIC(36, 18) NOT NULL DEFAULT 0,
    delta_pending_outgoing NUMERIC(36, 18) NOT NULL DEFAULT 0,
    delta_pending_incoming NUMERIC(36, 18) NOT NULL DEFAULT 0,
    business_event_key TEXT NOT NULL,
    metadata JSONB,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (business_event_key)
);
```

### 10.8 `balance_reservations`

```sql
CREATE TABLE balance_reservations (
    id UUID PRIMARY KEY,
    wallet_id UUID NOT NULL,
    operation_id UUID NOT NULL REFERENCES operations(id),
    asset_code TEXT NOT NULL,
    amount NUMERIC(36, 18) NOT NULL,
    status TEXT NOT NULL,
    expires_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (wallet_id, operation_id, asset_code)
);
```

### 10.9 `wallet_nonce_allocations`

```sql
CREATE TABLE wallet_nonce_allocations (
    id BIGSERIAL PRIMARY KEY,
    wallet_id UUID NOT NULL,
    chain_id BIGINT NOT NULL,
    nonce BIGINT NOT NULL,
    operation_id UUID NOT NULL REFERENCES operations(id),
    status TEXT NOT NULL,
    tx_hash TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (wallet_id, chain_id, nonce),
    UNIQUE (operation_id)
);
```

This table is essential for blockchain exactly-once semantics and is coordinated with local wallet state.

---

## 11. Kubernetes Integration

### Graceful shutdown (critical)

On SIGTERM:

1. fail readiness probe immediately
2. stop polling / claiming new operations
3. continue heartbeat for currently leased operations
4. finish any in-flight DB transaction
5. stop after grace period; unfinished operations are resumed later via expired lease reclaim

### Probe design

#### Readiness

Ready only if:

- DB reachable
- worker not shutting down
- claim loop healthy
- outbox relay healthy enough for this pod role

#### Liveness

Liveness should only fail for real stuck process conditions, not transient provider issues.

Track:

- main event loop heartbeat
- DB pool health
- deadlock / blocking watchdog if needed

### HPA implications

Since queue depth is in PostgreSQL, CPU alone is a weak autoscaling signal. Better autoscaling metrics:

- count of claimable operations
- oldest claimable operation age
- outbox backlog depth
- stale dispatch count
- pending reservations per wallet/asset

At low load, one or two pods may be enough. HPA should not scale aggressively because rebalancing has lease handoff costs.

---

## 12. Redis Usage (Optional)

Redis is **not required for correctness**.

### Good optional uses

- short-lived cache for gas estimates or provider metadata
- rate limiting for external providers
- distributed cache for hot reference data

### Bad uses here

- distributed lock for financial correctness
- primary operation queue
- source of truth for idempotency

If Redis is down, the system should still safely process operations, perhaps with reduced performance.

---

## 13. Observability

### Metrics

Expose at least:

#### Queue / workflow metrics

- claimable operations count
- operations in progress count
- operation age percentile
- time spent per step
- retry count by operation type
- expired lease reclaim count

#### Outbox / external effect metrics

- outbox backlog size
- outbox dispatch latency
- external effects in `UNKNOWN`
- stale `DISPATCHING` count
- reconcile success/failure count
- provider timeout rate
- provider idempotency conflict count

#### Financial safety metrics

- duplicate idempotency request count
- wallet state update conflict count
- reservation stuck count
- nonce allocation drift / gaps

### Logging

Structured logs with:

- `operation_id`
- `effect_key`
- `step_name`
- `claim_token`
- `wallet_id`
- `provider_name`
- `tx_hash`
- `idempotency_key`

Never log secrets or private keys.

### Tracing

One root trace per operation. Link outbox relay traces back to operation trace using propagated correlation fields.

---

## 14. Detailed Execution Flow

### 14.1 Generic operation flow

1. Trigger ingress receives an external event with `idempotency_key` / source event id
2. In DB transaction:
   - validate uniqueness
   - create operation in `NEW`
   - create initial step state
3. Poller claims operation via `SKIP LOCKED`
4. Worker executes local deterministic steps inside short DB transactions
5. If external effect needed:
   - write `external_effects`
   - write `outbox`
   - move operation to waiting step
6. Outbox relay dispatches side effect
7. Reconciliation updates effect state if needed
8. Worker resumes waiting operation when effect/confirmation is available
9. Final wallet-state update / reservation settlement occurs
10. Operation marked `COMPLETED`

### 14.2 ERC20 transfer flow

1. Create root operation with idempotency key
2. Validate source wallet and business constraints
3. Reserve user funds and estimated fees
4. Allocate unique chain nonce for source wallet
5. Build deterministic blockchain intent
6. Persist external effect with unique `effect_key`
7. Persist outbox `BROADCAST_ERC20`
8. Relay loads secret reference, signs, sends tx for allocated nonce
9. If provider times out, mark effect `UNKNOWN`, reconcile by nonce / tx hash
10. Once tx hash known, operation waits for confirmations
11. On confirmation, settle local wallet state permanently
12. Release unused gas reservation if any
13. Mark operation `COMPLETED`

---

## 15. Sequence Diagrams (Text)

### 15.1 Normal operation

```text
External System -> Trigger Ingress: transfer event (idempotency-key=K1)
Trigger Ingress -> DB: insert idempotency_keys + operations + operation_steps
Trigger Ingress -> Source: ack / accepted(operationId)

Worker -> DB: SELECT ... FOR UPDATE SKIP LOCKED
Worker -> DB: claim operation lease
Worker -> DB: validate + reserve funds + allocate nonce + create external_effect + create outbox
Worker -> DB: commit

Relay -> DB: claim outbox row
Relay -> DB: mark effect DISPATCHING
Relay -> Provider/Blockchain: send request(effect_key, nonce)
Provider/Blockchain -> Relay: txHash / ack
Relay -> DB: mark effect ACKNOWLEDGED, mark outbox DELIVERED

Worker -> DB: resume operation
Worker -> Chain/Provider: check confirmation (or via callback ingestion)
Worker -> DB: finalize wallet state + complete operation
Operator/System -> DB/Read API: query operation status
```

### 15.2 Crash after external send

```text
Relay -> DB: mark effect DISPATCHING
Relay -> Provider/Blockchain: send tx for nonce=57
Relay: crashes before DB update

Sweeper -> DB: finds stale DISPATCHING effect
Sweeper -> Chain/Provider: lookup by effect_key / nonce=57
Chain/Provider -> Sweeper: transaction exists, txHash=0xabc
Sweeper -> DB: mark effect ACKNOWLEDGED(txHash=0xabc)
Worker -> DB: resume operation from waiting step
```

### 15.3 Provider timeout

```text
Relay -> DB: mark effect DISPATCHING
Relay -> Provider: send request(effect_key=E1)
Provider -X-> Relay: timeout / unknown response
Relay -> DB: mark effect UNKNOWN, schedule reconcile

Reconciler -> Provider: lookup by E1
alt found
  Reconciler -> DB: mark effect ACKNOWLEDGED
else not found
  Reconciler -> DB: mark effect FAILED_RETRYABLE
  Relay -> Provider: resend with same E1
end
```

---

## 16. Hidden Race Conditions and Double-Spend Risks

### Race 1: duplicate operation creation from repeated external trigger

Mitigation:

- unique request idempotency constraint
- payload hash comparison

### Race 2: two pods processing same operation

Mitigation:

- `SKIP LOCKED` claim transaction
- lease token checked on every state write

### Race 3: operation resumed while stale worker still running

Mitigation:

- every write includes `WHERE id = :id AND claim_token = :token`
- stale worker loses lease and its writes affect 0 rows

### Race 4: double wallet-state mutation on retry

Mitigation:

- versioned wallet updates plus `business_event_key` uniqueness on state transition records

### Race 5: blockchain double-send with new nonce after timeout

Mitigation:

- nonce allocated once in DB
- timeout => reconcile before any resend

### Race 6: callback arrives before polling worker resumes

Mitigation:

- callback handler updates `external_effects` idempotently
- worker sees latest effect state on next resume

### Race 7: balance check without reservation

Mitigation:

- never rely on read-then-write balance updates without reservation + version check
- use reservation or serializable business lock strategy

---

## 17. Testing Strategy

### Unit tests

- workflow step transition tests
- backoff and retry eligibility tests
- idempotency conflict tests
- lease loss behavior tests

### Integration tests

- duplicate external trigger deliveries with same idempotency key
- two workers claiming concurrently
- deadlock retry tests
- outbox relay crash simulation
- stale dispatch reconciliation
- callback + poller race

### Financial invariant tests

Assert invariants such as:

- wallet balances and reservations remain internally consistent after every transition
- reservation + available balance never negative unless explicitly allowed
- one logical transfer creates at most one permanent debit event
- one nonce allocation maps to one logical blockchain intent

### Chaos tests

Inject failures at every critical boundary:

1. crash after operation claim
2. crash after reservation commit
3. crash after outbox creation
4. crash after external send before persistence
5. provider timeout
6. DB deadlock
7. network partition to provider
8. Kubernetes rolling restart under load

### Replay tests

- replay same webhook/callback many times
- replay same external trigger many times
- re-run reconciler on already-final effects
- restart pods repeatedly during blockchain dispatch

---

## 18. Trade-offs

### Strengths of this design

- strongest consistency model for financial operations
- safe crash recovery
- durable step-by-step resumability
- no global locks required
- clear auditability
- easy to reason about at stated scale

### Costs

- more tables and state machines
- more implementation complexity than simple job queue
- more operational discipline around reconciliation
- blockchain safety requires nonce management and chain-aware recovery

### Important conscious trade-off

This design chooses **correctness over immediacy**. On ambiguous external outcomes, the system pauses and reconciles rather than risking a duplicate charge or duplicate spend. In fintech, that is the right trade-off.

---

## 19. Final Recommendation

If I were implementing this in production, I would make the following explicit decisions:

1. Use **PostgreSQL as queue + state store**.
2. Implement a **persisted step-based workflow engine** per operation type.
3. Add **request, operation, step, and effect-level idempotency**.
4. Use **transactional outbox + relay + reconcile-first timeout handling** for all external side effects.
5. For blockchain operations, allocate and persist a **unique nonce per logical transfer** before broadcast.
6. Treat any ambiguous provider outcome as **UNKNOWN**, never as hard failure eligible for blind resend.
7. Use **lease-based claiming**, not long DB locks and not global locks.
8. Keep all irreversible side effects outside the main business transaction, but only after durable intent persistence.

That combination is what gives you logical exactly-once semantics strong enough for fintech-grade distributed operation processing.
