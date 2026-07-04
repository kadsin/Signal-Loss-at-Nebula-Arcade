# Part 1

## Core Idea

**Longer than suggested — the core answer is the first two sections; the rest is supporting depth**

A CQRS wallet pipeline where one Postgres outbox commit anchors durability, Debezium/Kafka propagate events with per-player ordering, and an idempotent append-only ledger turns at-least-once delivery into effectively-exactly-once, no transaction silently lost, by construction.

---

## System Diagram

```mermaid
graph TD
    classDef gateway fill:#2e4053,color:#fff;
    classDef service fill:#2874a6,color:#fff;
    classDef database fill:#1e8449,color:#fff;
    classDef queue fill:#8e44ad,color:#fff;
    classDef cache fill:#cb4335,color:#fff;
    classDef worker fill:#d68910,color:#fff;
    classDef cdc fill:#17a589,color:#fff;

    Player([Game Client]) --> GW[API Gateway<br/>request-id injection + load shedding]:::gateway

    subgraph Services [Wallet Microservices]
        TX[Wallet TX Service<br/>debit / credit / purchase]:::service
        Bal[Balance Service<br/>reads + validation]:::service
    end

    GW -->|"POST /wallet/tx {idem_key}"| TX
    GW -->|GET /balance, /history| Bal

    TX --- IdemRedis[(Idempotency<br/>Redis)]:::cache
    TX -->|1. Validate funds + hold| Bal
    TX -->|"2. Hold + outbox event<br/>ONE Postgres tx"| WalletDB[(Wallet DB<br/>holds + outbox)]:::database

    Bal -->|Atomic check-and-decrement<br/>Lua script| BalRedis[(Balance Redis)]:::cache
    Bal -.->|Cache miss| Hyd

    subgraph Streaming [Event Streaming]
        CDC((Debezium CDC)):::cdc
        Kafka{Kafka · wallet.tx.pending<br/>key = player_id, 32 partitions}:::queue
    end

    WalletDB --> CDC
    CDC --> Kafka

    subgraph CoreSystem [Core Processing]
        Core[Ledger Worker<br/>consumer group]:::worker
        Ledger[(Ledger DB<br/>append-only, UNIQUE tx_id,<br/>time-partitioned)]:::database
        OLAP[(ClickHouse OLAP<br/>tx history / audit)]:::database
    end

    Kafka -->|Batch consume| Core
    Core -->|"Insert ledger rows,<br/>commit offset AFTER db tx"| Ledger
    Core -->|wallet.tx.failed| Kafka
    Kafka -->|Kafka engine sink| OLAP
    OLAP -->|History queries| Bal

    subgraph Reliability [Reliability & Recovery]
        Saga[Saga Worker<br/>compensation]:::worker
        Hyd[Hydrator<br/>snapshot + replay]:::service
        Snap[(Snapshot Store)]:::cache
        DLQ[(DLQ<br/>wallet.tx.dead)]:::queue
    end

    Kafka -->|Consume failed TX| Saga
    Saga -->|Release hold / refund| Bal
    Kafka -->|Continuous sync| Hyd
    Hyd --> Snap
    Hyd -.->|Warm cache| BalRedis
    Core -->|Poison after N retries| DLQ
```

### Kafka Partitioning

Kafka guarantees ordering only within a partition. Hashing by `player_id` gives **per-player total ordering** (a refund can never apply before its debit) and **single-writer semantics per wallet** (one worker owns a player's events at a time — no distributed locks needed). Cost: hot-partition skew for whale/bot players (mitigated by gateway rate limits) and a fixed partition count (repartitioning breaks ordering mid-flight and it needs downtime, so 32–64 partitions are provisioned up front). Keys are free at any player count: N players hash down onto 32 partitions.

### Scale Analysis

**Today (~1M tx/day ≈ 12 tx/s avg):** Single Postgres, one Debezium connector, one small Kafka cluster, single Redis instances. Keying by player_id is done from day one anyway.

**10x (~10M tx/day ≈ 116 tx/s avg):** Ledger table growth (3.6B rows/yr) demands time-partitioning. Hot-key: one whale/bot player's serialized partition becomes a latency outlier while the cluster idles. Need a down time on increasing partitions if it needs.

**How we'd know before it happened (Grafana / Prometheus):**

- `outbox_unpublished_rows` (gauge) — alert on sustained growth; the earliest signal of CDC falling behind
- Debezium `MilliSecondsBehindSource` — alert at > a few seconds sustained
- `kafka_consumergroup_lag` on the ledger worker group
- p99 histogram of `outbox.created_at → ledger.committed_at` with an SLO (< 5s)
- **Per-partition lag standard deviation** — the hot-key detector (mean fine + one partition lagging = whale/bot)
- Postgres: WAL generation rate, vacuum backlog, dead-tuple ratio on the outbox table
- Redis: ops/s vs. capacity, memory (idem keyspace = tx_rate × TTL), evictions
- DLQ depth > 0 — pages immediately (a DLQ'd tx is deducted player money invisible to the ledger)

**Escalation path (10–20k tx/s, ~100M/day):** shard the Wallet DB by player_id with one Debezium connector per shard; Redis Cluster; 32–64 partitions provisioned ahead of need. The core pattern (outbox → Kafka → idempotent ledger) is unchanged, because per-player ordering and tx_id idempotency are shard-stable invariants.

---

### Trade-offs Accepted

1. **Postgres is on the synchronous path** (the outbox commit). This is deliberate: zero-loss durability in exchange for write latency and DB load. A Redis-first write-behind design is faster but has unclosable dual-write loss windows.
2. **Confirmation is asynchronous** (`202 Accepted`, then CDC + worker latency to final). Fine for a game economy; stated explicitly so product isn't surprised.
3. **Residual soft spot:** the Redis hold and the outbox commit are still two steps. A crash between them orphans a hold. Mitigation: TTL on holds + a sweeper that expires holds with no matching outbox row. CB#1-before-any-mutation ordering shrinks this window but doesn't eliminate it.
4. **Hydrator correctness is load-bearing.** Snapshot + replay must be provably correct or cache misses reconstruct wrong balances; it needs its own tests and a reconciliation job (compare Redis balance vs. `SUM(ledger)` per player, alert on drift) as a safety net.
5. **Kafka retention is a hidden countdown** during a long Ledger DB outage. Retention is sized to survive the worst credible outage (e.g. 7 days), and lag alerts fire long before it matters.

---

# To see more details:

## Main Sequence — Happy Path + Edge Cases

```mermaid
sequenceDiagram
    actor c as Game Client
    participant gw as Gateway
    participant tx as TX Service
    participant ir as Idem Redis
    participant bal as Balance Service
    participant br as Balance Redis
    participant hyd as Hydrator
    participant db as Wallet DB (outbox)
    participant k as Kafka (via Debezium)
    participant cw as Ledger Worker
    participant ldb as Ledger DB
    participant saga as Saga Worker
    participant dlq as DLQ

    c->>gw: POST /wallet/tx {idem_key, player_id, -50}
    gw->>tx: forward + request_id

    tx->>ir: SETNX idem_key = PENDING
    break Key already exists (client retry / double-tap)
        ir-->>tx: existing status + tx_id
        tx-->>c: same tx_id + current status (no double spend)
    end

    tx->>bal: validate + hold(player, 50)

    break Balance cache miss
        bal->>hyd: repopulate(player) [singleflight per player]
        hyd->>hyd: load snapshot + replay Kafka from snapshot offset
        hyd->>br: SET reconstructed balance
        Note right of hyd: Balance rebuilt from the event log,<br/>never from a possibly-lagging ledger read
        hyd-->>bal: resume
    end

    bal->>br: atomic check-and-decrement (Lua)

    break Insufficient funds
        bal-->>tx: rejected
        tx->>ir: mark idem_key = REJECTED
        tx-->>c: Not ok (rejection still emitted for audit)
    end

    tx->>db: BEGIN, INSERT hold, INSERT outbox event, COMMIT
    Note over db: THE durability point.<br/>After this commit the tx cannot be lost by any crash.

    break TX Service crashes right after commit
        Note over db,k: No loss — Debezium publishes the committed row anyway.<br/>Client retry hits idem_key → gets status.
    end

    tx-->>c: 202 Accepted [tx_id]

    db->>k: Debezium streams wallet.tx.pending (key = player_id)

    break Kafka / Debezium down
        Note over db,k: Events accumulate in the outbox table.<br/>Nothing lost — publish resumes on recovery.<br/>Monitor: outbox_unpublished_rows
    end

    k->>cw: batch of wallet.tx.pending
    cw->>ldb: BEGIN, INSERT ledger rows (UNIQUE tx_id, ON CONFLICT skip), COMMIT
    cw->>k: commit offset AFTER db commit

    break Worker crashes MID-BATCH (offset not committed)
        k->>cw: redelivery of whole batch to another worker
        cw->>ldb: duplicate tx_id → ON CONFLICT DO NOTHING
        Note right of ldb: At-least-once delivery + idempotent apply<br/>= effectively exactly-once
    end

    break Business rule rejects (blocked account, fraud flag)
        cw->>k: publish wallet.tx.failed
        k->>saga: consume failed TX
        saga->>bal: release hold / refund +50 (idempotent, keyed by tx_id)
        saga->>ir: mark idem_key = FAILED
        saga->>k: commit offset
    end

    break Poison message (bad schema / repeated DB error)
        cw->>cw: N retries with exponential backoff
        cw->>dlq: publish to wallet.tx.dead + page on-call
        cw->>k: commit offset (don't block the partition)
    end

    cw->>ir: mark idem_key = SUCCESS
```

### Idempotency — three layers

1. **Edge:** `idem_key` in Redis with a PENDING/SUCCESS/FAILED lifecycle — client retries return status instead of re-executing.
2. **Consumer:** `UNIQUE tx_id` on the ledger insert — Kafka's at-least-once redelivery becomes a no-op.
3. **Saga:** compensations keyed by `tx_id` — a crashed-and-restarted Saga worker cannot double-refund.

---

## Circuit Breaker Mechanism

**Principle: synchronous edges get circuit breakers; asynchronous edges get durability + lag monitoring.** Everything behind the outbox commit (Debezium, Kafka, ledger worker, ClickHouse) deliberately has **no** breaker — Kafka's durability is the buffer, consumer lag is the signal, and offset-after-commit discipline is the protection. A breaker that skipped unprocessed messages would violate the no-loss guarantee.

Four breakers, all on synchronous edges:

| #   | Edge                            | Open condition                        | Behavior when open                                                        |
| --- | ------------------------------- | ------------------------------------- | ------------------------------------------------------------------------- |
| 1   | TX Service → Wallet DB          | Commit latency / error rate threshold | Fail fast `503 Retry-After`; checked **first**, before any Redis mutation |
| 2   | Balance Service → Balance Redis | Redis errors / timeouts               | Fail closed for debits; optionally allow credits (can't overdraw)         |
| 3   | Balance Service → Hydrator      | Rebuild latency / error rate          | Reject cold-cache players only; singleflight coalescing when closed       |
| 4   | Saga Worker → Balance Service   | Downstream errors                     | Pause consumption (backpressure); lag accumulates safely in Kafka         |

```mermaid
sequenceDiagram
    actor c as Game Client
    participant tx as TX Service
    participant cb1 as CB#1 (Wallet DB)
    participant ir as Idem Redis
    participant bal as Balance Service
    participant cb2 as CB#2 (Balance Redis)
    participant cb3 as CB#3 (Hydrator)
    participant db as Wallet DB
    participant saga as Saga Worker
    participant cb4 as CB#4 (Balance Svc)
    participant k as Kafka

    c->>tx: POST /wallet/tx {idem_key, -50}

    tx->>cb1: state?
    Note right of cb1: Checked FIRST — if we can't durably commit,<br/>touch nothing. Prevents orphaned holds.

    break CB#1 OPEN — Wallet DB unhealthy
        cb1-->>tx: OPEN
        tx-->>c: 503 Retry-After (nothing mutated<br/>retry safe by construction via idem_key)
    end

    tx->>ir: SETNX idem_key = PENDING
    tx->>bal: validate + hold(player, 50)
    bal->>cb2: state?

    break CB#2 OPEN — Balance Redis down
        cb2-->>bal: OPEN
        bal-->>tx: unavailable (debits blocked<br/>credits pass per degradation policy)
        tx->>ir: DEL idem_key (roll back reservation,<br/>otherwise retry sees "already pending" forever)
        tx-->>c: 503 Retry-After
    end

    bal->>cb3: cache miss → state?

    break CB#3 OPEN — Hydrator overwhelmed (miss stampede)
        cb3-->>bal: OPEN
        bal-->>tx: unavailable (cold players only<br/>warm-cache players unaffected)
        tx->>ir: DEL idem_key
        tx-->>c: 503 Retry-After
        Note right of cb3: When CLOSED: singleflight per player_id —<br/>one rebuild, N waiters. Stampede → one rebuild.
    end

    tx->>db: outbox commit (CB#1 half-open probes<br/>route a trickle of real requests to test recovery)
    tx-->>c: 202 Accepted

    Note over saga,k: — Async side: breaker as backpressure valve —
    k->>saga: wallet.tx.failed
    saga->>cb4: state?

    break CB#4 OPEN — Balance Service struggling
        cb4-->>saga: OPEN
        saga->>k: pause consumption (no offset commit)
        Note right of saga: Lag accumulates in Kafka — a durable buffer,<br/>not a loss. Resume on half-open success.
    end

    saga->>bal: refund +50 (idempotent by tx_id)
    saga->>k: commit offset
```

Two ordering details that matter: **CB#1 is checked before any mutation**, so an open breaker means the request touched nothing (no orphaned hold in Redis with no outbox record). And **every open-breaker rejection deletes the PENDING idem_key**, otherwise the client's legitimate retry is answered "already pending" forever.

---

## Failure Matrix

| Failure                                    | Effect                  | Data loss?               | Recovery                                                     |
| ------------------------------------------ | ----------------------- | ------------------------ | ------------------------------------------------------------ |
| TX Service crash before outbox commit      | Request fails           | No (nothing durable yet) | Client retries with same idem_key                            |
| TX Service crash after outbox commit       | Client gets no response | No                       | Debezium publishes anyway; retry returns status via idem_key |
| Kafka / Debezium outage                    | Confirmation lag grows  | No                       | Events buffer in outbox table; drain on recovery             |
| Ledger worker crash mid-batch              | Batch redelivered       | No                       | `ON CONFLICT` skips already-applied rows                     |
| Ledger DB outage                           | Consumer lag grows      | No                       | Kafka buffers (watch retention vs. outage length)            |
| Balance Redis loss / restart               | Cold cache              | No                       | Hydrator rebuilds from snapshot + Kafka replay               |
| Business rejection (blocked account)       | Hold must be reverted   | No                       | Saga worker issues idempotent compensation                   |
| Poison message                             | One tx stuck            | No, but **held money**   | DLQ + page; runbook drains manually                          |
| Crash between Redis hold and outbox commit | Orphaned hold           | Residual risk            | TTL-based hold-expiry sweeper (see Trade-offs)               |

---

## Note

The core of this design comes from an event-driven in-game wallet system I built previously, synchronous DB writes on the transaction path pushed p99 to ~5s under load, which is what drove me to the outbox/CDC approach. For this assessment I used AI as a sparring partner: rendering my architecture in Mermaid, stress-testing it against the failure scenarios (crash mid-batch, message loss, 10x/100x scale), and pressure-testing components I'd have otherwise taken for granted, the holds/ledger separation and circuit-breaker placement were refined through that back-and-forth. **All final design decisions and trade-offs are mine to defend**.
