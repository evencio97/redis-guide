# Module 7 — Architecture: Redis vs PostgreSQL vs Azure Service Bus

**Goal:** pick the right home for each piece of data and each workload, and argue the choice
with numbers instead of habit.

## 7.1 Redis vs PostgreSQL

|  | Redis | PostgreSQL |
|--|-------|-----------|
| Storage | RAM (disk only for recovery) | Disk, hot data cached in RAM |
| Latency | Lower: every read is served from memory | Higher, but fast for indexed lookups on cached pages |
| Capacity for us | ~600 MB shared by all apps (module 3) | Tens/hundreds of GB, cheap per GB |
| Durability | Weak–medium (depends on tier/persistence) | Strong (committed = durable) |
| Querying | By key only; you build indexes by hand | SQL, indexes, joins, aggregations |
| Expiry | Built-in TTL | Needs a cleanup job |
| Atomic counters / sets / sorted sets | Native, very fast | Possible, more contention under load |
| Best at | Hot, small, short-lived, reconstructible data; coordination | System of record, anything queried or audited |

### Where Redis is the better choice

**1. Rate limiting an external API** — thousands of increments per second, data useless after a
minute.

```ts
const key = `yotpo-sync:ratelimit:${Math.floor(Date.now() / 60_000)}`
// INCR and EXPIRE in one transaction: a crash between two separate calls would leave a key
// without TTL (module 2 §2.5). EXPIRE NX would avoid re-arming the TTL, but needs Redis 7.0.
const res = await redis.multi().incr(key).expire(key, 120).exec()
for (const [err] of res ?? []) if (err) throw err // never let an OOM/error silently turn into count 0
const count = Number(res?.[0]?.[1])
if (count > 600) throw new Error("rate limit reached")
```

In PostgreSQL this is a hot row updated thousands of times a second (row lock contention, dead
tuples, vacuum) for data you delete a minute later.

**2. Caching an expensive API response** — read 1,000× more than written, fine to lose.

```ts
const cached = await redis.get(`yotpo-sync:reviews:${productId}`)
if (cached) return JSON.parse(cached)
const fresh = await yotpo.getReviews(productId)
await redis.set(`yotpo-sync:reviews:${productId}`, JSON.stringify(pick(fresh)), "EX", 900)
```

**3. Short-lived coordination** — "is anyone running the full sync right now?" (`SET NX PX`),
"which IDs did this run already process?" (`SADD` with TTL), "what's due next?" (`ZADD` with
time scores).

**4. Real-time rankings / sliding windows** — top-N with `ZINCRBY` / `ZREVRANGE` in O(log N).

### Where PostgreSQL is the better choice

**1. Thousands of Yotpo products that we query, join or report on** — this is a table.

```sql
CREATE TABLE yotpo_product (
  external_id  text PRIMARY KEY,
  store_id     text NOT NULL,
  data         jsonb NOT NULL,
  synced_at    timestamptz NOT NULL,
  sync_status  text NOT NULL
);
CREATE INDEX ON yotpo_product (store_id, sync_status);
-- "which products failed for store X since yesterday?" — impossible to ask Redis efficiently
```

100k products at 4 KB each took **397 MB** of Redis (two-thirds of what we can plan with on the
shared instance, module 3) vs a trivial table.
If hot reads need to be faster, cache the *hot subset* in Redis with a TTL on top.

**2. Anything that must not be lost** — sync history, cursors/checkpoints you can't recompute,
audit logs, or anything a customer or finance depends on.

**3. Large or growing datasets** — RAM costs far more per GB than disk.

**4. Data needing integrity** — unique constraints, foreign keys and transactions across tables.

### PostgreSQL can do some "Redis jobs" too

| Need | PostgreSQL way | When it's enough |
|------|---------------|-----------------|
| Lock | `pg_try_advisory_lock(key)` (module 5 §5.4 C) | The lock protects PostgreSQL data |
| Queue | `SELECT ... FOR UPDATE SKIP LOCKED` — documented for "queue-like tables" (and *only* those: it gives an inconsistent view by design) | Moderate job rates; you want to enqueue in the same transaction as the data change (avoiding the "saved, but enqueue failed" gap) and stay off the shared Redis |
| Queue, keeping the BullMQ API | BullMQ v6's optional PostgreSQL backend (PostgreSQL 13+, 14+ recommended) | BullMQ's docs say throughput is often ~1.5–2× lower than Redis, which stays the default |
| Cache | Materialized view / `UNLOGGED` table (not WAL-logged: truncated after a crash, not replicated) | Moderate read rate, reconstructible data |

## 7.2 Redis queue vs Azure Service Bus

The Redis column describes BullMQ (module 4 §4.5). A custom queue has only the features we build
into it (module 4 §4.10).

|  | Redis + BullMQ | Azure Service Bus |
|--|----------------|-------------------|
| Durability | Depends on Redis tier/persistence; async replication | Managed, durable broker |
| Delivery | Jobs can be reprocessed (stalled-job recovery) | Peek-lock is "at-least once" (lock 1 min default, renewable) |
| Dead-letter queue | `failed` set (you build alerting/replay) | Built-in DLQ; message moves there after `MaxDeliveryCount` (default 10); never auto-cleaned |
| Ordering | FIFO for waiting jobs; retries break order | **Sessions** (Standard/Premium): FIFO per session id, e.g. per store |
| Duplicate detection | `jobId` while the job exists; deduplication option | Built-in on `MessageId` (Standard/Premium), window default 10 min, up to 7 days |
| Delayed / scheduled | Delayed jobs + Job Schedulers (cron) | Scheduled messages (cancelable); **no recurring schedule** (needs a Functions timer or similar) |
| Retries & backoff | Rich per-job config | Redelivery up to `MaxDeliveryCount`; you implement backoff yourself |
| Rate limiting, priorities, progress | Built in | Not built in |
| Pub/sub fan-out | Limited | Topics + subscriptions with filters |
| Message size | Job data lives in Redis RAM — keep it small | 256 KB Standard; Premium 1 MB default, up to 100 MB over AMQP |
| Memory pressure on shared Redis | Yes | None |
| Cost | Part of the Redis instance we already pay for | Per-tier pricing; check the calculator |
| Local dev | `docker run redis` | Emulator or a dev namespace |

### Rules of thumb

- **A Redis queue (BullMQ recommended)** fits workloads with many small internal jobs, rich
  retry/rate-limit/priority needs, cron schedules, low latency, and the team's existing Redis skills
  — *provided* the Redis instance is reliable (Standard+), properly sized, and configured with
  `noeviction`.
- **Service Bus** fits workloads with messages that **must not be lost** (orders, financial events),
  strict per-entity ordering (sessions), integration between different teams/services/languages,
  built-in DLQ and duplicate detection, or when the shared Redis is already at its limit.
- A common hybrid: durable inbound events on Service Bus, internal fan-out on BullMQ. Or an Azure
  Functions timer → Service Bus for scheduling without Redis at all.

  ```mermaid
  flowchart LR
    WH[Partner webhook] --> SB[(Service Bus<br/>sessions, DLQ)]
    SB --> C[Consumer] --> Q[(BullMQ queue)]
    Q --> W[Workers, rate-limited] --> API[External API]
  ```

## 7.3 Shared vs dedicated instances

```mermaid
flowchart LR
  subgraph Today
    A[All apps] --> S[(Shared 1 GB<br/>volatile-lru)]
  end
  subgraph Target
    QA[Queues and locks] --> QI[(Queue instance<br/>noeviction)]
    CA[Caches] --> CI[(Cache instance<br/>allkeys-lru)]
  end
```

| | One shared 1 GB | Split: queue instance + cache instance | Dedicated per critical app |
|--|----------------|---------------------------------------|---------------------------|
| Cost | Lowest | +1 small instance | Highest |
| Eviction policy | One compromise policy | `noeviction` for queues, `allkeys-lru` for cache | Tailored |
| Noisy neighbor | All apps affect all apps | Cache spikes can't break queues | Isolated |
| Blast radius | Everything at once | Halved | Per app |
| Operational effort | Low | Low | Higher |

**Recommendation path:**

1. **Now:** key prefixes, TTLs on every cache key, job retention, memory and connection budgets per
   team/prefix, alerts (modules 2–3), and coordinate across all teams on whether to switch to
   `noeviction` (requires fail-open cache writes everywhere) or accept lock eviction until the split
   (module 3 §3.3). Costs nothing.
2. **Next:** split into a **queue/lock instance (`noeviction`)** and a **cache instance
   (`allkeys-lru`)**. This is the fix for the eviction conflict itself, not only a capacity step —
   don't wait for Used Memory > 75% or an incident.
3. **Critical, high-volume or must-not-lose workloads:** dedicated instance, PostgreSQL-backed
   queue, or Service Bus.
4. **New instances must be Azure Managed Redis.** Since October 1, 2026, existing customers
   can't create new Azure Cache for Redis instances, and the service retires on
   **September 30, 2028** (README platform note).

### What changes on Azure Managed Redis

| Topic | Azure Cache for Redis (today) | Azure Managed Redis |
|-------|------------------------------|--------------------|
| Redis version | 6.0 per Microsoft docs (to confirm on ours; below BullMQ's recommended 6.2) | 7.4 |
| Topology | Single shard unless Premium clustering | **Clustered on every SKU by default** (OSS cluster policy → multi-key commands must hit one hash slot; Enterprise cluster hides sharding behind a proxy). **Non-clustered** mode is available for ≤ 25 GB (chosen at creation) — a small dedicated queue instance doesn't *have* to run clustered, though hash tags remain good future-proofing |
| Queue impact | Works with any key names | Under OSS cluster policy, every key used together in a Lua script or `MULTI` needs one hash tag, e.g. `{yotpo-sync}` (BullMQ: `prefix: "{yotpo-sync}"`), and the client must support cluster mode; TLS runs on port 10000 |
| Eviction & reserved memory | `volatile-lru`; `maxmemory-reserved` / `maxfragmentationmemory-reserved` (10% each) | `volatile-lru`; `NoEviction` can be set (needed for a queue instance). AMR manages memory internally and does not expose `maxmemory-reserved` |
| Smallest size | ours: 1 GB, shared | 0.5 GB (Balanced B0) — a dedicated queue instance can be small |
| HA / persistence | Standard: replica; Premium: RDB (AOF preview) | HA on by default (can't be turned off later); RDB **or** AOF (**persistence requires HA to be enabled**) |

### Cost thinking

Compare against what an incident costs: a 1 GB → 2.5 GB upgrade or a second small instance is
usually much cheaper than one night of failed syncs plus the engineering time to recover them.
Use the [Azure pricing calculator](https://azure.microsoft.com/pricing/calculator/) with the
current Azure Managed Redis SKUs and our region before proposing numbers to the client.

## 7.4 Decision guide

```mermaid
flowchart TB
  S[New data or workload] --> L{Would losing it<br/>lose business data?}
  L -- yes --> Q{Is it a message/event<br/>between services?}
  Q -- yes --> SB[Azure Service Bus]
  Q -- no --> PG[PostgreSQL]
  L -- no --> Q2{Queried by anything<br/>other than its key?}
  Q2 -- yes --> PG
  Q2 -- no --> Z{Small, hot, short-lived,<br/>or coordination?}
  Z -- yes --> M{Fits our memory budget?<br/>MEMORY USAGE × count}
  M -- yes --> R[Redis with TTL + app prefix]
  M -- no --> PG2[PostgreSQL, cache hot subset in Redis]
  Z -- no --> PG
```

## 7.5 Writing the recommendation

When proposing an architecture change to the client, use this structure (one page):

1. **Problem** — observed facts: memory %, incidents, job failures, numbers.
2. **Options** — 2–3 alternatives, including "do nothing".
3. **Trade-offs** — reliability, cost, complexity, migration effort, for each.
4. **Recommendation** — and the measurable signal that would make us revisit it.

## Official references

- PostgreSQL: [Advisory locks](https://www.postgresql.org/docs/current/explicit-locking.html#ADVISORY-LOCKS) · [`FOR UPDATE SKIP LOCKED`](https://www.postgresql.org/docs/current/sql-select.html#SQL-FOR-UPDATE-SHARE) · [`UNLOGGED` tables](https://www.postgresql.org/docs/current/sql-createtable.html)
- BullMQ: [PostgreSQL backend](https://docs.bullmq.io/guide/postgresql) · [Redis Cluster](https://docs.bullmq.io/patterns/redis-cluster)
- Service Bus: [Sessions](https://learn.microsoft.com/azure/service-bus-messaging/message-sessions) · [Dead-letter queues](https://learn.microsoft.com/azure/service-bus-messaging/service-bus-dead-letter-queues) · [Duplicate detection](https://learn.microsoft.com/azure/service-bus-messaging/duplicate-detection) · [Scheduled messages](https://learn.microsoft.com/azure/service-bus-messaging/message-sequencing) · [Locks & settlement](https://learn.microsoft.com/azure/service-bus-messaging/message-transfers-locks-settlement) · [Quotas](https://learn.microsoft.com/azure/service-bus-messaging/service-bus-quotas)
- Azure Redis: [Retirement FAQ](https://learn.microsoft.com/azure/azure-cache-for-redis/retirement-faq) · [Managed Redis overview](https://learn.microsoft.com/azure/redis/overview) · [Architecture](https://learn.microsoft.com/azure/redis/architecture) · [Persistence](https://learn.microsoft.com/azure/redis/how-to-persistence)

## Questions to bring back

1. Classify each kind of data your app keeps in Redis: cache / coordination / queue / *should be
   in PostgreSQL*.
2. Which of our queues carry messages that must never be lost?
3. Draft the one-page recommendation for our shared instance using 7.5.
