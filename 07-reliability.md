# Module 7 — Reliability & Error Handling

**Goal:** jobs that fail, retry, crash or run twice still produce the right result — and we find
out when they don't.

## 7.1 Assume at-least-once

From [modules 5](05-job-queues-and-scheduling.md) and [6](06-concurrency-and-locks.md): a job can run **more than once** (stalled detection, failover, a retry
after a timeout that actually succeeded). ioredis adds one more path: after a reconnect it
re-sends commands that never got a reply (`autoResendUnfulfilledCommands`, on by default), so a
non-idempotent command (like claiming a job) that already ran on the server runs again. A job can
also be **lost** (instance restart without persistence, eviction). Reliability means designing
for both:

```mermaid
flowchart LR
  J[Job] --> T[Ran twice] --> I[Idempotent writes, 7.3]
  J --> N[Never ran] --> S[Source of truth in PostgreSQL<br/>+ didn't-run alert, 7.5]
```

## 7.2 Retries

The BullMQ example in [section 5.6](05-job-queues-and-scheduling.md#56-bullmq-producers-and-consumers) sets `attempts: 5` with exponential backoff of 10 s as the
queue default; delays grow as 2^(attempt-1) × delay: 10 s, 20 s, 40 s, 80 s. A custom queue
uses the same formula ([section 5.4](05-job-queues-and-scheduling.md#54-running-a-custom-queue-the-remaining-pieces)).

```mermaid
flowchart TB
  E[Job throws] --> C{Error type}
  C -- "timeout, 429, 5xx, reset" --> A{Attempts left?}
  A -- yes --> B[delayed: backoff 10 s, 20 s, 40 s, 80 s] --> W[(wait)]
  A -- no --> F[(failed)]
  C -- "400, validation, not found" --> U[Fail now, no retry] --> F
  F --> AL[Alert, fix, retry]
```

- **Classify errors** as above. A permanent error should skip the remaining attempts: in a custom
  queue, move the job straight to the dead list; in BullMQ, throw `UnrecoverableError`:

  ```ts
  import { UnrecoverableError } from "bullmq"
  if (res.status === 404) throw new UnrecoverableError(`product ${id} not found`)
  ```

- **Respect `Retry-After`** on 429s; use a worker `limiter` to stay under API quotas instead of
  retrying into them.
- **Add jitter** when many jobs fail together (an API outage) so retries don't all land at the same
  second.
- **Cap total time.** 5 attempts with exponential backoff should finish within the window that
  still matters (e.g. before business hours).

## 7.3 Idempotency

A job or command is **idempotent** if running it twice leaves the same state as running it once.
This matters both when a job is retried/stalled and when ioredis resends an unfulfilled command
after a reconnect ([section 7.1](#71-assume-at-least-once)).

### Idempotent vs. non-idempotent Redis operations

| Naturally idempotent (safe to replay) | Not idempotent (duplicates or double-counts on replay) |
|---|---|
| `SET key val EX 3600` (overwrites with the same value) | `INCR` / `INCRBY` / `HINCRBY` / `ZINCRBY` (counts twice) |
| `HSET key field val` (sets exact field value) | `LPUSH` / `RPUSH` (pushes the same item twice) |
| `SADD key member` (duplicates ignored) | `XADD stream * ...` (appends a duplicate entry; `IDMP` needs Redis 8.6+) |
| `ZADD key score member` (updates existing score) | `APPEND` (appends the same bytes twice) |
| `DEL` / `UNLINK` / `SREM` / `ZREM` | `LPOP` / `RPOP` (pops a second item) |

Whenever possible, model Redis state with **idempotent commands** — e.g., track unique synced
product IDs in a `Set` (`SADD` + `SCARD`) instead of incrementing a counter (`INCR`), or store
the latest status with `HSET` instead of appending to a `List`.

### Redis idempotency patterns in TypeScript

**1. Deduplicate at enqueue (deterministic `jobId`)** — absorbs duplicate triggers before a
worker ever runs:

```ts
// BullMQ: identical jobId is ignored while the job still exists in Redis (no ":" or pure integers)
await productsQueue.add("sync-product", { productId: 123 }, { jobId: "product-123-2026-12-01" })
```

**2. Deduplicate an event before processing (`SET NX EX`)** — fast guard on the shared instance
(always with a TTL so keys don't leak RAM):

```ts
// Returns "OK" only on the first attempt; null if already claimed/processed
const firstTime = await redis.set(`yotpo-sync:done:${eventId}`, "1", "EX", 2 * 24 * 3600, "NX")
if (firstTime !== "OK") return // already handled
await processEvent(eventId)
```

*(If `processEvent` throws before finishing, delete the key only if you want retries to run it again
— or write the `done` key after the work succeeds, paired with a lock or downstream constraint.)*

**3. Make a non-idempotent Redis write idempotent (atomic Lua)** — e.g. increment a daily
counter at most once per `eventId` (works on Redis 6.0):

```ts
const COUNT_ONCE = `
if redis.call("SADD", KEYS[1], ARGV[1]) == 0 then return 0 end
redis.call("EXPIRE", KEYS[1], tonumber(ARGV[2]))
local count = redis.call("INCR", KEYS[2])
redis.call("EXPIRE", KEYS[2], tonumber(ARGV[3]))
return count`

// KEYS[1] and KEYS[2] share a {hash-tag} for Redis Cluster / Azure Managed Redis compatibility
const count = await redis.eval(
  COUNT_ONCE,
  2,
  "{yotpo-sync}:seen:2026-12-01",
  "{yotpo-sync}:stats:synced:2026-12-01",
  eventId,
  String(2 * 24 * 3600),  // seen set TTL: 2 days
  String(30 * 24 * 3600), // daily counter TTL: 30 days
)
```

### Where Redis alone is not enough

Redis-side deduplication is a **fast optimization, not a durable guarantee** — keys disappear on
TTL expiry, failover, eviction, or a Basic-tier restart. **Put the final idempotency guarantee
where the data lives:**

- **PostgreSQL:** upsert by natural key (`INSERT ... ON CONFLICT (external_id) DO UPDATE`) or
  conditional updates (`UPDATE orders SET status = 'sent' WHERE id = $1 AND status = 'pending'`).
- **External APIs:** pass a deterministic `Idempotency-Key: job-<id>` header when supported.

## 7.4 Recovering failed jobs

- Failed jobs land in the dead-letter list (custom queue) or the `failed` set (BullMQ, with the
  error and stack trace, kept per `removeOnFail`). **Alert on it**; don't just let it grow. Store
  the last error on the job hash in a custom queue, or the dead list tells you nothing.
- Retry after a fix: in a custom queue, a Lua script that moves IDs from `dead` back to `wait`
  and resets `attempts`. In BullMQ:

  ```ts
  await queue.retryJobs({ state: "failed" }) // server-side, in batches; no job data loaded into Node
  ```

- For long jobs, **checkpoint progress** so a retry resumes:

  ```ts
  for await (const page of fetchPages(await loadCursor(runId))) {
    await db.transaction(async (tx) => {
      await upsertPage(tx, page)
      await saveCursor(tx, runId, page.next) // same transaction: a retry never replays a page
    })
  }
  ```

- For anything that matters, keep **run history in PostgreSQL** (started/finished/status/counts).
  Redis job records are temporary by design.

## 7.5 Persistence and recovery: what survives what

Azure Cache for Redis tiers:

| Event | Basic (single VM, no replica, no SLA) | Standard (primary + replica) | Premium + persistence (RDB; AOF in preview) |
|-------|-------|----------|----------------------|
| Planned patching / node restart | **No replica to fail over to — expect an empty cache** | Failover; recent writes may be lost (async replication) | Same as Standard |
| Both nodes lost | All lost | All lost | Restored from the last RDB/AOF |

Azure Managed Redis: see [section 8.3](08-architecture-decisions.md#83-shared-vs-dedicated-instances).

**Make recovery the normal path** instead of a per-app runbook:

```mermaid
flowchart LR
  B[App boot] -- "tick claim or upsertJobScheduler" --> T[Scheduler tick]
  T --> Q[Query PostgreSQL:<br/>changed since last successful run]
  Q --> J[Enqueue jobs] --> W[Workers] --> H[(run_history)]
  H -. last success .-> Q
  H --> M{No success in 26 h?} -- yes --> AL[Alert]
```

An emptied Redis then costs one tick of delay, not lost work.

## 7.6 Troubleshooting guide

| Symptom / error | Likely cause | Check |
|----------------|-------------|-------|
| `OOM command not allowed when used memory > 'maxmemory'` | Instance full, policy didn't/couldn't evict | `INFO memory`, biggest prefixes, retention settings |
| Jobs "disappear" | Eviction, restart (Basic tier), `removeOnComplete` too aggressive | `evicted_keys`, Azure Errors metric, job options |
| Same job processed twice | Stalled job (lease/lock not renewed), retry after timeout, two schedulers, a command re-sent after reconnect | Stall counts or worker logs "stalled", event loop lag, number of scheduler sources |
| Jobs stuck in `active` | Worker killed without a graceful shutdown, waiting for the reaper / stalled check | Graceful shutdown, reaper interval (BullMQ: `stalledInterval`) |
| Jobs stuck in `wait`, nothing processing | No workers connected, wrong queue name/prefix, Redis connection error | `CLIENT LIST` (BullMQ: `queue.getWorkers()`), connection logs |
| Worker loop dies with `MaxRetriesPerRequestError` | Blocking connection without `maxRetriesPerRequest: null` ([section 5.2](05-job-queues-and-scheduling.md#52-ioredis-client-setup-for-queues)) | Connection options |
| Errors after a quiet period (`ECONNRESET`) | Azure closed a connection idle for 10 minutes | Periodic `PING` under 10 min ([section 5.2](05-job-queues-and-scheduling.md#52-ioredis-client-setup-for-queues)) |
| `ERR max number of clients reached` | Connection leak (new client per request) | `INFO clients`, Azure Connected Clients |
| Timeouts / high latency for everyone | Slow commands, big keys, Server Load ~100% | `SLOWLOG GET`, `--bigkeys`, Azure Server Load |
| `MOVED`/`READONLY` errors during maintenance | Failover or cluster slot move in progress | `reconnectOnError` for `READONLY` ([section 3.5](03-ioredis-client.md#35-reconnection-the-offline-queue-and-retries)); Cluster client (`new Cluster(...)`) for `MOVED` |

## 7.7 Observability checklist

- [ ] Structured logs per job: queue, job id, attempt, duration, outcome, error.
- [ ] Queue depth (`wait`, `delayed`, `active`, `failed` counts) exported as metrics.
- [ ] Alert: failed count increasing; wait count not decreasing; **scheduled job didn't run**
      (the run-history query in [section 7.5](#75-persistence-and-recovery-what-survives-what)).
- [ ] Alert: Redis Used Memory %, Server Load, Evicted Keys ([module 4](04-memory-and-performance.md)).
- [ ] Dashboard: job duration p50/p95 per queue — the early warning for lock TTL problems.
- [ ] A UI for humans to inspect, retry and clean jobs.

## Official references

- BullMQ: [Retrying failing jobs](https://docs.bullmq.io/guide/retrying-failing-jobs) · [Stop retrying jobs](https://docs.bullmq.io/patterns/stop-retrying-jobs) · [Stalled jobs](https://docs.bullmq.io/guide/workers/stalled-jobs) · [Going to production](https://docs.bullmq.io/guide/going-to-production)
- Azure: [High availability](https://learn.microsoft.com/azure/azure-cache-for-redis/cache-high-availability) · [Overview (tiers)](https://learn.microsoft.com/azure/azure-cache-for-redis/cache-overview) · [Managed Redis persistence](https://learn.microsoft.com/azure/redis/how-to-persistence)
- Redis: [Persistence](https://redis.io/docs/latest/operate/oss_and_stack/management/persistence/) · [Replication](https://redis.io/docs/latest/operate/oss_and_stack/management/replication/)
