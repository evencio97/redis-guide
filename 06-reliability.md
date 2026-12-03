# Module 6 — Reliability & Error Handling

**Goal:** jobs that fail, retry, crash or run twice still produce the right result — and we find
out when they don't.

## 6.1 Assume at-least-once

From modules 4 and 5: a job can run **more than once** (stalled detection, failover, a retry
after a timeout that actually succeeded). ioredis adds one more path: after a reconnect it
re-sends commands that never got a reply (`autoResendUnfulfilledCommands`, on by default), so a
non-idempotent command (like claiming a job) that already ran on the server runs again. A job can
also be **lost** (instance restart without persistence, eviction). Reliability means designing
for both:

```mermaid
flowchart LR
  J[Job] --> T[Ran twice] --> I[Idempotent writes, 6.3]
  J --> N[Never ran] --> S[Source of truth in PostgreSQL<br/>+ didn't-run alert, 6.5]
```

## 6.2 Retries

The BullMQ example in module 4 §4.6 sets `attempts: 5` with exponential backoff of 10 s as the
queue default; delays grow as 2^(attempt-1) × delay: 10 s, 20 s, 40 s, 80 s. A custom queue
uses the same formula (module 4 §4.4).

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

## 6.3 Idempotency

A job is idempotent if running it twice leaves the same result as running it once.

| Technique | Example |
|-----------|---------|
| Upsert by natural key | `INSERT ... ON CONFLICT (external_id) DO UPDATE` instead of `INSERT` |
| Conditional state transitions | `UPDATE orders SET status='sent' WHERE id=$1 AND status='pending'` — 0 rows = already done |
| Idempotency key on external calls | Pass `Idempotency-Key: job-<id>` to APIs that support it |
| Dedup set with TTL | `MULTI` + `SADD yotpo-sync:done:2026-12-01 <id>` + `EXPIRE` → 0 means skip (an optimization, not a guarantee — Redis can lose it) |
| Deterministic job IDs | `product-123-2026-12-01` (BullMQ: `jobId`) — duplicates absorbed at enqueue |

Rule of thumb: **put the idempotency guarantee where the data is** (PostgreSQL constraint,
API idempotency key). Redis-side dedup reduces wasted work but can be lost.

## 6.4 Recovering failed jobs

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

## 6.5 Persistence and recovery: what survives what

Azure Cache for Redis tiers:

| Event | Basic (single VM, no replica, no SLA) | Standard (primary + replica) | Premium + persistence (RDB; AOF in preview) |
|-------|-------|----------|----------------------|
| Planned patching / node restart | **No replica to fail over to — expect an empty cache** | Failover; recent writes may be lost (async replication) | Same as Standard |
| Both nodes lost | All lost | All lost | Restored from the last RDB/AOF |

Azure Managed Redis: see module 7 §7.3.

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

## 6.6 Troubleshooting guide

| Symptom / error | Likely cause | Check |
|----------------|-------------|-------|
| `OOM command not allowed when used memory > 'maxmemory'` | Instance full, policy didn't/couldn't evict | `INFO memory`, biggest prefixes, retention settings |
| Jobs "disappear" | Eviction, restart (Basic tier), `removeOnComplete` too aggressive | `evicted_keys`, Azure Errors metric, job options |
| Same job processed twice | Stalled job (lease/lock not renewed), retry after timeout, two schedulers, a command re-sent after reconnect | Stall counts or worker logs "stalled", event loop lag, number of scheduler sources |
| Jobs stuck in `active` | Worker killed without a graceful shutdown, waiting for the reaper / stalled check | Graceful shutdown, reaper interval (BullMQ: `stalledInterval`) |
| Jobs stuck in `wait`, nothing processing | No workers connected, wrong queue name/prefix, Redis connection error | `CLIENT LIST` (BullMQ: `queue.getWorkers()`), connection logs |
| Worker loop dies with `MaxRetriesPerRequestError` | Blocking connection without `maxRetriesPerRequest: null` (module 4 §4.2) | Connection options |
| Errors after a quiet period (`ECONNRESET`) | Azure closed a connection idle for 10 minutes | Periodic `PING` under 10 min (module 4 §4.2) |
| `ERR max number of clients reached` | Connection leak (new client per request) | `INFO clients`, Azure Connected Clients |
| Timeouts / high latency for everyone | Slow commands, big keys, Server Load ~100% | `SLOWLOG GET`, `--bigkeys`, Azure Server Load |
| `MOVED`/`READONLY` errors during maintenance | Failover or cluster slot move in progress | `reconnectOnError` for `READONLY` (module 9 §9.5); Cluster client (`new Cluster(...)`) for `MOVED` |

## 6.7 Observability checklist

- [ ] Structured logs per job: queue, job id, attempt, duration, outcome, error.
- [ ] Queue depth (`wait`, `delayed`, `active`, `failed` counts) exported as metrics.
- [ ] Alert: failed count increasing; wait count not decreasing; **scheduled job didn't run**
      (the run-history query in 6.5).
- [ ] Alert: Redis Used Memory %, Server Load, Evicted Keys (module 3).
- [ ] Dashboard: job duration p50/p95 per queue — the early warning for lock TTL problems.
- [ ] A UI for humans to inspect, retry and clean jobs.

## Official references

- BullMQ: [Retrying failing jobs](https://docs.bullmq.io/guide/retrying-failing-jobs) · [Stop retrying jobs](https://docs.bullmq.io/patterns/stop-retrying-jobs) · [Stalled jobs](https://docs.bullmq.io/guide/workers/stalled-jobs) · [Going to production](https://docs.bullmq.io/guide/going-to-production)
- Azure: [High availability](https://learn.microsoft.com/azure/azure-cache-for-redis/cache-high-availability) · [Overview (tiers)](https://learn.microsoft.com/azure/azure-cache-for-redis/cache-overview) · [Managed Redis persistence](https://learn.microsoft.com/azure/redis/how-to-persistence)
- Redis: [Persistence](https://redis.io/docs/latest/operate/oss_and_stack/management/persistence/) · [Replication](https://redis.io/docs/latest/operate/oss_and_stack/management/replication/)

## Questions to bring back

1. Pick your most important job. Is it idempotent? Prove it by describing what happens if it
   runs twice concurrently.
2. Where would you look to learn that last night's job didn't run at all?
3. What's our written recovery plan if the Redis instance is emptied?
