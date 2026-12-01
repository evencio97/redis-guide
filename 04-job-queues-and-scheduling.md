# Module 4 — Job Queues & Scheduling

**Goal:** understand how a Redis-backed queue works inside, so you can reason about job
lifecycle, sequential vs parallel processing, nightly schedules and what can go wrong.

Examples use **BullMQ v6** (current major since July 2026). If an app uses Bull (legacy), BullMQ
v5 or a custom queue, the mechanics are the same.

> **Version check.** BullMQ's docs state it is fully compliant with **Redis 6.2.0 or newer**
> (it warns below 6.2 and refuses below 5.0). Azure Cache for Redis Basic/Standard/Premium run
> **Redis 6.0** — check `INFO server` on our instance and look for the warning in app logs.
> Azure Managed Redis runs 7.4 by default.

## 4.1 The simplest reliable queue, by hand

Before looking at a library, see the core trick: **move the job atomically from "waiting" to
"processing"**, so a worker crash never loses it.

```ts
// producer
await redis.lpush("demo:queue:wait", JSON.stringify({ productId: 123 }))

// consumer
const raw = await redis.blmove("demo:queue:wait", "demo:queue:active", "RIGHT", "LEFT", 5)
if (raw) {
  await handle(JSON.parse(raw))
  await redis.lrem("demo:queue:active", 1, raw)   // ack
}
```

```mermaid
flowchart LR
  P[Producer] -- LPUSH --> W[(wait)]
  W -- "BLMOVE (atomic)" --> A[(active)]
  A -- "done: LREM = ack" --> X[Gone]
  A -- worker crashed --> R[Reaper requeues] --> W
```

`BLMOVE` is Redis 6.2+; on 6.0 the same pattern uses `BRPOPLPUSH`. A naive `RPOP` + process
loses the job if the worker crashes mid-way. Everything a queue library
adds — locks, stalled detection, retries, delays — builds on this idea.

## 4.2 How BullMQ stores a queue

```mermaid
flowchart LR
  P[Producer<br/>queue.add] --> W[(wait<br/>list)]
  P -- delay --> D[(delayed<br/>sorted set, score = run-at)]
  D -- when due --> W
  W -- worker: atomic move --> A[(active<br/>list + per-job lock)]
  A -- success --> C[(completed<br/>sorted set)]
  A -- error, attempts left --> D
  A -- error, no attempts left --> F[(failed<br/>sorted set)]
  A -- lock expired: worker died --> S{stalled checker}
  S -- requeue --> W
  S -- stalled too often --> F
```

Keys for a queue named `yotpo-products` (default prefix `bull`):

| Key | Type | Contains |
|-----|------|----------|
| `bull:yotpo-products:<jobId>` | hash | Job data, options, attempts, progress, return value, stack trace |
| `bull:yotpo-products:wait` | list | Job ids ready to run |
| `bull:yotpo-products:active` | list | Job ids being processed |
| `bull:yotpo-products:<jobId>:lock` | string with TTL | Worker's lock on an active job, renewed while running |
| `bull:yotpo-products:delayed` | sorted set | Delayed / backoff jobs by run time |
| `bull:yotpo-products:completed` / `failed` | sorted set | Finished job ids |
| `bull:yotpo-products:events` | stream | Queue events (trimmed) |
| `bull:yotpo-products:meta`, `id`, `stalled-check`, ... | misc | Bookkeeping |

All state transitions run as **Lua scripts**, which are atomic because of the single thread.

Things that follow from this design:

- **A job can run more than once** when a worker can't renew its lock in time (default 30 s),
  e.g. a CPU-bound loop blocking the Node event loop. After `maxStalledCount` stalls (default 1)
  it goes to `failed`. Jobs must be idempotent (module 6).

  ```mermaid
  sequenceDiagram
    participant A as Worker A
    participant R as Redis
    participant B as Worker B
    A->>R: take job 7, lock 30 s
    Note over A: event loop blocked, lock not renewed
    R->>R: lock expires, stalled checker moves job 7 back to wait
    B->>R: take job 7
    Note over A,B: job 7 runs twice at the same time
  ```

- **Completed and failed jobs stay in Redis** until removed. Without `removeOnComplete` /
  `removeOnFail` they accumulate — on a 1 GB shared instance this is a slow memory leak.
- **Job data lives in RAM.** Put ids in the job, not 2 MB payloads. Load the payload from
  PostgreSQL/blob storage inside the worker.
- **The queue requires `maxmemory-policy noeviction`** — an evicted job hash or lock key breaks
  it (module 3).

## 4.3 Producers and consumers

```ts
import { Queue, Worker } from "bullmq"
import Redis from "ioredis"

// Queue: fail fast if Redis is down. Worker: keep retrying forever (BullMQ requires null).
const queueConnection = new Redis(process.env.REDIS_URL!, { enableOfflineQueue: false })
const workerConnection = new Redis(process.env.REDIS_URL!, { maxRetriesPerRequest: null })

// Prefix in {braces} = Redis Cluster hash tag; required on clustered Azure Managed Redis.
const prefix = "{yotpo-sync}"

export const productsQueue = new Queue("yotpo-products", {
  connection: queueConnection,
  prefix,
  defaultJobOptions: {
    attempts: 5,
    backoff: { type: "exponential", delay: 10_000 },
    removeOnComplete: { age: 24 * 3600, count: 1000 },
    removeOnFail: { age: 7 * 24 * 3600 }, // keep failures a week for debugging
  },
})

// producer: a duplicate jobId is ignored (see the caveat below)
await productsQueue.add("sync-product", { productId: 123 }, { jobId: "product-123" })

// consumer
const worker = new Worker(
  "yotpo-products",
  async (job) => {
    await syncProduct(job.data.productId)
  },
  { connection: workerConnection, prefix, concurrency: 5 }, // concurrency defaults to 1, per worker instance
)

// unhandled "error" events can crash the process
productsQueue.on("error", (err) => logger.error({ err }, "queue error"))
worker.on("error", (err) => logger.error({ err }, "worker error"))
worker.on("failed", (job, err) => logger.error({ jobId: job?.id, err }, "job failed"))

// graceful shutdown: let active jobs finish instead of leaving them to stall
for (const signal of ["SIGINT", "SIGTERM"]) {
  process.on(signal, async () => { await worker.close(); await productsQueue.close() })
}
```

**Put this setup in one shared helper** (`createQueue` / `createWorker`) that every app imports.
The helper owns the connection options, prefix, retention defaults, error listeners and
shutdown — so most of the checklist in 4.6 is true once, and moving to clustered Azure Managed
Redis is a one-line change.

**Dedup caveat:** once `removeOnComplete` deletes a job, the same `jobId` can be added again. For
"ignore duplicates for N minutes" use BullMQ's
[deduplication option](https://docs.bullmq.io/guide/jobs/deduplication) (simple, throttle or
debounce mode).

## 4.4 Sequential vs parallel processing

| Need | How |
|------|-----|
| Process jobs in parallel | `concurrency: N` per worker, and/or more worker processes |
| Strictly one job at a time, globally | `queue.setGlobalConcurrency(1)` — applies across all workers, and a worker's own `concurrency` can't override it |
| One at a time *per entity* (e.g. per store), parallel across entities | A queue per entity, or BullMQ Pro groups, or a per-entity lock inside the job (module 5) |
| Don't hammer an external API | Worker `limiter: { max: 10, duration: 1000 }` — the limit is global across all workers of the queue |
| Ordered processing | Redis queues are FIFO for waiting jobs, but retries/backoff break strict ordering. If order is a business requirement, consider Service Bus sessions (module 7) |

The most common "we thought it was sequential" bug:

```mermaid
flowchart LR
  subgraph S1["concurrency: 1 per worker"]
    Q1[(queue)] --> W1[Replica 1: job A]
    Q1 --> W2[Replica 2: job B]
  end
  subgraph S2["setGlobalConcurrency(1)"]
    Q2[(queue)] --> V1[Replica 1: job A]
    Q2 -. waits .-> V2[Replica 2: idle]
  end
```

## 4.5 Scheduled / cron / nightly jobs

```ts
// Redis-backed cron: exactly one job per tick, no matter how many app instances start
await productsQueue.upsertJobScheduler(
  "nightly-full-sync",                                 // stable id: re-running upsert doesn't duplicate
  { pattern: "0 2 * * *", tz: "America/Sao_Paulo" },
  { name: "full-sync", data: {} },
)
```

Why not `node-cron` / `setInterval` in the app?

```mermaid
flowchart LR
  subgraph N["node-cron in each of 3 replicas"]
    C1[Replica 1] --> J1[run]
    C2[Replica 2] --> J2[run]
    C3[Replica 3] --> J3[run]
  end
  subgraph S["BullMQ Job Scheduler"]
    T[02:00 tick] --> J[(1 job)] --> AW[any one worker]
  end
```

An Azure Functions timer or a single scheduler service also gives one run per tick. Job
Schedulers replaced repeatable jobs (removed in v6); use `tz`, not the removed `utc` option.

### Nightly job best practices

1. **Stagger start times.** Not everything at 00:00 — every app on the shared instance writes at
   once and memory/CPU peaks together.
2. **Fan out, don't do one giant job.** A "full sync" job enqueues one small job per product/page.
   Small jobs retry cheaply and show progress. Enqueue with `addBulk` in batches of ~1,000 —
   one round trip per batch instead of one `add` per product:
   ```ts
   await productsQueue.addBulk(batch.map((p) => ({
     name: "sync-product", data: { productId: p.id }, opts: { jobId: `product-${p.id}` },
   })))
   ```
3. **Make runs resumable.** Store a cursor/checkpoint (in PostgreSQL or a Redis hash) so a crash
   at 80% resumes from 80%.
4. **Prevent overlap.** If last night's run is still going, tonight's should skip or wait —
   use a fixed `jobId` per run (e.g. `full-sync-2026-12-01`) on its own queue with global
   concurrency 1 (4.4, module 5 §5.5).
5. **Set a deadline.** A job with no timeout can hold a lock forever; wrap external calls with
   timeouts and fail the job explicitly.
6. **Record the run**: start, end, counts, errors — in PostgreSQL, so history survives Redis.
7. **Alert on "didn't run"**, not only "failed". A missing job is silent. One query over the
   run-history table ("no successful run of X in 26 h") covers every job.

## 4.6 Limitations and risks of Redis queues

| Risk | Consequence | Mitigation |
|------|-------------|-----------|
| Instance restart without persistence (Basic tier: single VM, no replica) | All waiting/delayed jobs and schedules lost | Standard+ tier; BullMQ recommends persistence (AOF); re-enqueue from source of truth; scheduler upsert on app boot |
| Clustered Redis (Azure Managed Redis default) | Multi-key Lua scripts fail with `CROSSSLOT` | Hash-tag prefix, e.g. `{yotpo-sync}`, one per queue group |
| Failover (async replication) | Last few job transitions lost/duplicated | Idempotent jobs |
| Memory full | `OOM` → `queue.add` fails, workers can't move jobs | Retention settings, small payloads, memory alerts, dedicated instance |

### BullMQ's "Going to production" checklist

From the [official guide](https://docs.bullmq.io/guide/going-to-production):

- [ ] Redis persistence enabled (AOF recommended) and `maxmemory-policy noeviction`
- [ ] `maxRetriesPerRequest: null` on worker connections; `enableOfflineQueue: false` on queues
- [ ] `error` listeners on every queue and worker
- [ ] Graceful shutdown on `SIGINT`/`SIGTERM` with `worker.close()`
- [ ] Auto-removal of finished jobs configured
- [ ] No sensitive data in job payloads (or encrypted)
- [ ] `uncaughtException` / `unhandledRejection` handled
- [ ] Tested: Redis down at startup, network drop mid-run, shutdown during a job
- [ ] Monitoring and alerts in place

## Hands-on

1. Run the BullMQ example locally. In `redis-cli`, watch the keys change:
   `MONITOR` (local only!) and `KEYS bull:*` (local only!).
2. Kill the worker with `kill -9` mid-job; watch the job become stalled and get re-processed.
3. Add 10,000 jobs with and without `removeOnComplete`; compare `INFO memory` after processing.
4. Start two worker processes with `concurrency: 1` and show both run jobs at the same time.

## Official references

- BullMQ: [Connections](https://docs.bullmq.io/guide/connections) · [Auto-removal](https://docs.bullmq.io/guide/queues/auto-removal-of-jobs) · [Stalled jobs](https://docs.bullmq.io/guide/workers/stalled-jobs) · [Job Schedulers](https://docs.bullmq.io/guide/job-schedulers) · [Job ids](https://docs.bullmq.io/guide/jobs/job-ids) · [Global concurrency](https://docs.bullmq.io/guide/queues/global-concurrency) · [Rate limiting](https://docs.bullmq.io/guide/rate-limiting) · [Sandboxed processors](https://docs.bullmq.io/guide/workers/sandboxed-processors) · [Graceful shutdown](https://docs.bullmq.io/guide/workers/graceful-shutdown) · [Redis compatibility](https://docs.bullmq.io/guide/redis-tm-compatibility) · [Redis Cluster](https://docs.bullmq.io/patterns/redis-cluster) · [Migrate v5 → v6](https://docs.bullmq.io/guide/migrations/migrate-from-v5-to-v6)
- Redis: [BLMOVE](https://redis.io/docs/latest/commands/blmove/) (reliable queue pattern)

## Questions to bring back

1. Which queue library and version does each app use? Is retention configured?
2. How are our cron/nightly jobs triggered today? What happens with 2+ replicas?
3. If Redis were emptied at 02:30, which nightly jobs would be lost, and how would we notice?
