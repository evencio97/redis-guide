# Module 5 — Job Queues & Scheduling

**Goal:** understand how a Redis-backed queue works inside, so you can reason about job
lifecycle, sequential vs parallel processing, nightly schedules and what can go wrong — and
decide whether to keep our own queue code or adopt BullMQ.

This module starts with how a hand-built queue must work on Redis
([sections 5.1](#51-the-simplest-reliable-queue-by-hand)–[5.4](#54-running-a-custom-queue-the-remaining-pieces)),
and then presents **BullMQ, the recommended option for queues**
([sections 5.5](#55-bullmq-how-it-stores-a-queue)–[5.6](#56-bullmq-producers-and-consumers)).
BullMQ examples use **v6** (current major since July 2026).

## 5.1 The simplest reliable queue, by hand

The core trick: **move the job atomically from "waiting" to "processing"**, so a worker crash
never loses it.

```ts
import { randomUUID } from "node:crypto"
import { Redis } from "ioredis"

const redis = new Redis(process.env.REDIS_URL ?? "redis://localhost:6390")
// A blocking command holds its connection until it returns: never share it (section 5.2).
const blocking = redis.duplicate({ maxRetriesPerRequest: null })
const Q = "{demo}:q:" // hash tag: every key of this queue lands in one cluster slot
const workerId = randomUUID()

// producer: data in a hash, only the ID in the list (identical payloads can't collide)
const id = randomUUID()
const enq = await redis.multi()
  .hset(`${Q}job:${id}`, { data: JSON.stringify({ productId: 123 }), attempts: 0 })
  .lpush(`${Q}wait`, id)
  .exec()
for (const [err] of enq ?? []) if (err) throw err

// atomic ack: only delete the lease and remove from active if this worker still owns the lease
const ACK_JOB = `
if redis.call("GET", KEYS[2]) ~= ARGV[2] then return 0 end
redis.call("LREM", KEYS[1], 1, ARGV[1])
redis.call("DEL", KEYS[2])
redis.call("EXPIRE", KEYS[3], tonumber(ARGV[3]))
return 1`

// consumer
const jobId = await blocking.brpoplpush(`${Q}wait`, `${Q}active`, 5) // BLMOVE on 6.2+
if (jobId) {
  await redis.set(`${Q}lease:${jobId}`, workerId, "PX", 30_000) // renew every ~10 s while running
  const data = await redis.hget(`${Q}job:${jobId}`, "data")
  if (data === null) throw new Error(`missing job payload for ${jobId}`)
  // In production, wrap handle() in try/catch to retry or dead-letter failures (section 5.4).
  await handle(JSON.parse(data))
  await redis.eval(
    ACK_JOB,
    3,
    `${Q}active`,
    `${Q}lease:${jobId}`,
    `${Q}job:${jobId}`,
    jobId,
    workerId,
    String(24 * 3600), // retention
  )
}
```

```mermaid
flowchart LR
  P[Producer] -- "LPUSH id" --> W[(wait)]
  W -- "BRPOPLPUSH (atomic)" --> A[(active)]
  A -- "done: owner-checked LREM = ack" --> X[Gone, job hash expires]
  A -- "no lease on two reaper passes" --> R[Reaper requeues] --> W
```

A naive `RPOP`-then-process loop loses the job if the worker crashes midway. But `active` is a
plain list with no timestamps: on its own it can't tell a **dead** worker's job from a **slow**
one. The **lease** key answers that: a running worker keeps renewing it; a dead one stops. Notice
also that the ack checks lease ownership (`GET lease == workerId`), so a slow worker whose lease
expired cannot accidentally delete a second worker's lease ([section 6.3](06-concurrency-and-locks.md#63-a-correct-single-instance-lock)). A **reaper** run by
every worker every ~15 s requeues jobs whose lease is missing on **two consecutive passes** (one
pass isn't enough: a job sits in `active` for a moment before its lease is written). A cooldown
key (`reaper-lock`, like BullMQ's `stalled-check`) ensures multiple workers don't run consecutive
passes milliseconds apart and collapse that two-pass safety window:

```lua
-- KEYS[1]=active KEYS[2]=wait KEYS[3]=suspects KEYS[4]=reaper-lock; ARGV[1]=key prefix ("{demo}:q:") ARGV[2]=cooldown ms
if not redis.call("SET", KEYS[4], "1", "PX", tonumber(ARGV[2]), "NX") then return 0 end
local requeued = 0
for _, id in ipairs(redis.call("SMEMBERS", KEYS[3])) do
  if redis.call("EXISTS", ARGV[1] .. "lease:" .. id) == 0 and redis.call("LREM", KEYS[1], 1, id) == 1 then
    redis.call("HINCRBY", ARGV[1] .. "job:" .. id, "stalls", 1)
    redis.call("RPUSH", KEYS[2], id) -- RPUSH: next in line
    requeued = requeued + 1
  end
end
redis.call("DEL", KEYS[3])
for _, id in ipairs(redis.call("LRANGE", KEYS[1], 0, -1)) do -- bounded by total concurrency
  if redis.call("EXISTS", ARGV[1] .. "lease:" .. id) == 0 then redis.call("SADD", KEYS[3], id) end
end
return requeued
```

The script builds job and lease key names itself instead of receiving them in `KEYS`. That works
on a single node, and on a cluster only because the `{demo}` hash tag puts every key in one slot
(BullMQ's scripts do the same). Everything a queue library adds — retries, delays, schedules,
concurrency limits — builds on this idea ([section 5.4](#54-running-a-custom-queue-the-remaining-pieces)).

## 5.2 ioredis client setup for queues

Most production incidents with hand-built queues come from connection settings, not queue
logic. [Module 3](03-ioredis-client.md) explains the general client behavior (offline queue, retries, reconnects); this
section applies it to queues.

```ts
import { Redis } from "ioredis"

const url = process.env.REDIS_URL
if (!url) throw new Error("REDIS_URL is required") // rediss://<name>.redis.cache.windows.net:6380

// Commands and producers: fail fast while Redis is down instead of buffering in memory.
export const redis = new Redis(url, { enableOfflineQueue: false })

// Azure closes connections idle for 10 min. ioredis has no ping option, so ping ourselves.
setInterval(() => void redis.ping().catch(() => undefined), 5 * 60_000).unref()

// Blocking consumers: one connection each; wait through reconnects; never set commandTimeout.
export const createBlockingConnection = (): Redis =>
  new Redis(url, { maxRetriesPerRequest: null, blockingTimeout: 30_000 })
```

| Setting | Why |
|---------|-----|
| One connection per blocking consumer | `BRPOPLPUSH`/`XREADGROUP BLOCK` hold the connection; every other command on it waits. **On a shared C1 1 GB instance (1,000 max connections across all teams), prefer one blocking claimer feeding an in-process pool** (or BullMQ, which uses one blocking connection per worker) rather than N blocking connections |
| Finite block timeout (1–5 s) | The loop wakes up regularly, so shutdown and reconnects aren't stuck behind an endless wait |
| `maxRetriesPerRequest: null` on blocking connections | The default (20) rejects pending commands with `MaxRetriesPerRequestError` after 20 reconnect attempts, which kills the worker loop |
| `blockingTimeout` (ioredis 5.9.1+, opt-in) | Client-side safety net for a dead TCP socket: a blocking command resolves `null` instead of hanging forever |
| No `commandTimeout` on blocking connections | Its docs don't exempt blocking commands; a timeout shorter than the block time would fail them |
| `enableOfflineQueue: false` on producers | Enqueue fails immediately while Redis is down instead of piling up in memory. The connection isn't usable until its `ready` event |
| App-level `PING` under 10 min | Microsoft's guidance for Azure's 10-minute idle timeout. TCP keepalive (`keepAlive`) does **not** reset Redis's server-side idle `timeout`; only Redis commands like `PING` do |
| TLS | Azure Cache for Redis: `rediss://…:6380` (the non-TLS port is off by default). Azure Managed Redis: port 10000 |

Register Lua scripts once with `defineCommand`: ioredis then calls them with `EVALSHA` and
resends the script only when Redis doesn't have it cached.

```ts
import { type Result } from "ioredis"

declare module "ioredis" {
  interface RedisCommander<Context> {
    reapStalled(
      active: string,
      wait: string,
      suspects: string,
      reaperLock: string,
      prefix: string,
      cooldownMs: number,
    ): Result<number, Context>
  }
}
redis.defineCommand("reapStalled", { numberOfKeys: 4, lua: REAP_STALLED }) // the section 5.1 script
const requeued = await redis.reapStalled(`${Q}active`, `${Q}wait`, `${Q}suspects`, `${Q}reaper-lock`, Q, 14_000)
```

Client versions, the upgrade path to 5.11.1 / 6.x and the node-redis comparison: [module 3](03-ioredis-client.md).

## 5.3 Audit your current queue

Check our queue code against this list. Every "no" is either a gap to fix or a reason to adopt
BullMQ ([section 5.10](#510-build-vs-adopt)).

- [ ] A job taken by a worker that dies is retried (lease + reaper, or a stream's pending list)
- [ ] A slow job is not mistaken for a dead one (the lease is renewed while the job runs)
- [ ] Failed jobs retry with backoff and jitter, up to a maximum, then go to a dead-letter list
      that someone is alerted about
- [ ] Delayed jobs are promoted atomically (a Lua script, not "read then move")
- [ ] A scheduled job fires once per tick, however many replicas run
- [ ] Global or per-entity concurrency limits exist where the business needs them
- [ ] Duplicate triggers are absorbed (deterministic job IDs)
- [ ] Finished job data expires and the dead-letter list is trimmed
- [ ] Payloads are small: IDs, not documents
- [ ] Each blocking consumer has its own connection with `maxRetriesPerRequest: null` ([section 5.2](#52-ioredis-client-setup-for-queues))
- [ ] Graceful shutdown: stop taking jobs, finish the active ones, release leases, `quit()`
- [ ] Startup warns if `maxmemory_policy` isn't `noeviction` ([section 4.3](04-memory-and-performance.md#43-what-happens-when-memory-is-full-eviction-policies))
- [ ] Every key used together in a script or `MULTI` shares a hash tag (ready for clustered Azure
      Managed Redis)
- [ ] Only commands that exist on our Redis version (6.0) are used

## 5.4 Running a custom queue: the remaining pieces

| Feature | How, on Redis 6.0 |
|---------|-------------------|
| Delayed jobs | A sorted set `delayed` with score = run-at (ms). Every worker runs the promote script below every ~1 s; it is atomic, so running it from many workers is safe |
| Retries | On failure, in one `MULTI`: `LREM active`, `DEL lease`, `HINCRBY attempts`, `ZADD delayed <now + backoff> id`. Backoff = `base × 2^(attempt−1)` plus random jitter |
| Dead-letter | When `attempts` reaches the maximum: `LREM active` + `LPUSH dead id` + `LTRIM dead 0 9999`. Alert when it grows |
| Deduplication | Deterministic job ID, enqueued by a Lua script that returns 0 if `job:<id>` already exists. After the hash expires, the same ID can be enqueued again |
| Global concurrency | A counting semaphore (below), or one consumer if the limit is 1 |
| Scheduled (cron) jobs | A tick claim with `SET NX` ([section 5.8](#58-scheduled--cron--nightly-jobs)) |
| Retention | `EXPIRE` on the job hash at completion (e.g. 24 h); longer for dead jobs (e.g. 7 days) |

Promote due delayed jobs — `TIME` gives every worker the same clock:

```lua
-- KEYS[1]=delayed KEYS[2]=wait; ARGV[1]=batch size
local t = redis.call("TIME")
local now = t[1] * 1000 + math.floor(t[2] / 1000)
local due = redis.call("ZRANGEBYSCORE", KEYS[1], "-inf", now, "LIMIT", 0, ARGV[1])
for _, id in ipairs(due) do
  redis.call("ZREM", KEYS[1], id)
  redis.call("LPUSH", KEYS[2], id)
end
return #due
```

Counting semaphore — at most `limit` holders, each with an expiry so a dead holder frees its
slot. Renew with `ZADD key XX <new expiry> <holder>`; release with `ZREM`.

```lua
-- KEYS[1]=holders; ARGV[1]=limit ARGV[2]=holder ARGV[3]=ttl ms
local t = redis.call("TIME")
local now = t[1] * 1000 + math.floor(t[2] / 1000)
redis.call("ZREMRANGEBYSCORE", KEYS[1], "-inf", now)
if redis.call("ZCARD", KEYS[1]) < tonumber(ARGV[1]) then
  redis.call("ZADD", KEYS[1], now + tonumber(ARGV[3]), ARGV[2])
  return 1
end
return 0
```

### Alternative: Redis Streams instead of lists

A stream with a consumer group ([section 2.2](02-data-structures.md#22-examples)) already provides the "active list + reaper": each
delivered message stays in the group's **pending entries list** with its consumer, idle time and
delivery count until `XACK`. A recovery loop claims messages idle for too long and dead-letters
those delivered too many times.

| | Lists ([section 5.1](#51-the-simplest-reliable-queue-by-hand)) | Streams |
|--|-------------|---------|
| Crash recovery | Lease keys + reaper script (ours) | Pending entries list (built in) + a claim loop |
| Delivery count | `HINCRBY` in our script | Built in (`XPENDING`) |
| Recover stalled jobs on 6.0 | Reaper script | `XPENDING` extended form, filter idle time in the client, then `XCLAIM <min-idle>` (`XAUTOCLAIM` and `XPENDING IDLE` need 6.2) |
| Memory | Removed on ack | Must be trimmed (`XADD MAXLEN ~` or `XTRIM`) |
| Delayed jobs | Sorted set + promote script | Same: streams have no delay |

## 5.5 BullMQ: how it stores a queue

BullMQ is the most widely used Redis queue for Node.js; v6 defaults to ioredis (installed as an
optional peer dependency) and also supports `node-redis` v5+ via `createNodeRedisClient`. It
already does everything in [sections 5.3](#53-audit-your-current-queue)–[5.4](#54-running-a-custom-queue-the-remaining-pieces), which is why it's the recommended option. The mechanics are
the same as our hand-built queue:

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

Keys for a queue named `yotpo-products` (default prefix `bull` — **never leave the default on the
shared instance**; always set a unique team/app `prefix` as in [section 5.6](#56-bullmq-producers-and-consumers)):

| Key | Type | Contains |
|-----|------|----------|
| `bull:yotpo-products:<jobId>` | hash | Job data, options, attempts, progress, return value, stack trace |
| `bull:yotpo-products:wait` | list | Job IDs ready to run |
| `bull:yotpo-products:active` | list | Job IDs being processed |
| `bull:yotpo-products:<jobId>:lock` | string with TTL | Worker's lock on an active job, renewed while running |
| `bull:yotpo-products:delayed` | sorted set | Delayed / backoff jobs by run time |
| `bull:yotpo-products:completed` / `failed` | sorted set | Finished job IDs |
| `bull:yotpo-products:events` | stream | Queue events (trimmed) |
| `bull:yotpo-products:meta`, `id`, `stalled-check`, ... | misc | Bookkeeping |

All state transitions run as **Lua scripts**, which are atomic because of the single thread.

Things that follow from this design (and apply equally to our own queue):

- **A job can run more than once** when a worker can't renew its lock in time (default 30 s),
  e.g. a CPU-bound loop blocking the Node event loop. After `maxStalledCount` stalls (default 1)
  it goes to `failed`. Jobs must be idempotent ([module 7](07-reliability.md)).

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
- **Job data lives in RAM.** Put IDs in the job, not 2 MB payloads. Load the payload from
  PostgreSQL/blob storage inside the worker.
- **The queue requires `maxmemory-policy noeviction`** — an evicted job hash or lock key breaks
  it ([module 4](04-memory-and-performance.md)).

## 5.6 BullMQ: producers and consumers

```ts
import { Queue, Worker } from "bullmq"
import { Redis } from "ioredis"

const url = process.env.REDIS_URL
if (!url) throw new Error("REDIS_URL is required")

// Queue: fail fast if Redis is down. Worker: keep retrying forever (BullMQ requires null).
const queueConnection = new Redis(url, { enableOfflineQueue: false, connectionName: "yotpo-sync:queue" })
const workerConnection = new Redis(url, { maxRetriesPerRequest: null, connectionName: "yotpo-sync:worker" })
queueConnection.on("error", (err) => logger.error({ err }, "queue redis error"))
workerConnection.on("error", (err) => logger.error({ err }, "worker redis error"))

// Prefix in {braces} = Redis Cluster hash tag; required on clustered Azure Managed Redis
// and mandatory on the shared 1 GB instance so teams never collide on BullMQ's default "bull" prefix.
const prefix = "{yotpo-sync}"

export const productsQueue = new Queue("yotpo-products", {
  connection: queueConnection,
  prefix,
  streams: { events: { maxLen: 100 } }, // default is 10,000 per queue — trim aggressively on shared 1 GB
  defaultJobOptions: {
    attempts: 5,
    backoff: { type: "exponential", delay: 10_000 },
    removeOnComplete: { age: 24 * 3600, count: 1000 },
    // Always cap removeOnFail by count as well as age: an API outage with 50k failures would
    // otherwise keep 100–250 MB of failed jobs in RAM for 7 days on the shared 1 GB instance.
    removeOnFail: { age: 7 * 24 * 3600, count: 5000 }, // keep failures for a week (capped) for debugging
  },
})

// producer: a duplicate jobId is ignored (see the caveats below)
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

// graceful shutdown: close workers/queues first, then quit external ioredis connections
// (BullMQ does not close connections you created externally, so omitting quit() hangs the process)
let shuttingDown = false
const shutdown = async () => {
  if (shuttingDown) return
  shuttingDown = true
  await worker.close()
  await productsQueue.close()
  await workerConnection.quit()
  await queueConnection.quit()
}
for (const signal of ["SIGINT", "SIGTERM"] as const) {
  process.once(signal, () => void shutdown().catch((err: unknown) => logger.error({ err }, "shutdown failed")))
}
```

**Put this setup in one shared helper** (`createQueue` / `createWorker`) that every app imports.
The helper owns the connection options, prefix, retention defaults, error listeners and
shutdown — so most of the checklist in [section 5.9](#59-limitations-and-risks-of-redis-queues) is satisfied in one place. It also contains most of the
work of moving to Azure Managed Redis, which is **not** a one-line change: TLS on port 10000, a
cluster client under the default OSS cluster policy (BullMQ's
[Redis Cluster guide](https://docs.bullmq.io/patterns/redis-cluster)), and a hash-tag prefix on
every queue.

**`jobId` and dedup caveats:** BullMQ forbids colons (`:`) and integer-only strings (like `"123"`)
in custom `jobId` values — use hyphens (e.g. `"product-123"`). Also, once `removeOnComplete`
deletes a job (which runs lazily when subsequent jobs complete), the same `jobId` can be added
again. For "ignore duplicates for N minutes" use BullMQ's
[deduplication option](https://docs.bullmq.io/guide/jobs/deduplication) (simple, throttle or
debounce mode).

## 5.7 Sequential vs parallel processing

| Need | Custom queue | BullMQ |
|------|--------------|--------|
| Process jobs in parallel | N consumer loops (each with its own blocking connection) per process, and/or more processes | `concurrency: N` per worker, and/or more worker processes |
| Strictly one job at a time, globally | Semaphore with limit 1 ([section 5.4](#54-running-a-custom-queue-the-remaining-pieces)) or the lock in [module 6](06-concurrency-and-locks.md) | `queue.setGlobalConcurrency(1)` — applies across all workers, and a worker's own `concurrency` can't override it |
| One at a time *per entity* (e.g. per store), parallel across entities | A per-entity lock inside the job ([module 6](06-concurrency-and-locks.md)), or a queue per entity | A queue per entity, BullMQ Pro groups, or a per-entity lock inside the job |
| Don't hammer an external API | A shared Redis rate limiter ([section 8.1](08-architecture-decisions.md#81-redis-vs-postgresql)) | Worker `limiter: { max: 10, duration: 1000 }` — global across all workers of the queue |
| Ordered processing | Redis queues are FIFO for waiting jobs, but retries/backoff break strict ordering. If order is a business requirement, consider Service Bus sessions ([module 8](08-architecture-decisions.md)) | Same |

The most common "we thought it was sequential" bug:

```mermaid
flowchart LR
  subgraph S1["concurrency 1 per worker"]
    Q1[(queue)] --> W1[Replica 1: job A]
    Q1 --> W2[Replica 2: job B]
  end
  subgraph S2["global limit of 1"]
    Q2[(queue)] --> V1[Replica 1: job A]
    Q2 -. waits .-> V2[Replica 2: idle]
  end
```

## 5.8 Scheduled / cron / nightly jobs

Why not `node-cron` / `setInterval` alone in the app? Every replica fires its own copy:

```mermaid
flowchart LR
  subgraph N["node-cron in each of 3 replicas"]
    C1[Replica 1] --> J1[run]
    C2[Replica 2] --> J2[run]
    C3[Replica 3] --> J3[run]
  end
  subgraph S["Tick claimed once in Redis"]
    T[02:00 tick] --> J[(1 job)] --> AW[any one worker]
  end
```

**Custom queue:** each replica computes the tick from the cron pattern (e.g. with `cron-parser`)
and claims it; only the winner enqueues.

```ts
const tick = "2026-12-01T02:00" // the tick being fired, in the schedule's time zone
const won = await redis.set(`{yotpo-sync}:sched:nightly-full-sync:${tick}`, workerId, "EX", 2 * 24 * 3600, "NX")
if (won === "OK") await enqueue({ id: `full-sync-${tick}`, data: {} }) // deterministic ID
```

A tick that fires while every replica is down is simply missed — the "didn't run" alert below
catches it.

**BullMQ:** a Redis-backed cron that creates exactly one job per tick, however many app instances
start:

```ts
await productsQueue.upsertJobScheduler(
  "nightly-full-sync",                                 // stable id: re-running upsert doesn't duplicate
  { pattern: "0 2 * * *", tz: "America/Sao_Paulo" },
  { name: "full-sync", data: {} },
)
```

Job Schedulers replaced repeatable jobs (removed in v6); use `tz`, not the removed `utc` option.
An Azure Functions timer or a single scheduler service also gives one run per tick.

### Nightly job best practices

1. **Stagger start times.** Not everything at 00:00 — every app on the shared instance writes at
   once and memory/CPU peaks together.
2. **Fan out, don't do one giant job.** A "full sync" job enqueues one small job per product/page.
   Small jobs retry cheaply and show progress. Enqueue in batches of ~1,000 — one round trip per
   batch (a `MULTI`/pipeline in our queue, `addBulk` in BullMQ):
   ```ts
   await productsQueue.addBulk(batch.map((p) => ({
     name: "sync-product", data: { productId: p.id }, opts: { jobId: `product-${p.id}` },
   })))
   ```
3. **Make runs resumable.** Store a cursor/checkpoint (in PostgreSQL or a Redis hash) so a crash
   at 80% resumes from 80%.
4. **Prevent overlap.** If last night's run is still going, tonight's should skip or wait —
   use a fixed job ID per run (e.g. `full-sync-2026-12-01`) on its own queue with a global limit
   of 1 ([section 5.7](#57-sequential-vs-parallel-processing), [section 6.5](06-concurrency-and-locks.md#65-preventing-simultaneous-executions--the-layered-design)).
5. **Set a deadline.** A job with no timeout can hold a lock forever. Give every external call a
   timeout (`fetch(url, { signal: AbortSignal.timeout(30_000) })` in Node.js 24) and fail the job
   explicitly.
6. **Record the run**: start, end, counts, errors — in PostgreSQL, so history survives Redis.
7. **Alert on "didn't run"**, not only "failed". A missing job is silent. One query over the
   run-history table ("no successful run of X in 26 h") covers every job.

## 5.9 Limitations and risks of Redis queues

| Risk | Consequence | Mitigation |
|------|-------------|-----------|
| Instance restart without persistence (Basic tier: single VM, no replica) | All waiting/delayed jobs and schedules lost | Standard+ tier; persistence (BullMQ recommends AOF); re-enqueue from source of truth; schedules re-created on app boot |
| Clustered Redis (Azure Managed Redis default) | Multi-key Lua scripts and `MULTI` fail with `CROSSSLOT` | Hash-tag every queue key, e.g. `{yotpo-sync}`, one per queue group |
| Failover (async replication) | Last few job transitions lost/duplicated | Idempotent jobs |
| Memory full | `OOM` → enqueue fails, workers can't move jobs | Retention settings, small payloads, memory alerts, dedicated instance |

### Going-to-production checklist

Based on BullMQ's [official guide](https://docs.bullmq.io/guide/going-to-production); everything
except the BullMQ-only items applies to our own queue too.

- [ ] Redis persistence enabled (AOF recommended) and `maxmemory-policy noeviction`
- [ ] `maxRetriesPerRequest: null` on worker/blocking connections; `enableOfflineQueue: false` on
      producers
- [ ] `error` listeners on every queue, worker and Redis connection
- [ ] Graceful shutdown on `SIGINT`/`SIGTERM` (`worker.close()` in BullMQ)
- [ ] Auto-removal of finished jobs configured
- [ ] No sensitive data in job payloads (or encrypted)
- [ ] `uncaughtException` / `unhandledRejection` handled
- [ ] Tested: Redis down at startup, network drop mid-run, shutdown during a job
- [ ] Monitoring and alerts in place

## 5.10 Build vs adopt

| Need | Our own queue | BullMQ |
|------|---------------|--------|
| Recover jobs from crashed workers | Lease + reaper (we write and test it) | Built in: job locks + stalled checker |
| Retries, backoff, dead-letter | We write it | `attempts`, `backoff`, `failed` set, `UnrecoverableError` |
| Delayed jobs | Sorted set + promote script | `delay` option |
| Scheduled jobs, one per tick | Tick claim with `SET NX` | `upsertJobScheduler` |
| Global concurrency, rate limits | Semaphore / rate limiter | `setGlobalConcurrency`, `limiter` |
| Deduplication | Deterministic IDs + enqueue script | `jobId`, deduplication option |
| Inspection UI, metrics | We build them | Community dashboards, `getJobCounts` |
| Redis version | Whatever we target (6.0 today) | 6.2+ recommended; runs with a warning on 6.0 |
| Client | ioredis | ioredis (default peer dep) or `node-redis` v5+ |

Blockers for **both** on the shared instance: `volatile-lru` (both need `noeviction`, [module 4](04-memory-and-performance.md)),
a Basic tier (a restart loses every queued job) and memory headroom. Fixing those comes first;
the library choice second.

## Hands-on

Use the `redis-lab-6` container (`redis-cli -p 6390`, `REDIS_URL=redis://localhost:6390`).

1. Run the [section 5.1](#51-the-simplest-reliable-queue-by-hand) queue with the reaper every 15 s. Kill the worker with `kill -9` mid-job; watch the
   job become a suspect, then return to `wait` on the next pass.
2. Run the BullMQ example against the same container: note the Redis version warning. Watch the
   keys change with `MONITOR` (local only!) and `redis-cli -p 6390 --scan --pattern '{yotpo-sync}:*'`.
3. Add 10,000 jobs with and without retention (`EXPIRE` / `removeOnComplete`); compare
   `INFO memory` after processing.
4. Start two worker processes with a concurrency of 1 each and verify that both process jobs at
   the same time.

## Official references

- Redis: [BRPOPLPUSH](https://redis.io/docs/latest/commands/brpoplpush/) · [BLMOVE](https://redis.io/docs/latest/commands/blmove/) (reliable queue pattern) · [Streams](https://redis.io/docs/latest/develop/data-types/streams/) · [XCLAIM](https://redis.io/docs/latest/commands/xclaim/) · [Scripting with Lua](https://redis.io/docs/latest/develop/programmability/eval-intro/)
- ioredis: [README](https://github.com/redis/ioredis#readme) (blocking command timeout, auto-reconnect, `defineCommand`) · [Changelog](https://github.com/redis/ioredis/blob/main/CHANGELOG.md)
- Azure: [Connection resilience (idle timeout)](https://learn.microsoft.com/azure/azure-cache-for-redis/cache-best-practices-connection) · [Redis versions](https://learn.microsoft.com/azure/azure-cache-for-redis/cache-how-to-version)
- BullMQ: [Connections](https://docs.bullmq.io/guide/connections) · [Auto-removal](https://docs.bullmq.io/guide/queues/auto-removal-of-jobs) · [Stalled jobs](https://docs.bullmq.io/guide/workers/stalled-jobs) · [Job Schedulers](https://docs.bullmq.io/guide/job-schedulers) · [Job IDs](https://docs.bullmq.io/guide/jobs/job-ids) · [Global concurrency](https://docs.bullmq.io/guide/queues/global-concurrency) · [Rate limiting](https://docs.bullmq.io/guide/rate-limiting) · [Sandboxed processors](https://docs.bullmq.io/guide/workers/sandboxed-processors) · [Graceful shutdown](https://docs.bullmq.io/guide/workers/graceful-shutdown) · [Redis compatibility](https://docs.bullmq.io/guide/redis-tm-compatibility) · [Redis Cluster](https://docs.bullmq.io/patterns/redis-cluster) · [Migrate v5 → v6](https://docs.bullmq.io/guide/migrations/migrate-from-v5-to-v6)
