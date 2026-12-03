# Module 5 — Concurrency & Distributed Locks

**Goal:** prevent two executions of the same sync from overlapping, understand exactly where a
Redis lock can fail, and design so that a failure isn't a disaster.

## 5.1 Race conditions in one example

```ts
// ❌ check-then-act: two workers can read "idle" and both start
const state = await redis.get("yotpo-sync:full-sync:state")
if (state !== "running") {
  await redis.set("yotpo-sync:full-sync:state", "running")
  await runFullSync()
}
```

```mermaid
sequenceDiagram
  participant A as Worker A
  participant R as Redis
  participant B as Worker B
  A->>R: GET state
  R-->>A: idle
  B->>R: GET state
  R-->>B: idle
  A->>R: SET state running
  B->>R: SET state running
  Note over A,B: both run the full sync
```

Every "read, decide, write" across separate commands is a race. The fix is to make the decision
**inside one atomic command**.

## 5.2 Atomic tools Redis gives you

| Tool | Atomic because | Use for |
|------|----------------|---------|
| Single commands: `INCR`, `HINCRBY`, `SADD`, `SET NX`, `GETDEL` (6.2+), `LMOVE` (6.2+; `RPOPLPUSH` on 6.0) | One command = one step on the single thread | Counters, dedup, claim-a-slot |
| `MULTI` / `EXEC` | Queued commands run back-to-back with nothing in between | Several writes that must all apply together |
| `WATCH` + `MULTI` | Optimistic lock: `EXEC` aborts if a watched key changed | Read-modify-write with retry |
| Lua script (`EVAL`) / Functions | Whole script runs without interruption | Read-decide-write logic (e.g. "delete only if I own it") |

Note: `MULTI` doesn't roll back if one command errors at runtime — the others still apply
(the docs: "Redis does not support rollbacks"). A command rejected while queuing (e.g. wrong
arguments) makes `EXEC` discard the whole transaction instead. It's "no interleaving", not a
database transaction.

## 5.3 A correct single-instance lock

This is the pattern from the official
[Distributed Locks with Redis](https://redis.io/docs/latest/develop/clients/patterns/distributed-locks/)
page: `SET key <random value> NX PX <ttl>` to acquire, and delete **only if the value is still
ours** to release. On Redis 8.4+ the release is a single command, `DELEX key IFEQ <value>`; the
Lua script below works on every version (including the older versions managed Azure instances
run).

```ts
import { randomUUID } from "node:crypto"
import { Redis } from "ioredis"

const RELEASE = `
if redis.call("GET", KEYS[1]) == ARGV[1] then return redis.call("DEL", KEYS[1]) else return 0 end`
const EXTEND = `
if redis.call("GET", KEYS[1]) == ARGV[1] then return redis.call("PEXPIRE", KEYS[1], ARGV[2]) else return 0 end`

export async function withLock<T>(
  redis: Redis,
  key: string,
  ttlMs: number,
  work: (signal: AbortSignal) => Promise<T>,
): Promise<T | undefined> {
  const token = randomUUID()
  const acquired = await redis.set(key, token, "PX", ttlMs, "NX")
  if (acquired !== "OK") return undefined // someone else holds it: skip (or retry later)

  const lost = new AbortController()
  let validUntil = Date.now() + ttlMs
  const renew = setInterval(async () => {
    try {
      const ok = await redis.eval(EXTEND, 1, key, token, ttlMs)
      if (ok === 1) {
        validUntil = Date.now() + ttlMs
      } else {
        lost.abort() // server confirmed we no longer own the lock: stop working ASAP
      }
    } catch (err) {
      logger.warn({ err, key }, "lock renewal failed")
      // Don't abort on one transient blip if plenty of TTL remains; abort before expiry if retries keep failing.
      if (Date.now() >= validUntil - ttlMs / 3) lost.abort()
    }
  }, ttlMs / 3)

  try {
    return await work(lost.signal)
  } finally {
    clearInterval(renew)
    // If Redis is down the TTL frees the lock; don't let the release hide the work's own outcome.
    await redis.eval(RELEASE, 1, key, token).catch((err: unknown) => logger.warn({ err, key }, "lock release failed"))
  }
}

// usage
await withLock(redis, "yotpo-sync:lock:full-sync", 30_000, async (signal) => {
  for (const page of pages) {
    if (signal.aborted) throw new Error("lock lost")
    await syncPage(page, signal) // propagate signal so in-flight I/O aborts too
  }
})
```

`eval` keeps the example short. In production, register `RELEASE` and `EXTEND` once with
`defineCommand` (module 4 §4.2) so ioredis runs them with `EVALSHA` instead of sending the script
on every renewal.

Why each piece exists:

| Piece | Without it |
|-------|-----------|
| `NX` | Two processes both "acquire" |
| `PX ttl` | A crashed holder keeps the lock forever |
| Random token | Process A's lock expires, B acquires, A finishes and **deletes B's lock** |
| Lua compare-and-delete | `GET` + `DEL` as two commands is itself a race |
| Renewal ("watchdog") | Long jobs outlive the TTL and a second process starts |
| Abort on lost lock | The old holder keeps writing after someone else took over |

## 5.4 Where a Redis lock can still fail

Even a perfect implementation can end up with **two holders**:

1. **Pauses.** A blocked Node event loop, a GC pause, or a slow network call takes longer than
   the TTL. The lock expires, another process takes it, and the first one wakes up and keeps
   writing without knowing it lost the lock (see the diagram under Option B).
2. **Failover.** Redis replies `OK` to `SET NX` before the replica has it. If the primary dies
   now, the new primary has no lock and grants it again.
3. **Restart / data loss** (Basic tier, no persistence): all locks vanish.
4. **Eviction**: under `volatile-lru`, a lock key *has* a TTL, so it is an eviction candidate
   when memory is full. Yes — a memory problem in another app can release your lock.
5. **Clocks**: the official page warns that key expiry isn't based on a monotonic clock, so a
   wall-clock jump on the server can expire a lock early.

The official page's own disclaimer says that for correctness you "should implement fencing
tokens". So: **a Redis lock is an efficiency mechanism** (avoid doing the same work twice, avoid hammering
an API), **not a correctness guarantee.** If two overlapping runs would corrupt data, you need one
of these as well:

### Option A — Make the work idempotent (always do this)

Upserts by natural key, "set status = X where status = Y", unique constraints in PostgreSQL. Then
overlap wastes time but doesn't corrupt anything. See module 6.

### Option B — Fencing tokens

After acquiring the lock, take a token from the resource you protect and send it with every
write:

```ts
// The token comes from PostgreSQL, not from a Redis INCR: a Redis counter restarts at 0 after
// a restart without persistence and can repeat values after a failover.
const [row] = await sql<{ fence: number }[]>`UPDATE sync_state SET fence = fence + 1
                                             WHERE id = 'full-sync' RETURNING fence`
if (!row) throw new Error("sync_state row 'full-sync' is missing")
// every later write carries the token; once a newer holder has taken one, ours matches nothing
const updated = await sql`UPDATE sync_state SET cursor = ${cursor}
                          WHERE id = 'full-sync' AND fence = ${row.fence}`
if (updated.count === 0) throw new Error("fencing token superseded")
```

```mermaid
sequenceDiagram
  participant A as Worker A
  participant R as Redis
  participant B as Worker B
  participant DB as PostgreSQL
  A->>R: acquire lock
  A->>DB: take fence: 33
  Note over A: GC pause or blocked event loop longer than the TTL
  Note over R: lock expires
  B->>R: acquire lock
  B->>DB: take fence: 34
  B->>DB: write WHERE fence = 34
  A->>DB: wakes up, writes WHERE fence = 33
  DB-->>A: 0 rows: the fence is now 34
```

A zombie holder with an older token gets 0 rows updated and stops.

### Option C — Use PostgreSQL's lock when the data lives in PostgreSQL

```ts
// Session-level advisory lock: released by pg_advisory_unlock, or automatically if the
// connection dies. No TTL to guess.
const FULL_SYNC_LOCK = 4_242_001 // one fixed bigint per protected job; keep them in one registry
const client = await directPool.connect() // a direct connection, not PgBouncer in transaction mode
try {
  const { rows } = await client.query<{ ok: boolean }>("SELECT pg_try_advisory_lock($1) AS ok", [FULL_SYNC_LOCK])
  if (!rows[0]?.ok) return // someone else is running it
  try {
    await runFullSync(client)
  } finally {
    await client.query("SELECT pg_advisory_unlock($1)", [FULL_SYNC_LOCK]) // only if acquired
  }
} finally {
  client.release()
}
```

- **PgBouncer:** a session-level lock belongs to one server connection. Behind PgBouncer in
  transaction mode (Azure Database for PostgreSQL flexible server has a built-in PgBouncer), the
  next statement can run on another connection, so connect directly for this.
- **Short work in one transaction:** `pg_try_advisory_xact_lock($1)` is released at
  `COMMIT`/`ROLLBACK` and works behind PgBouncer. Don't use it to cover a 40-minute sync: a
  transaction that long holds back vacuum.
- **Lock keys:** use fixed numbers. `hashtext()`, often seen in examples, is an internal,
  undocumented function.

Alternatively, use `SELECT ... FOR UPDATE SKIP LOCKED` on a row per job. These locks are tied to
the database transaction/connection, so there's no expiry race.

### What about Redlock?

Redlock locks across **N independent Redis masters** (the docs use N = 5, majority 3). We have
one instance, so it doesn't apply; a "redlock" library pointed at one instance is just the lock
above.

## 5.5 Preventing simultaneous executions — the layered design

For "the same sync must not run twice at the same time", combine cheap layers:

```mermaid
flowchart TB
  T[Trigger: cron / API / manual] --> E{Enqueue with fixed jobId<br/>e.g. full-sync-2026-12-01}
  E -- already exists --> X[No-op: duplicate trigger absorbed]
  E -- new --> Q[(Own queue<br/>global concurrency 1)]
  Q --> J[Run job<br/>idempotent writes + fencing/DB constraints]
```

1. **Dedup at enqueue** (`jobId`) — stops double triggers.
2. **Its own queue with a global limit of 1** (a semaphore of 1 in our queue,
   `setGlobalConcurrency(1)` in BullMQ; module 4 §4.7) — stops overlap across
   replicas and with a still-running previous run. Use `withLock` only for work that doesn't run
   through a queue.
3. **Idempotent writes / fencing / DB constraints** — makes the rare double execution harmless.

## 5.6 Timeouts and TTL choice

- TTL should be a few times the *normal* time between renewals, not the whole job duration —
  with a watchdog, 30 s is typical. Without renewal, TTL must exceed the worst-case job duration,
  which means a crash keeps everything blocked that long.
- Every external call inside the locked section needs its own timeout shorter than the TTL
  (`fetch(url, { signal: AbortSignal.timeout(10_000) })` in Node.js 24).
- Decide up front what "lock busy" means: **skip** (nightly job already running), **wait and
  retry** (a per-entity update), or **fail loudly**.

## Official references

- [Distributed Locks with Redis](https://redis.io/docs/latest/develop/clients/patterns/distributed-locks/) — single-instance pattern, Redlock, fencing tokens
- [Transactions](https://redis.io/docs/latest/develop/using-commands/transactions/) · [Scripting with Lua](https://redis.io/docs/latest/develop/programmability/eval-intro/)
- [PostgreSQL advisory locks](https://www.postgresql.org/docs/current/explicit-locking.html#ADVISORY-LOCKS) · [`SELECT ... SKIP LOCKED`](https://www.postgresql.org/docs/current/sql-select.html#SQL-FOR-UPDATE-SHARE)

## Hands-on

1. Run two processes doing the naive check-then-act in a loop; count double executions.
2. Replace it with `withLock`; count again.
3. Set the TTL to 2 s, make the work sleep 5 s without renewal, and watch two holders appear.
4. Add a fencing token and show the stale writer's update being rejected.

## Questions to bring back

1. Where do we use locks today? What's the TTL, is there renewal, and is release token-checked?
2. If two runs of our main sync overlapped, what exactly would break?
3. Which of our locks protect data that lives in PostgreSQL (candidate for advisory locks)?
