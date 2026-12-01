# Module 2 — Data Structures & Best Practices

**Goal:** choose the right structure for each problem and understand its memory/CPU cost.

```ts
import Redis from "ioredis"
const redis = new Redis(process.env.REDIS_URL ?? "redis://localhost:6379")
```

## 2.1 The structures at a glance

| Type | Think of it as | Small encoding → large encoding | Typical use | Watch out for |
|------|---------------|-------------------------------|-------------|---------------|
| String | A value (up to 512 MB) | `int` / `embstr` → `raw` | Cache entry, counter, lock, flag | Big JSON blobs; rewriting a whole blob to change one field |
| Hash | A small object / map | `listpack` → `hashtable` | Entity fields, grouped small values | `HGETALL` on huge hashes; per-field TTL only on Redis 7.4+ |
| List | A deque | `listpack` → `quicklist` | Simple queues (`LPUSH` + `BLMOVE`) | `LINDEX`/`LRANGE` in the middle are O(N) |
| Set | Unique members | `intset`/`listpack` → `hashtable` | Dedup, "already processed" ids, tags | `SMEMBERS` on big sets — use `SSCAN` |
| Sorted set | Unique members ordered by score | `listpack` → `skiplist` + hash | Delayed jobs (score = run-at), leaderboards, time windows | Memory: ~2× a set |
| Stream | Append-only log with consumer groups | radix tree of listpacks | Event log, at-least-once consumers with ack | Must be trimmed (`MAXLEN`/`MINID`) or it grows forever |

## 2.2 Examples

### String — cache with TTL, counter

```ts
await redis.set("yotpo-sync:product:123", JSON.stringify(product), "EX", 3600)
const cached = await redis.get("yotpo-sync:product:123")

await redis.incr("yotpo-sync:stats:synced:2026-12-01")   // atomic, no read-modify-write race
```

### Hash — update one field without rewriting the object

```ts
await redis.hset("yotpo-sync:run:42", { status: "running", startedAt: Date.now() })
await redis.hincrby("yotpo-sync:run:42", "processed", 50)
const status = await redis.hget("yotpo-sync:run:42", "status")
```

### Set — "have we already processed this?"

```ts
const key = "yotpo-sync:seen:2026-12-01"
const res = await redis.multi().sadd(key, orderId).expire(key, 2 * 24 * 3600).exec()
const isNew = res?.[0][1] === 1  // one round trip; SADD returns 0 for a duplicate
```

### Sorted set — things due at a time

```ts
await redis.zadd("yotpo-sync:retry-at", Date.now() + 60_000, productId)
const due = await redis.zrangebyscore("yotpo-sync:retry-at", 0, Date.now(), "LIMIT", 0, 100)
```

This is exactly how BullMQ stores **delayed jobs** (module 4).

### Stream — durable-ish event log with acknowledgements

```ts
await redis.xadd("yotpo-sync:events", "MAXLEN", "~", 10000, "*", "type", "product.updated", "id", "123")
// consumer group: each message goes to one consumer and stays "pending" until XACK
await redis.xgroup("CREATE", "yotpo-sync:events", "workers", "$", "MKSTREAM").catch(() => {})
const msgs = await redis.xreadgroup("GROUP", "workers", "worker-1", "COUNT", 10, "BLOCK", 5000,
  "STREAMS", "yotpo-sync:events", ">")
```

## 2.3 Same problem, different structures

"Store the sync status of 100,000 products" — **measured on Redis 8.12, default config**
(`used_memory` before/after loading 100k items, value `"synced"`):

| Option | Memory | Per item | Pros | Cons |
|--------|--------|----------|------|------|
| 100k string keys `yotpo-sync:product:<id>:status` | **8.1 MB** | 85 B | Per-key TTL, simple | Highest per-key overhead |
| 1 hash with 100k fields | **4.2 MB** | 44 B | One key | One giant key: `HGETALL` blocks; per-field TTL only on 7.4+ |
| 1,000 hashes × 100 fields (bucketed, all `listpack`) | **1.4 MB** | 15 B | Smallest | More code; TTL per bucket (or per field on 7.4+) |
| Set of synced ids | 2.8 MB | 29 B | `SISMEMBER` in O(1) | No timestamp |
| Sorted set id → timestamp | 1.9 MB | 20 B | "Synced in the last hour?" via `ZRANGEBYSCORE` | — |
| PostgreSQL column on the products table | 0 MB of Redis | — | Queryable, durable | A DB round trip |

Re-measure on our own version and data (commands in module 3 §3.2); check the encoding with
`OBJECT ENCODING yotpo-sync:bucket:1`.

## 2.4 Key naming conventions

Use `<app>:<entity>:<id>[:<sub>]`, lowercase, `:` as separator.

```
yotpo-sync:product:123            # cache entry
yotpo-sync:lock:full-sync         # lock
yotpo-sync:run:42                 # run state (hash)
{yotpo-sync}:yotpo-products:...   # BullMQ keys (`prefix` option, module 4)
```

Rules:

- **The app prefix is mandatory on a shared instance.** It prevents collisions and lets us
  measure memory per app (`redis-cli --scan --pattern 'yotpo-sync:*' --count 1000`).
- Keep keys short but readable — key names are stored in RAM too (the docs: "a key of 1024
  bytes is a bad idea").
- Don't put unbounded user input in key names without normalising it.
- **Define the prefix once per app** and build cache keys and the BullMQ `prefix` from it, so each
  app owns exactly two patterns (`yotpo-sync:*`, `{yotpo-sync}:*`) for memory scans, access
  policies and the ownership table (module 3). Write cache keys through one helper that requires
  a TTL (and adds jitter) — then a key without TTL can't be written by mistake.
- **Don't separate apps with logical databases (`SELECT 1`, `SELECT 2`…).** The `SELECT` docs:
  "Don't use them to run multiple unrelated applications in a single Redis instance" — they share
  memory, CPU and eviction, and cluster mode only supports database 0.
- **Do separate apps with ACL rules**: one identity per app restricted to its patterns
  (`~yotpo-sync:* ~{yotpo-sync}:*`) and without dangerous commands (`-@dangerous`, which covers
  `FLUSHALL`, `KEYS`, `DEBUG`, `CONFIG`). A key pattern alone does not block `FLUSHALL` — you must
  remove the command too. Azure Cache for Redis disables the `ACL` command but accepts the same
  syntax as [custom data access policies](https://learn.microsoft.com/azure/azure-cache-for-redis/cache-configure-role-based-access-control)
  (Basic/Standard/Premium; requires Microsoft Entra auth instead of access keys). See
  [ACL](https://redis.io/docs/latest/operate/oss_and_stack/management/security/acl/).

## 2.5 TTL rules

- **Set the TTL atomically with the value**: `SET k v EX 3600`, not `SET` then `EXPIRE`
  (a crash between the two leaves a key that never expires).
- **A plain `SET` removes an existing TTL.** Use `SET ... KEEPTTL` when updating a value whose
  TTL you want to keep.
- **Add jitter** to cache TTLs so thousands of keys written by the same nightly job don't
  expire in the same second and stampede the source API:
  `ttl = 3600 + Math.floor(Math.random() * 300)`.
- Check for keys without TTL in your prefix (a sample is enough; one connection, not one per key):

  ```bash
  redis-cli --scan --pattern 'yotpo-sync:*' --count 1000 | head -1000 > keys.txt
  sed 's/^/TTL /' keys.txt | redis-cli | paste -d' ' - keys.txt | awk '$1 == -1 {print $2}'
  ```

  `TTL` returns `-1` for "exists, no expiry" and `-2` for "doesn't exist".

## 2.6 Implementation best practices

- **Batch round trips.** Use [pipelines](https://redis.io/docs/latest/develop/using-commands/pipelining/)
  (or `MGET`/`MSET`) for many independent commands:

  ```mermaid
  sequenceDiagram
    participant App
    participant Redis
    Note over App,Redis: Without pipeline: 3 commands, 3 round trips
    App->>Redis: SET a
    Redis-->>App: OK
    App->>Redis: SET b
    Redis-->>App: OK
    App->>Redis: SET c
    Redis-->>App: OK
    Note over App,Redis: With pipeline: 3 commands, 1 round trip
    App->>Redis: SET a, SET b, SET c
    Redis-->>App: OK, OK, OK
  ```

  ```ts
  const pipeline = redis.pipeline()
  for (const p of products) pipeline.set(`yotpo-sync:product:${p.id}`, JSON.stringify(p), "EX", 3600)
  await pipeline.exec()
  ```

- **Use `MULTI`/`EXEC` or Lua when several commands must be atomic together.** A pipeline alone
  is not atomic. `MULTI` has no rollback: if one command fails at runtime, the others still run.
- **Iterate with `SCAN`/`HSCAN`/`SSCAN`/`ZSCAN`**, never `KEYS` (the `KEYS` docs: "Don't use
  `KEYS` in your regular application code") or full reads of big collections.
- **Delete big keys with `UNLINK`** (frees memory in a background thread; `DEL` blocks).
- **Avoid big keys.** Redis allows 512 MB values but large values and large collections block the
  single thread when read, written or deleted. Agree a team threshold and find offenders with
  `redis-cli --bigkeys`, `--memkeys` or `--keystats` (they use `SCAN`; still run them off-peak).
- **Store only what you read.** Cache the 6 fields you need, not the 200-field API response.
- **One client per process, reused.** Don't create a connection per request; the instance has a
  connection limit shared by all apps.

## Official references

- [Data types](https://redis.io/docs/latest/develop/data-types/) · [Keys and the keyspace](https://redis.io/docs/latest/develop/using-commands/keyspace/)
- [SET](https://redis.io/docs/latest/commands/set/) (`EX`, `NX`, `KEEPTTL`) · [HEXPIRE](https://redis.io/docs/latest/commands/hexpire/) (per-field TTL, 7.4+)
- [Transactions](https://redis.io/docs/latest/develop/using-commands/transactions/) · [Pipelining](https://redis.io/docs/latest/develop/using-commands/pipelining/)
- [SCAN](https://redis.io/docs/latest/commands/scan/) · [UNLINK](https://redis.io/docs/latest/commands/unlink/) · [redis-cli](https://redis.io/docs/latest/develop/tools/cli/)
- [Redis anti-patterns](https://redis.io/learn/howtos/antipatterns/) (Redis Learn)

## Questions to bring back

1. List the key patterns your app writes. Which have no TTL? Should they?
2. Do you have any key that grows without bound (a list, set, stream, hash)? Who trims it?
3. Is there a place where you `GET` a JSON blob, change one field, and `SET` it back? That's a
   race condition — which structure fixes it?
