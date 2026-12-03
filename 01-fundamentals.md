# Module 1 — Fundamentals & Internals

**Goal:** build an accurate mental model of what Redis does with each command, so its strengths
and its failure modes stop being surprises.

## 1.1 What Redis is (and is not)

Redis is an **in-memory data structure server**. Clients send commands over TCP
(`SET`, `HINCRBY`, `ZADD`, `BLMOVE`…), Redis executes them against data structures held in RAM
and replies.

- It is **not** a relational database: no joins, no secondary indexes, no query planner.
  You can only look things up by key (or by a structure you maintain yourself).
- It is **not** primarily a durable store: disk is optional and used only to rebuild RAM after
  a restart.
- It **is** extremely fast and gives you atomic operations on rich structures — that is why it
  is great for counters, caches, queues and coordination.

## 1.2 The single-threaded event loop

This is the single most important fact about Redis.

```mermaid
flowchart LR
  A1[App A] -- TCP --> EL
  A2[App B] -- TCP --> EL
  A3[App C] -- TCP --> EL
  subgraph Redis process
    EL[Event loop<br/>epoll: which sockets are readable?] --> Q[Parse command]
    Q --> EX[Execute command<br/>ONE AT A TIME]
    EX --> R[Write reply buffer]
    BG[(Background threads:<br/>UNLINK frees, AOF fsync,<br/>optional I/O threads)]
  end
```

- A **single main thread** executes every command, one after another — the docs describe Redis
  as "mostly a single-threaded server from the POV of commands execution". Optional I/O threads
  (`io-threads`, off by default; reimplemented in Redis 8.0) read/parse sockets and write replies
  in parallel, but **command execution is still serial**.
- Why it is fast anyway: everything is in memory, there are no locks to contend for and most
  commands are O(1) or O(log N). Don't quote a throughput number — measure ours with
  `redis-benchmark` (the official benchmarks page explains the pitfalls).
- **Every command is atomic.** Requests are served sequentially, so nothing interleaves inside a
  command. `INCR` can't lose updates; `SET key val NX` can't let two clients both "win".
- **Consequence for us:** a slow command freezes the whole instance for *everybody*.

| Command | Complexity | Risk on a shared instance |
|---------|-----------|---------------------------|
| `GET`, `SET`, `INCR`, `HGET`, `LPUSH` | O(1) | None |
| `ZADD`, `ZRANGEBYSCORE` (`ZRANGE … BYSCORE` on 6.2+) | O(log N) / O(log N + M) | Low for small ranges; large ranges block |
| `KEYS pattern` | O(all keys) | **Blocks everyone** — never use |
| `HGETALL` / `SMEMBERS` / `LRANGE 0 -1` on a big collection | O(N) | Blocks proportionally to size |
| `DEL` on a huge key | O(N) (blocks while freeing) | Use `UNLINK` (frees in background) |
| Long Lua script / `FUNCTION` | Runs until done | Blocks everyone while running |
| `FLUSHALL` | O(all keys) | Deletes **every app's** data |

## 1.3 How data is stored

```mermaid
flowchart TB
  KS[Keyspace: hash table<br/>key → value object] --> O1[redisObject<br/>type=string<br/>encoding=embstr]
  KS --> O2[redisObject<br/>type=hash<br/>encoding=listpack]
  KS --> O3[redisObject<br/>type=zset<br/>encoding=skiplist + hashtable]
  EXP[Expires table<br/>key → expiry timestamp] -.-> KS
```

- The **keyspace** is one big hash table. When it grows, Redis rehashes *incrementally*
  (a bit on every operation) so there is no long pause.
- Each value is a small header (`redisObject`: type, encoding, LRU/LFU info, refcount, pointer)
  plus the actual data. **Every key has a fixed overhead before your data** — measured on
  Redis 8.12: a key like `yotpo-sync:product:1:status` holding `"synced"` uses ~85 bytes.
- **Encodings change automatically with size.** A small hash is stored as a compact
  `listpack` (a flat byte array, very memory efficient). Once it passes a threshold, it is
  converted to a real hash table — faster lookups, but several times the memory. Defaults:

  | Type | Compact encoding | Converts when |
  |------|-----------------|---------------|
  | Hash | `listpack` | > 512 fields (`hash-max-listpack-entries`) or a value > 64 bytes |
  | Set | `intset` (integers) / `listpack` (7.2+) | > 512 integers / > 128 members or a member > 64 bytes |
  | Sorted set | `listpack` | > 128 members or a member > 64 bytes → `skiplist` |

  Before Redis 7.0 the compact format was called `ziplist` (`hash-max-ziplist-*`), same idea.

  ```bash
  127.0.0.1:6379> HSET small f1 v1
  127.0.0.1:6379> OBJECT ENCODING small
  "listpack"
  ```

## 1.4 How expiration works

TTLs are stored in a separate table. An expired key is removed lazily on access, or by a
periodic, adaptive sampling cycle (tunable with `active-expire-effort`):

```mermaid
flowchart LR
  K[Key's TTL passes] --> P{Client reads it?}
  P -- yes --> D1[Deleted on access,<br/>client gets nil]
  P -- no --> A[Active cycle samples<br/>random keys with a TTL]
  A -- sampled --> D2[Deleted]
  A -- not sampled yet --> S[Still using memory]
  S --> A
```

So TTLs free memory *eventually*, not instantly.

## 1.5 Persistence: what survives a restart

| Mechanism | How it works | What you can lose |
|-----------|-------------|-------------------|
| None | RAM only | **Everything** on restart |
| RDB snapshot | Forks the process; the child writes a point-in-time file. Copy-on-write means pages changed during the snapshot are duplicated in RAM | Everything since the last snapshot (minutes) |
| AOF (append-only file) | Every write is appended to a log, `fsync` every second (`appendfsync everysec`, the default); periodically rewritten/compacted | ~1 second of writes (up to ~2 s if the disk stalls `fsync`) |
| Replica | Async copy on another node; promoted on failover | Writes the replica hadn't received yet |

Which of these we get on Azure depends on the tier (module 6 §6.5). Microsoft's docs list
**Redis 6.0** as the only version for all three Azure Cache for Redis tiers; confirm ours with
`INFO server` (README checklist).

**Replication is asynchronous** — Redis replies `OK` before the replica has the write:

```mermaid
sequenceDiagram
  participant App
  participant P as Primary
  participant R as Replica
  App->>P: SET job:1 ...
  P-->>App: OK
  P--xR: crashes before replicating job:1
  Note over R: promoted to primary, job:1 never existed
```

Even `WAIT` doesn't make Redis strongly consistent: "acknowledged writes can still be lost during
a failover". This matters for locks (module 5) and queued jobs (module 4).

## 1.6 Memory limit and eviction (preview)

```mermaid
flowchart LR
  W[Write command] --> F{"used_memory ≥ maxmemory?"}
  F -- no --> OK[Write succeeds]
  F -- yes --> P{maxmemory-policy}
  P -- "allkeys-* / volatile-*" --> E[Evict a key, then write]
  P -- noeviction --> O[Reject: OOM command not allowed]
```

A cache wants eviction; a queue must never lose a key. Module 3 covers this conflict in detail.

## 1.7 Pros and cons

| Pros | Cons |
|------|------|
| Sub-millisecond latency, very high throughput | Dataset limited by RAM — and RAM is expensive |
| Atomic operations on rich structures (counters, sets, sorted sets, streams) | Single-threaded execution: one slow command hurts all clients |
| Built-in TTL — ideal for caches, sessions, rate limits, locks | Durability is weaker than a database (async replication, optional persistence) |
| Simple protocol, clients for every language | No query language, no secondary indexes, no joins — you design access paths by hand |
| Great primitives for coordination: `SET NX`, `INCR`, blocking pops, Lua | Distributed locks are subtle and not safe for strict correctness on their own |
| Mature queue libraries built on it (BullMQ) | Shared instances have no isolation: memory, CPU and keys are all shared |

## 1.8 Redis vs a traditional database, in one paragraph

A database like PostgreSQL stores data on disk, keeps hot pages in memory, guarantees
durability on commit, and lets you query by any column. Redis keeps *all* data in memory,
answers only "give me this key", and trades durability for speed. Use Redis for data that is
**small, hot, short-lived or reconstructible**; use PostgreSQL for data that is **large,
queryable or must not be lost**. Module 7 goes deeper with examples.

## Hands-on

```bash
redis-cli INFO server | grep redis_version
redis-cli INFO memory | grep -E 'used_memory_human|maxmemory_human|maxmemory_policy|mem_fragmentation_ratio'
redis-cli --latency            # round-trip latency
redis-cli DEBUG SLEEP 2        # lab container only (README); run GET x from another terminal: it waits
redis-cli SLOWLOG GET 10       # slowest recent commands
redis-benchmark -q -n 100000 -t set,get   # throughput on *this* machine
```

The `DEBUG SLEEP` experiment is the best way to *feel* the single thread: while one client
sleeps, every other client is blocked.

## Official references

- [Diagnosing latency issues](https://redis.io/docs/latest/operate/oss_and_stack/management/optimization/latency/) (single thread, slow commands, fork, expires)
- [Memory optimization](https://redis.io/docs/latest/operate/oss_and_stack/management/optimization/memory-optimization/) (encodings and thresholds)
- [EXPIRE — how Redis expires keys](https://redis.io/docs/latest/commands/expire/)
- [Persistence](https://redis.io/docs/latest/operate/oss_and_stack/management/persistence/) · [Replication](https://redis.io/docs/latest/operate/oss_and_stack/management/replication/) · [WAIT](https://redis.io/docs/latest/commands/wait/)
- [Benchmarks](https://redis.io/docs/latest/operate/oss_and_stack/management/optimization/benchmarks/) · [Redis 8.0 release notes](https://redis.io/docs/latest/operate/oss_and_stack/stack-with-enterprise/release-notes/redisce/redisos-8.0-release-notes/)

## Questions to bring back

1. Which of our apps run O(N) commands (`KEYS`, `HGETALL`, `SMEMBERS`, `LRANGE 0 -1`) and on
   how many elements?
2. What tier is our instance? What happens to our queued jobs if it restarts right now?
3. Which data in our Redis would we *lose for good* if the instance were emptied?
