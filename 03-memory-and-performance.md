# Module 3 — Memory & Performance on a Shared 1 GB Instance

**Goal:** know how much memory we really have, who is using it, what happens when it runs out,
and how to see trouble coming.

## 3.1 1 GB is not 1 GB

```mermaid
pie showData
  title "1 GB Azure instance with default settings (MB)"
  "maxmemory-reserved (10%)" : 100
  "maxfragmentationmemory-reserved (10%)" : 100
  "Left for data, all apps together" : 800
```

- **Azure reserves ~20% by default**: 10% `maxmemory-reserved` (non-cache operations such as
  replication and failover) and 10% `maxfragmentationmemory-reserved` (fragmentation). Each can be
  raised to 60%, which leaves even less for data.
- **Fragmentation**: the allocator can't always reuse freed memory perfectly
  (`mem_fragmentation_ratio` = RSS / used in `INFO memory`). Watch its trend.
- **Fork / copy-on-write**: when Redis snapshots or syncs a replica, it forks; pages written during
  that time are duplicated in RAM — one reason Azure reserves memory.

**Planning rule:** ~800 MB for everyone's data, and Microsoft's memory guidance is to scale up
when used memory stays above **75%** — so in practice **~600 MB** before we should act.

## 3.2 What a key really costs

```
fixed per-key overhead + key name + value (+ an expiry entry if it has a TTL)
```

Example — "cache Yotpo products". **Measured on Redis 8.12** (`used_memory` before/after
loading 100,000 keys named `yotpo-sync:product:<id>`):

| Keys | Stored value | Memory | Per key | Share of the ~600 MB we can plan with |
|------|-------------|--------|---------|---------------------------------------|
| 100,000 | Full API JSON (4,000 B) | **397 MB** | 4,160 B | **66%** |
| 100,000 | Only needed fields (400 B) | **49 MB** | 511 B | 8% |
| 100,000 | Only needed fields + `EX 3600` | **51 MB** | 535 B | 8.5% |
| 100,000 | Status string `"synced"` | **8 MB** | 85 B | 1.3% |

The TTL costs ~24 bytes per key; storing the full payload costs 8× more than storing only the
needed fields. The biggest win is almost always **storing less per key**, not clever encodings.
(Re-measure against `redis-lab-6` if budgeting for Redis 6.0, where per-key overhead is slightly
higher than on 8.12.)

Measure, don't guess:

```bash
redis-cli MEMORY USAGE yotpo-sync:product:123        # bytes for one key, incl. overhead
redis-cli --scan --pattern 'yotpo-sync:*' --count 1000 | wc -l   # how many keys we own
redis-cli -i 0.1 --memkeys                           # biggest keys by memory (throttled, off-peak)
redis-cli -i 0.1 --keystats                          # combined key-size statistics (redis-cli 7.2+, throttled)
```

Estimate a prefix's total: sample 1,000 keys, run `MEMORY USAGE` on them through one connection
(using the quoted `awk | redis-cli` pipe in module 2 §2.5), average the results, and multiply by
the key count.

## 3.3 What happens when memory is full: eviction policies

When `used_memory` reaches `maxmemory`, the **instance-wide** `maxmemory-policy` decides:

| Policy | Behavior when full | Good for |
|--------|--------------------|----------|
| `noeviction` | Writes fail with `OOM command not allowed...`; reads still work | Queues, locks — data that must never silently vanish |
| `allkeys-lru` | Evict least-recently-used key, any key | Pure cache |
| `allkeys-lfu` | Evict least-frequently-used key, any key | Pure cache with hot/cold skew |
| `volatile-lru` *(Azure default)* | Evict LRU **among keys with a TTL**; if none have a TTL, behaves like `noeviction` | Mixed cache + persistent data |
| `volatile-lfu` / `volatile-ttl` / `volatile-random` / `allkeys-random` | Variants | Rarely the right answer |
| `allkeys-lrm` / `volatile-lrm` *(Redis 8.6+)* | Evict least recently **modified** | Not available on Azure today |

- Open-source Redis defaults to `noeviction`; **Azure Cache for Redis and Azure Managed Redis
  default to `volatile-lru`**.
- LRU/LFU are **approximate**: Redis samples `maxmemory-samples` keys (default 5) and evicts the
  best candidate, not the true global LRU.

### The core conflict of a shared instance

- A **cache** wants eviction (`allkeys-lru`): old entries disappear and the app refetches.
- A **queue** wants `noeviction`: if Redis evicts a job hash or a lock, jobs silently vanish
  or run twice. BullMQ's production guide requires `noeviction`, and BullMQ logs
  `IMPORTANT! Eviction policy is volatile-lru. It should be "noeviction"` at startup otherwise.
  Our own queue code gets no such warning, so add the same check at startup (`CONFIG` is disabled
  on Azure, but `INFO` works):

  ```ts
  const memory = await redis.info("memory")
  const policy = /maxmemory_policy:(\S+)/.exec(memory)?.[1]
  if (policy !== "noeviction") logger.warn({ policy }, "queue keys can be evicted: maxmemory-policy should be noeviction")
  ```
- There is **one policy for the whole instance.**

What Azure's `volatile-lru` does to each kind of key when memory is full:

```mermaid
flowchart LR
  F[Memory full,<br/>volatile-lru] --> C[Cache keys<br/>have a TTL]
  F --> Q[Job hashes and lists<br/>no TTL]
  F --> L[Locks: BullMQ job locks,<br/>SET NX PX - always a TTL]
  C --> C2[Evicted: fine, app refetches]
  Q --> Q2[Never evicted: if they fill memory,<br/>every app's writes get OOM]
  L --> L2[Evicted: job runs twice<br/>or two syncs overlap]
  style L2 stroke:#c00,stroke-width:2px
```

No amount of TTL discipline protects the locks.

The fix is the policy, not the load: **queues and locks on an instance set to `noeviction`,
cache on one set to `allkeys-lru`** (module 7 §7.3). Until the split, setting the shared
instance to `noeviction` turns silent job/lock loss into loud OOM errors — at the cost of cache
writes failing instead of evicting old keys, so it requires TTLs on every cache key and sufficient
memory headroom. **Coordinate this across all teams first:** switching an instance shared by every
team from `volatile-lru` to `noeviction` will break any team whose cache `SET` calls do not catch
OOM errors and fail open.

## 3.4 Risks of sharing one instance

```mermaid
flowchart LR
  A1[App 1: cache grows] --> F[(Shared 1 GB full)]
  F --> A2[App 2: latency up]
  F --> A3[App 3: queue.add fails with OOM]
```

| Risk | What it looks like | Mitigation |
|------|-------------------|-----------|
| Noisy neighbor (memory) | App A's cache growth makes App B's queue fail with OOM | Per-team/app memory budget, TTLs, alerts per prefix |
| Noisy neighbor (CPU) | One app's `KEYS *`/big `HGETALL` raises latency for all | Ban O(N) commands, watch `SLOWLOG`, throttle scans (`-i 0.1`) |
| Key collisions | Two teams write `product:123` or share BullMQ's default `bull:` prefix | Mandatory unique prefix (`<team>:<app>:`) + explicit BullMQ `prefix` |
| Accidental wipe | Someone runs `FLUSHALL` in a script | One access policy per app without `@dangerous` (module 2 §2.4), disable Access Keys once migrated; never run scripts against shared prod |
| Connection exhaustion | `ERR max number of clients reached` (**C1 1 GB caps at 1,000 connections across all teams**) | One client per process, avoid N blocking connections per worker, set `connectionName: "<team>:<app>:<role>"`, per-team connection budgets |
| Blast radius | Instance restart/failover hits every team at once | Know which tier we're on; make jobs resumable |

**Proposal:** keep a shared org-wide ownership table whose memory budgets sum to **≤ 600 MB** and
connection budgets sum to **≤ 800** (leaving headroom below C1's 1,000-connection limit):

| Team | Prefix | Owner app | Type (cache/queue/lock) | Memory budget | Connection budget | TTL policy |
|------|--------|-----------|------------------------|---------------|-------------------|-----------|
| Integrations | `yotpo-sync:` | Yotpo sync | cache + locks | 80 MB | 20 | cache 1h ± jitter |
| Integrations | `{yotpo-sync}:` | Yotpo sync | queue | 30 MB | 20 | finished jobs expire after 24h |
| … | … | … | … | … | … | … |

## 3.5 Performance: what makes Redis slow

1. **O(N) commands on big keys** — the #1 cause. Check `SLOWLOG GET 25`.
2. **Too many round trips** — 10,000 sequential `GET`s at 1 ms each = 10 s. Use pipelines /
   `MGET`.
3. **Big values** — a 5 MB value blocks the thread while it's copied and sent.
4. **Expiry storms** — having many keys expire at once causes CPU spikes and a stampede on the
   source. Add TTL jitter.
5. **Fork pauses** — snapshots/replica syncs on a large dataset can pause briefly.
6. **Network / client side** — saturated bandwidth, a blocked Node.js event loop, or too few
   connections can look like "Redis is slow". Measure server-side (`SLOWLOG`) vs client-side.

## 3.6 Monitoring

### From Redis

```bash
INFO memory        # used_memory, used_memory_rss, mem_fragmentation_ratio, maxmemory, maxmemory_policy
INFO stats         # evicted_keys, expired_keys, keyspace_hits/misses, rejected_connections
INFO clients       # connected_clients, blocked_clients
INFO keyspace      # keys and keys-with-expiry per DB (check db1..db15 too — --scan defaults to db0)
SLOWLOG GET 25     # commands slower than slowlog-log-slower-than
LATENCY DOCTOR
MEMORY DOCTOR
```

Azure Cache for Redis disables `CONFIG`, `DEBUG`, `ACL`, `SAVE`/`BGSAVE` and a few others; use
the portal "Advanced settings" and Azure Monitor instead.

### Azure Monitor alerts we should have

| Metric | Alert when | Source |
|--------|-----------|--------|
| Used Memory Percentage | stays > 75% | Microsoft memory best practices ("scale up") |
| Server Load | high (keep < 80%) | Microsoft common alert rules / server-load best practices |
| 99th percentile latency | high vs baseline | Microsoft common alert rules |
| Cache Read / Cache Write (bandwidth) | near tier limit | Microsoft common alert rules |
| Evicted Keys | > 0 while queues/locks share the instance | Our addition: any eviction may have hit a job or lock |
| Connected Clients | > 70% of tier cap (700 on C1 1 GB) or trending up without traffic growth | Our addition: connection leak or org-wide exhaustion |
| Errors | any failover / dataloss type | Our addition: tells us when to check for lost jobs |

Look at these **overnight**: nightly jobs are when everyone writes at once.

## Hands-on

```bash
# Local lab only (needs --enable-debug-command, see README): simulate a full instance
redis-cli CONFIG SET maxmemory 5mb
redis-cli CONFIG SET maxmemory-policy noeviction
redis-cli DEBUG POPULATE 100000 key 100   # fill it
redis-cli SET one-more value              # -> OOM error
redis-cli CONFIG SET maxmemory-policy allkeys-lru
redis-cli SET one-more value              # -> OK, something was evicted
redis-cli INFO stats | grep evicted_keys
```

## Official references

- [Key eviction](https://redis.io/docs/latest/develop/reference/eviction/) · [Memory optimization](https://redis.io/docs/latest/operate/oss_and_stack/management/optimization/memory-optimization/) · [Diagnosing latency](https://redis.io/docs/latest/operate/oss_and_stack/management/optimization/latency/)
- [INFO](https://redis.io/docs/latest/commands/info/) · [MEMORY USAGE](https://redis.io/docs/latest/commands/memory-usage/) · [MEMORY DOCTOR](https://redis.io/docs/latest/commands/memory-doctor/) · [SLOWLOG](https://redis.io/docs/latest/commands/slowlog/)
- Azure: [Configure (reserved memory, eviction, unsupported commands)](https://learn.microsoft.com/azure/azure-cache-for-redis/cache-configure) · [Memory management](https://learn.microsoft.com/azure/azure-cache-for-redis/cache-best-practices-memory-management) · [Monitor (Managed Redis)](https://learn.microsoft.com/azure/redis/monitor-cache) · [Server load](https://learn.microsoft.com/azure/redis/best-practices-server-load)
- BullMQ: [Going to production](https://docs.bullmq.io/guide/going-to-production)

## Questions to bring back

1. How many MB does your app's prefix use today? Peak overnight?
2. Do any of your cache keys lack a TTL? Which of your keys are locks (always TTL'd, so
   `volatile-lru` can evict them)?
3. What does your app do when Redis returns an OOM error? (Test it locally.)
