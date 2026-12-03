# Redis in Practice — Internals, Trade-offs and Job Processing

A training guide for developers who **already use Redis** and want to understand what happens
inside it, where it breaks, and when another tool (PostgreSQL, Azure Service Bus) is the better
choice.

It is written for our teams' real setup:

- TypeScript / Node.js services on Azure
- **One shared 1 GB Azure Cache for Redis instance used by all teams**
- Redis used mainly to **coordinate sync tasks**: job queues, scheduled/nightly jobs, and
  preventing the same task from running twice at the same time
- PostgreSQL and Snowflake also available

## How to use this guide

Each module is one session (~60–90 min): read the module, run the snippets against a local Redis,
then discuss the "Questions to bring back" at the end of the module against your own services.

```bash
# Local Redis for every exercise (never practice on the shared instance).
# Internals and memory demos (modules 1–3): current Redis, port 6379.
# DEBUG is disabled by default since Redis 7.0; "local" enables it for the lab only.
docker run -d --name redis-lab -p 6379:6379 redis:8.12 redis-server --enable-debug-command local
# Queue and lock exercises (modules 4–6): the version production most likely runs, port 6390.
# Commands newer than 6.0 (BLMOVE, LMOVE, GETDEL, XAUTOCLAIM, EXPIRE NX, HEXPIRE, DELEX) fail here,
# exactly as they would in production.
docker run -d --name redis-lab-6 -p 6390:6379 redis:6.0
docker exec -it redis-lab redis-cli
```

Snippets are written in TypeScript for Node.js 24 using [`ioredis`](https://github.com/redis/ioredis)
5.x, because that is the client our existing services use. Note that [`bullmq`](https://docs.bullmq.io)
v6 also supports [`node-redis`](https://redis.io/docs/latest/develop/clients/nodejs/) v5+ (via
`createNodeRedisClient`), and Redis recommends `node-redis` for new projects. The ideas apply to
any client.

Lab project setup (`npm i ioredis @types/node`, `"type": "module"` in `package.json` so snippets
can use top-level `await`):

```json
{
  "compilerOptions": {
    "target": "es2024",
    "module": "nodenext",
    "strict": true,
    "noUncheckedIndexedAccess": true,
    "types": ["node"]
  }
}
```

`"types": ["node"]` is required: since TypeScript 6.0, `types` defaults to `[]`, so `process` and
`node:` imports don't type-check without it. TypeScript 7 removes the options 6.0 deprecated
(`esModuleInterop: false`, `moduleResolution: node10`, `baseUrl`), so don't copy them from older
projects.

**Sources.** Every technical claim is based on official documentation — redis.io, the Redis
source/config (`redis.conf`), docs.bullmq.io, Microsoft Learn and postgresql.org — linked at the
end of each module. Memory figures marked "measured" were taken on Redis 8.12 with default
config; re-measure on our own version before relying on them. Production instances on Azure may
run an older Redis version than the lab: check `INFO server` and the version notes in each module.

## Modules

| #  | Module | Answers the question |
|----|--------|----------------------|
| 1  | [Fundamentals & internals](01-fundamentals.md) | How does Redis actually work? What are its pros and cons? |
| 2  | [Data structures & best practices](02-data-structures.md) | Which structure should I use, and what does each cost? |
| 3  | [Memory & performance on a shared 1 GB instance](03-memory-and-performance.md) | Why is memory the first thing that breaks, and how do I measure it? |
| 4  | **[Job queues & scheduling](04-job-queues-and-scheduling.md)** | How does a Redis queue work inside, how do I run nightly jobs safely, and should we adopt BullMQ? |
| 5  | **[Concurrency & distributed locks](05-concurrency-and-locks.md)** | How do I stop two sync runs from overlapping — correctly? |
| 6  | [Reliability & error handling](06-reliability.md) | Retries, idempotency, recovery and observability |
| 7  | [Architecture: Redis vs PostgreSQL vs Service Bus](07-architecture-decisions.md) | Where should this data / workload live? |
| 8  | [Practical workshop](08-workshop.md) | Apply everything to scenarios from our own systems |
| 9  | [The ioredis v5 client in practice](09-ioredis-client.md) — **do it after module 2** | What does our client do on connect, outage, retry and reconnect? How does it compare with node-redis? |

Modules 4 and 5 are the core of the team's day-to-day work; if time is short, do 1, 3, 9, 4, 5, 7.
Module 9 is numbered last only to keep the other module numbers stable: take it right after module 2.

## The ten rules (if you only read one page)

1. **Redis executes commands on one thread.** One slow command (`KEYS *`, `HGETALL` on a huge
   hash, a long Lua script) blocks *every* application on the shared instance.
2. **Everything lives in RAM.** 1 GB is small and shared across all teams — every key you add is
   taken from another team's budget.
3. **Every cache key gets a TTL.** No exceptions. Queue/lock keys get cleanup rules instead.
4. **Prefix every key with the team/app name** (`yotpo-sync:product:123` or
   `<team>:<app>:product:123`) and **never leave BullMQ's default `bull` prefix**. The instance is
   shared.
5. **Never run `KEYS`, `FLUSHDB`, or `FLUSHALL` on the shared instance.** Use `SCAN`. Better: a
   per-app access policy that blocks them (module 2 §2.4).
6. **A Redis lock is a hint, not a guarantee.** Make the protected work idempotent anyway.
7. **A queued job can run more than once** (stalled-job recovery, failover). Design for it.
8. **Clean up finished jobs** (`removeOnComplete` and `removeOnFail` — both capped by `count` as
   well as `age` — in BullMQ; `EXPIRE` or trimming in a custom queue). Completed or failed jobs kept
   forever are a slow memory leak.
9. **Redis is not the system of record.** If losing it would lose business data, that data
   belongs in PostgreSQL.
10. **Measure before you argue.** `MEMORY USAGE`, `INFO memory`, `SLOWLOG GET`, Azure metrics.

## Before session 1 — find out about our instance

These answers change several recommendations in the guide. Collect them first:

- [ ] Azure tier (Basic / Standard / Premium) — **Basic has no replica and no SLA: a restart or
      patch loses all data, including queued jobs and locks**
- [ ] Redis version (`INFO server` → `redis_version`). Microsoft's docs list 6.0 as the only
      version for Azure Cache for Redis Basic/Standard/Premium, so **this guide assumes 6.0 until
      we confirm it**. 6.0 is below BullMQ's recommended 6.2 and lacks several commands used in
      this guide (`BLMOVE`/`LMOVE`/`GETDEL` 6.2, `HEXPIRE` 7.4, `DELEX` 8.4)
- [ ] `maxmemory-policy` (Azure default is `volatile-lru`), `maxmemory-reserved` and
      `maxfragmentationmemory-reserved` (10% each by default)
- [ ] Which teams/apps use the instance, which key prefixes and logical DBs (`INFO keyspace`) they
      own, and roughly how much memory and how many connections (`INFO clients` vs. C1's 1,000 max)
      each uses
- [ ] How each app queues jobs: a library (BullMQ, Bull, …, and its version) or our own code on
      ioredis. Search `package.json` for `bullmq`/`bull`, and the code for `brpoplpush`,
      `rpoplpush`, `blmove` or `xreadgroup`. BullMQ users: do the logs show
      `IMPORTANT! Eviction policy is ...`?
- [ ] ioredis version per app (`npm ls ioredis`)
- [ ] Is persistence enabled? (Premium only: RDB, AOF in preview)
- [ ] Current "Used Memory %" and "Server Load" peaks in Azure Monitor, especially overnight

## Platform note: Azure Cache for Redis is being retired

Microsoft is retiring Azure Cache for Redis. Basic, Standard and Premium retire on
**September 30, 2028** and are disabled from October 1, 2028. New cache creation was blocked for
new customers on April 1, 2026, and for **existing customers on October 1, 2026**. The replacement
is **Azure Managed Redis** (Redis 7.4, clustered by default). **Any new instance — including the
queue/cache split in module 7 — has to be Azure Managed Redis**, and the migration is a good moment
to fix key naming, memory budgets, eviction policy and the Redis version gap.
Sources: [retirement FAQ](https://learn.microsoft.com/azure/azure-cache-for-redis/retirement-faq) ·
[what's new](https://learn.microsoft.com/azure/azure-cache-for-redis/cache-whats-new).

## Official documentation

Each module ends with its official references. Entry points: [Redis docs](https://redis.io/docs/latest/) ·
[Azure Cache for Redis](https://learn.microsoft.com/azure/azure-cache-for-redis/) · [BullMQ docs](https://docs.bullmq.io).
