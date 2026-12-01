# Redis in Practice — Internals, Trade-offs and Job Processing

A training guide for developers who **already use Redis** and want to understand what happens
inside it, where it breaks, and when another tool (PostgreSQL, Azure Service Bus) is the better
choice.

It is written for this team's real setup:

- TypeScript / Node.js services on Azure
- **One shared Azure Cache for Redis instance, 1 GB, used by many applications**
- Redis used mainly to **coordinate sync tasks**: job queues, scheduled/nightly jobs, and
  preventing the same task from running twice at the same time
- PostgreSQL and Snowflake also available

## How to use this guide

Each module is one session (~60–90 min): read the module, run the snippets against a local Redis,
then discuss the "Questions to bring back" at the end of the module against your own services.

```bash
# Local Redis for every exercise (never practise on the shared instance).
# DEBUG is disabled by default since Redis 7.0; "local" enables it for the lab only.
docker run -d --name redis-lab -p 6379:6379 redis:8.12 redis-server --enable-debug-command local
docker exec -it redis-lab redis-cli
```

Snippets use [`ioredis`](https://github.com/redis/ioredis) because [`bullmq`](https://docs.bullmq.io)
is built on it. For new non-queue code Redis recommends
[`node-redis`](https://redis.io/docs/latest/develop/clients/nodejs/). The ideas apply to any client.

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
| 4  | **[Job queues & scheduling](04-job-queues-and-scheduling.md)** | How does a Redis queue work inside, and how do I run nightly jobs safely? |
| 5  | **[Concurrency & distributed locks](05-concurrency-and-locks.md)** | How do I stop two sync runs from overlapping — correctly? |
| 6  | [Reliability & error handling](06-reliability.md) | Retries, idempotency, recovery and observability |
| 7  | [Architecture: Redis vs PostgreSQL vs Service Bus](07-architecture-decisions.md) | Where should this data / workload live? |
| 8  | [Practical workshop](08-workshop.md) | Apply everything to scenarios from our own systems |

Modules 4 and 5 are the core of the team's day-to-day work; if time is short, do 1, 3, 4, 5, 7.

## Focus by person

| Developer | Start with | Then go deep on |
|-----------|-----------|-----------------|
| Cicero Monteiro | 1, 2 | 6, 8 |
| Vini Zanovelli | 1, 2 | 4, 6 (and read your queue library's source alongside module 4) |
| Frederico Reis | 3 | 7 (Redis vs PostgreSQL), workshop case A |
| Lukas Ferreira Machado | 4, 5 | 7 (Redis vs Service Bus), workshop cases C and F |
| Tuiakys Cunha | 1, 2 | Session recordings + diagrams in each module |

## The ten rules (if you only read one page)

1. **Redis executes commands on one thread.** One slow command (`KEYS *`, `HGETALL` on a huge
   hash, a long Lua script) blocks *every* application on the shared instance.
2. **Everything lives in RAM.** 1 GB is small and shared — every key you add is taken from
   another team's budget.
3. **Every cache key gets a TTL.** No exceptions. Queue/lock keys get cleanup rules instead.
4. **Prefix every key with the app name** (`yotpo-sync:product:123`). The instance is shared.
5. **Never `KEYS`, `FLUSHDB`, `FLUSHALL` on the shared instance.** Use `SCAN`. Better: a per-app
   access policy that blocks them (module 2 §2.4).
6. **A Redis lock is a hint, not a guarantee.** Make the protected work idempotent anyway.
7. **A queued job can run more than once** (stalled-job recovery, failover). Design for it.
8. **Configure job retention** (`removeOnComplete` / `removeOnFail`). Completed jobs kept
   forever are a slow memory leak.
9. **Redis is not the system of record.** If losing it would lose business data, that data
   belongs in PostgreSQL.
10. **Measure before you argue.** `MEMORY USAGE`, `INFO memory`, `SLOWLOG GET`, Azure metrics.

## Before session 1 — find out about our instance

These answers change several recommendations in the guide. Collect them first:

- [ ] Azure tier (Basic / Standard / Premium) — **Basic has no replica and no SLA: a restart or
      patch loses all data, including queued jobs and locks**
- [ ] Redis version (`INFO server` → `redis_version`). Azure Cache for Redis runs 6.0, below
      BullMQ's supported 6.2 baseline — and without several commands used in this guide
      (`BLMOVE` 6.2, `HEXPIRE` 7.4, `DELEX` 8.4)
- [ ] `maxmemory-policy` (Azure default is `volatile-lru`), `maxmemory-reserved` and
      `maxfragmentationmemory-reserved` (10% each by default)
- [ ] Which apps use the instance, which key prefixes they own, and roughly how much memory each uses
- [ ] Which queue library and version (BullMQ v5/v6, Bull, custom) each app uses, and whether its
      logs show `IMPORTANT! Eviction policy is ...`
- [ ] Is persistence enabled? (Premium only: RDB, AOF in preview)
- [ ] Current "Used Memory %" and "Server Load" peaks in Azure Monitor, especially overnight

## Platform note: Azure Cache for Redis is being retired

Microsoft is retiring Azure Cache for Redis. Basic, Standard and Premium retire on
**September 30, 2028** and are disabled from October 1, 2028. New Azure customers can no longer
create them; existing customers still can until retirement. The replacement is
**Azure Managed Redis** (Redis 7.4, clustered by default). Any plan for "a dedicated instance"
(module 7) should target Azure Managed Redis, and the migration is a good moment to fix key
naming, memory budgets, eviction policy and the Redis version gap.
Sources: [retirement FAQ](https://learn.microsoft.com/azure/azure-cache-for-redis/retirement-faq) ·
[what's new](https://learn.microsoft.com/azure/azure-cache-for-redis/cache-whats-new).

## Official documentation

Each module ends with its official references. Entry points: [Redis docs](https://redis.io/docs/latest/) ·
[Azure Cache for Redis](https://learn.microsoft.com/azure/azure-cache-for-redis/) · [BullMQ docs](https://docs.bullmq.io).
