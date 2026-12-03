# Redis in Practice — Internals, Trade-offs and Job Processing

## How to use this guide

```bash
# Local Redis for every exercise (never practice on the shared instance).
# Internals, client and memory demos (modules 1–4): current Redis, port 6379.
# DEBUG is disabled by default since Redis 7.0; "local" enables it for the lab only.
docker run -d --name redis-lab -p 6379:6379 redis:8.12 redis-server --enable-debug-command local
# Queue, lock and reliability exercises (modules 5–7): the version production most likely runs, port 6390.
# Commands newer than 6.0 (BLMOVE, LMOVE, GETDEL, XAUTOCLAIM, EXPIRE NX, HEXPIRE, DELEX) fail here,
# exactly as they would in production.
docker run -d --name redis-lab-6 -p 6390:6379 redis:6.0
docker exec -it redis-lab redis-cli
```

Snippets are written in TypeScript for Node.js 24 using [`ioredis`](https://github.com/redis/ioredis)
5.x. Note that [`bullmq`](https://docs.bullmq.io) v6 also supports [`node-redis`](https://redis.io/docs/latest/develop/clients/nodejs/) v5+ (via
`createNodeRedisClient`), and Redis recommends `node-redis` for new projects. The ideas apply to any client.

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

## Modules

| #  | Module | Answers the question |
|----|--------|----------------------|
| 1  | [Fundamentals & internals](01-fundamentals.md) | How does Redis actually work? What are its pros and cons? |
| 2  | [Data structures & best practices](02-data-structures.md) | Which structure should I use, and what does each cost? |
| 3  | [The ioredis v5 client in practice](03-ioredis-client.md) | What does our client do on connect, outage, retry and reconnect? How does it compare with node-redis? |
| 4  | [Memory & performance on a shared 1 GB instance](04-memory-and-performance.md) | Why is memory the first thing that breaks, and how do I measure it? |
| 5  | **[Job queues & scheduling](05-job-queues-and-scheduling.md)** | How does a Redis queue work inside, how do I run nightly jobs safely, and should we adopt BullMQ? |
| 6  | **[Concurrency & distributed locks](06-concurrency-and-locks.md)** | How do I stop two sync runs from overlapping — correctly? |
| 7  | [Reliability & error handling](07-reliability.md) | Retries, idempotency, recovery and observability |
| 8  | [Architecture: Redis vs PostgreSQL vs Service Bus](08-architecture-decisions.md) | Where should this data / workload live? |
| 9  | [Practical workshop](09-workshop.md) | Apply everything to scenarios from our own systems |

## The ten rules

1. **Redis executes commands on one thread.** One slow command (`KEYS *`, `HGETALL` on a huge
   hash, a long Lua script) blocks *every* application on the shared instance.
2. **Everything lives in RAM.** 1 GB is small and shared across all teams — every key you add is
   taken from another team's budget.
3. **Every cache key gets a TTL.** No exceptions. Queue/lock keys get cleanup rules instead.
4. **Prefix every key with the team/app name** (`yotpo-sync:product:123` or
   `<team>:<app>:product:123`) and **never leave BullMQ's default `bull` prefix**. The instance is
   shared.
5. **Never run `KEYS`, `FLUSHDB`, or `FLUSHALL` on the shared instance.** Use `SCAN`. Better: a
   per-app access policy that blocks them ([section 2.4](02-data-structures.md#24-key-naming-conventions)).
6. **A Redis lock is a hint, not a guarantee.** Make the protected work idempotent anyway.
7. **A queued job can run more than once** (stalled-job recovery, failover). Design for it.
8. **Clean up finished jobs** (`removeOnComplete` and `removeOnFail` — both capped by `count` as
   well as `age` — in BullMQ; `EXPIRE` or trimming in a custom queue). Completed or failed jobs kept
   forever are a slow memory leak.
9. **Redis is not the system of record.** If losing it would lose business data, that data
   belongs in PostgreSQL.
10. **Measure before you argue.** `MEMORY USAGE`, `INFO memory`, `SLOWLOG GET`, Azure metrics.
