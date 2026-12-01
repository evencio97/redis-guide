# Module 8 — Practical Workshop

**Goal:** apply modules 1–7 to scenarios from our own systems. Work in pairs, 20–30 minutes per
case, then present the answer in 5 minutes. Each case lists what a good answer covers — read it
*after* you've tried.

## Case A — Thousands of Yotpo product keys

> An app caches every Yotpo product as `product:<id>` with the full API JSON and no TTL. There
> are 80,000 products today and the catalogue is growing.

1. Estimate the memory used (use `MEMORY USAGE` on a sample locally).
2. What share of the shared instance is that? What happens when it grows 3×?
3. Propose a design.

<details><summary>A good answer covers</summary>

- Measured: 100k × 4 KB keys = 397 MB, so 80k ≈ 320 MB — over half of the ~600 MB we can plan
  with (module 3); 3× doesn't fit at all.
- No TTL under `volatile-lru` = never evicted → pushes every app towards OOM.
- Missing app prefix → collision risk with other apps.
- Design: products in a PostgreSQL table (queryable, durable); Redis caches only the hot subset,
  only the needed fields, `yotpo-sync:` prefix, TTL with jitter. Estimate after: < 30 MB.
</details>

## Case B — Many nightly jobs

> Six apps each run 3–5 jobs at 00:00 using `node-cron` inside the app. Some services run with
> 2 replicas. Sometimes jobs run twice; sometimes Redis memory spikes to 95% around midnight.

<details><summary>A good answer covers</summary>

- `node-cron` per replica = duplicated runs → move to one scheduler (BullMQ `upsertJobScheduler`,
  or Azure Functions timer) that enqueues one job per tick.
- Stagger start times; fan out into small jobs; set retention so completed jobs don't pile up.
- Deterministic `jobId` per run date to absorb duplicate triggers.
- Alert on memory, and on "expected job didn't run".
</details>

## Case C — Two processes must never run the same sync at the same time

> The "full store sync" takes 10–40 minutes. It's triggered nightly and also manually from an
> admin button. Overlapping runs have produced duplicated records.

<details><summary>A good answer covers</summary>

- Layers: fixed `jobId` dedup → its own queue with global concurrency 1 → idempotent writes.
- Duplicated records = writes aren't idempotent: add a unique constraint + upsert in PostgreSQL.
- If the sync runs outside a queue: `withLock` with TTL ~30 s and a watchdog, not 40 min; abort
  the work if the lock is lost.
- Since the data is in PostgreSQL, an advisory lock is a valid alternative with no TTL race.
- Manual trigger while running → return "already running" instead of starting.
</details>

## Case D — A job fails halfway

> A sync processes 200 pages from an API. It fails at page 140 with a 503. On retry it starts
> again from page 1, and sometimes hits the API quota.

<details><summary>A good answer covers</summary>

- Checkpoint the cursor (job data or PostgreSQL) and resume from it.
- Retry only transient errors with exponential backoff + jitter; `UnrecoverableError` for 4xx.
- Worker `limiter` to stay under quota; respect `Retry-After`.
- Better: fan out one job per page, each idempotent and retryable on its own.
</details>

## Case E — The shared 1 GB instance

> Five apps share the instance. Used memory sits at 78%. Last month a queue in app 3 started
> failing with OOM errors, caused by a cache growth in app 1.

<details><summary>A good answer covers</summary>

- Inventory: prefix ownership table, MB per prefix, keys without TTL, BullMQ retention.
- Quick wins: TTLs, retention, store less per key.
- Explain the eviction-policy conflict (cache vs queue) and why it caused app 3's failure.
- Medium term: split queue/lock instance (`noeviction`) from cache instance (`allkeys-lru`);
  new instances on Azure Managed Redis (clustered → hash-tag BullMQ prefixes).
- Alert when Used Memory stays above 75% (Microsoft's scale-up guidance).
</details>

## Case F — Redis or Azure Service Bus?

> A new integration receives order events from a partner's webhook. Each order must be processed
> exactly once in business terms, in order per customer, and none may be lost.

<details><summary>A good answer covers</summary>

- Must-not-lose + ordered per customer → Service Bus with sessions (session id = customer id),
  built-in DLQ and duplicate detection.
- Business "exactly once" = at-least-once delivery + idempotent processing (order id unique
  constraint).
- Redis/BullMQ would need a reliable tier, `noeviction`, and custom ordering — possible but
  riskier on the shared instance.
- Cost and complexity comparison; local dev story.
</details>

## Case G — Same problem, different structures

> Track which of 50,000 products were synced today and when.

Compare: 50k string keys, one big hash, bucketed hashes, a sorted set (score = timestamp), a
PostgreSQL column. Measure memory locally for each and discuss the read patterns each supports
("was product X synced?", "which weren't synced?", "synced in the last hour?").

<details><summary>A good answer covers</summary>

- Sorted set answers "synced in the last hour" with `ZRANGEBYSCORE`; strings/hashes can't.
- "Which weren't synced?" needs the full product list → PostgreSQL is the natural home.
- Memory numbers from `MEMORY USAGE`, with the encoding seen in `OBJECT ENCODING`.
</details>

## Capstone: the evolving sample project

Build one small TypeScript service (`redis-lab`) across the program, adding one piece per module:

| After module | Add |
|--------------|-----|
| 1–2 | Docker Compose with Redis, ioredis client, product cache with TTL + prefix |
| 3 | A `/stats` endpoint reporting `INFO memory` and memory per prefix |
| 4 | BullMQ queue: nightly scheduler → fan-out per product (`addBulk`) → worker |
| 5 | `withLock` around the full sync; demo of overlap with and without it |
| 6 | Retries, `UnrecoverableError`, checkpointing, run history in PostgreSQL |
| 7 | Move product storage to PostgreSQL; Redis keeps only the hot cache |
| 8 | Each pair presents one case solved in the project |

## Deliverable

Each developer ends the program with a **one-page recommendation** (template in module 7.5) for
one real improvement in their own app — measured before, with a measurable target after.
