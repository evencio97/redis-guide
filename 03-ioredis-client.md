# Module 3 — The ioredis v5 Client in Practice

**Goal:** know what ioredis 5.10.0 does between your `await redis.get(...)` and Redis — connecting,
queuing, retrying, reconnecting, pipelining — so that a Redis hiccup produces the behavior you
chose instead of the defaults you never read.

[Section 5.2](05-job-queues-and-scheduling.md#52-ioredis-client-setup-for-queues) builds its queue
settings on top of this module. Every snippet runs on Node.js 24 with the
[README](README.md#how-to-use-this-guide)'s `tsconfig`.

## 3.1 Where ioredis stands

| Version | Released | Notes |
|---------|----------|-------|
| **5.10.0** (ours) | Feb 2026 | Adds hash-field expiration commands (`HEXPIRE`… — Redis 7.4+, so unusable on 6.0) |
| 5.9.0 / 5.9.1 | Jan 2026 | Client-side timeout for blocking commands (`blockingTimeout`), opt-in since 5.9.1 |
| 5.11.1 | Jun 2026 | Latest 5.x. 5.11.0 fixes a `RangeError` from string accumulation in pipelines |
| 6.x | Jul 2026 → | Needs Node.js 20+; **RESP3 by default** (`protocol: 2` keeps v5 behavior) |

- The ioredis README: "For new projects, node-redis is the recommended client library", and
  ioredis maintenance is "done on a best-effort basis". Redis's migration page goes further and
  calls it deprecated. It is stable and widely used (BullMQ v6 still defaults to it, though v6 also
  added a `node-redis` v5+ adapter), so there's no emergency — but new services should consider
  node-redis ([section 3.13](#313-ioredis-vs-node-redis)).

## 3.2 Install, import, types

```bash
npm i ioredis@5            # ships its own types
npm rm @types/ioredis      # old v4 typings: remove them if present; they conflict
```

```ts
import { Redis, Cluster, type RedisOptions } from "ioredis"
```

Use the **named** import. The README says the default import (`import Redis from "ioredis"`)
"will be deprecated in the next major version".

## 3.3 Creating a client

```ts
import { Redis } from "ioredis"

const url = process.env.REDIS_URL // Azure Cache for Redis: rediss://:<access-key>@<name>.redis.cache.windows.net:6380
if (!url) throw new Error("REDIS_URL is required")

export const redis = new Redis(url, {
  connectionName: "integrations:yotpo-sync:api", // shows in CLIENT LIST: which team/app/role owns each connection
})
redis.on("error", (err) => logger.error({ err }, "redis error"))
```

- **It connects as soon as it's created** (unless `lazyConnect: true`, then on the first command
  or `await redis.connect()`).
- `rediss://` turns TLS on. Azure Cache for Redis has the non-TLS port 6379 disabled by default;
  use 6380. Azure Managed Redis uses port 10000.
- **One client per process**, created at startup and shared. Extra connections only where a
  connection is put in a special mode: blocking commands and Pub/Sub ([section 3.8](#38-connections-in-special-modes-blocking-commands-and-pubsub)), via
  `redis.duplicate()`, which copies the options.
- `connectionName` costs nothing and makes `CLIENT LIST` on the shared instance readable.

## 3.4 Connection lifecycle

```mermaid
stateDiagram-v2
  [*] --> connecting
  connecting --> connect: TCP/TLS up
  connect --> ready: AUTH, SELECT, ready check done
  ready --> close: socket lost
  close --> reconnecting: retryStrategy returns a delay
  reconnecting --> connecting
  close --> end: retryStrategy returns no number, or quit()/disconnect()
  end --> [*]
```

| Event | Meaning |
|-------|---------|
| `connect` | Socket connected; commands are not sent yet |
| `ready` | Commands flow. With `enableReadyCheck` (default) this waits until Redis has finished loading its data |
| `error` | A connection error. **Always attach a listener**: without one, ioredis prints `[ioredis] Unhandled error event` to stderr, outside your logger |
| `close` | Socket closed |
| `reconnecting` | A reconnect is scheduled (argument: delay in ms) |
| `end` | No more reconnects; the client is finished |

`redis.status` gives the current state (`"ready"`, `"reconnecting"`, `"end"`, …) — useful for a
health endpoint.

## 3.5 Reconnection, the offline queue and retries

This is where most surprises come from. What happens to `await redis.get("x")` while Redis is
unreachable:

```mermaid
flowchart TB
  C[Command issued] --> R{status ready?}
  R -- yes --> S[Sent to Redis]
  R -- no --> O{enableOfflineQueue?}
  O -- "false" --> E1[Rejected immediately]
  O -- "true (default)" --> Q[Held in memory]
  Q -- reconnected --> S
  Q -- "maxRetriesPerRequest reconnect attempts failed (default 20)" --> E2[Rejected: MaxRetriesPerRequestError]
  S -- "socket lost before the reply" --> RS{autoResendUnfulfilledCommands?}
  RS -- "true (default)" --> Q
```

| Option | Default | What it controls |
|--------|---------|------------------|
| `connectTimeout` | 10000 ms | Time allowed to establish the connection |
| `retryStrategy(times)` | `Math.min(times * 50, 2000)` | Delay before reconnect attempt `times`; return a non-number to stop reconnecting |
| `maxRetriesPerRequest` | 20 | Reconnect attempts a queued command waits through; `null` = wait forever |
| `enableOfflineQueue` | `true` | Queue commands while not ready (memory grows during an outage) |
| `enableReadyCheck` | `true` | Wait for Redis to finish loading before `ready` |
| `autoResendUnfulfilledCommands` | `true` | Re-send commands that had no reply when the socket dropped — **a non-idempotent command can run twice** |
| `reconnectOnError(err)` | `null` | Reconnect (and optionally resend) on specific Redis errors |
| `commandTimeout` | none | Reject a command with no reply after N ms. Don't set it on blocking connections ([section 5.2](05-job-queues-and-scheduling.md#52-ioredis-client-setup-for-queues)) |
| `socketTimeout` | none | Destroy the socket if no data arrives for N ms |
| `keepAlive` | 30000 ms (0 in older builds) | TCP keepalive initial delay; TCP keepalive probes do **not** reset Azure's 10-minute server-side idle timeout — send `PING` ([section 5.2](05-job-queues-and-scheduling.md#52-ioredis-client-setup-for-queues)) |
| `blockingTimeout` | off | Client-side safety net for blocking commands on a dead socket (5.9.1+) |

Pick a profile per use instead of living with the defaults:

| Use | Settings | Behavior during an outage |
|-----|----------|---------------------------|
| HTTP request path (cache reads) | `enableOfflineQueue: false`, `commandTimeout: 500` | Fails fast; the request falls back to the source |
| Producer (enqueue) | `enableOfflineQueue: false` | Enqueue fails immediately; the caller decides (retry, 503, outbox) |
| Worker / blocking consumer | `maxRetriesPerRequest: null` | Waits through the outage and resumes |

After an Azure failover the old primary can briefly answer as a read-only replica. Reconnect on
`READONLY` so writes go to the new primary (the README's example):

```ts
const redis = new Redis(url, {
  reconnectOnError: (err) => err.message.startsWith("READONLY"), // true = reconnect
})
```

## 3.6 Commands and replies

- Method names are lowercase (`hset`, `zrangebyscore`). Arguments are flattened and sent as
  strings: `redis.set("k", 100, "EX", 60)`.
- Commands without a method (e.g. something newer than 5.10.0) go through
  `redis.call("COMMAND", ...args)`.

Replies are close to what Redis sends, with a few traps:

| Call | Reply | Trap |
|------|-------|------|
| `get` on a missing key | `null` | — |
| `hgetall` on a missing key | `{}` | **Not `null`**: check `Object.keys(h).length` |
| `set(k, v, "NX")` when the key exists | `null` (otherwise `"OK"`) | Compare with `"OK"` |
| `incr`, `exists`, `del`, `sadd` | `number` | — |
| `zscore`, `hget` of a number | `string \| null` | Check for `null`, then parse it yourself |
| `getBuffer`, `hgetallBuffer`, … | `Buffer` | Use for binary or compressed values |

## 3.7 Pipelines, transactions and auto-pipelining

A pipeline sends many commands in one round trip ([section 2.6](02-data-structures.md#26-implementation-best-practices)). **`exec()` does not reject when
one command fails** — every result is an `[error, value]` pair, and errors must be checked:

```ts
const results = await redis.pipeline().set("a", "1").incr("a").hincrby("a", "f", 1).exec()
for (const [err] of results ?? []) {
  if (err) throw err // the HINCRBY here fails with WRONGTYPE; SET and INCR still ran
}
```

`multi()` has the same shape and adds atomicity. `exec()` **rejects** (`EXECABORT`) if a command
was rejected while queuing, and **returns `null`** if a `WATCH`ed key changed.

**Auto-pipelining** is off by default (`enableAutoPipelining: false`): ioredis sends commands to
the server one by one, and later commands wait in the send queue. With
`enableAutoPipelining: true`, every command issued in the same event-loop iteration goes out in
one automatic pipeline, with no other code change — the README reports 35–50% more throughput in
its benchmarks. Turn it on for request-path clients; benchmark before and after.

## 3.8 Connections in special modes: blocking commands and Pub/Sub

- **Blocking commands** (`brpoplpush`, `blpop`, `xreadgroup … BLOCK`) hold the connection until
  they return; every other command on that client waits behind them. Give each blocking consumer
  its own connection ([section 5.2](05-job-queues-and-scheduling.md#52-ioredis-client-setup-for-queues)).
- **Pub/Sub:** after `subscribe`, a RESP2 connection accepts only (un)subscribe commands and
  `PING`. Subscribe on `redis.duplicate()`. ioredis re-subscribes automatically after a reconnect
  (`autoResubscribe`); messages published while disconnected are lost — Pub/Sub has no delivery
  guarantee, so don't use it for jobs.

```ts
const sub = redis.duplicate()
await sub.subscribe("yotpo-sync:invalidate")
sub.on("message", (channel, message) => cache.delete(message))
```

## 3.9 Iterating keys without blocking Redis

`scanStream` wraps `SCAN` in a Node.js stream; `for await` reads one batch at a time:

```ts
const stream = redis.scanStream({ match: "yotpo-sync:*", count: 1000 })
for await (const batch of stream) {
  const keys: string[] = batch
  if (keys.length > 0) await redis.unlink(...keys)
}
```

`SCAN` can return the same key twice (and may miss keys added or removed mid-iteration), and
`count` is only a hint. `hscanStream`, `sscanStream` and `zscanStream` do the same for one big key.

## 3.10 `keyPrefix`: convenient, with limits

`new Redis(url, { keyPrefix: "yotpo-sync:" })` adds the prefix to every key argument
automatically. The README lists what it does **not** cover:

- patterns: `KEYS`, `SCAN … MATCH` (write the full pattern yourself);
- replies: key names returned by commands come back with the prefix;
- keys a Lua script builds itself (only keys passed in `KEYS` get the prefix).

BullMQ doesn't support ioredis `keyPrefix` (use its own `prefix` option). For our code, a small
key-builder helper ([section 2.4](02-data-structures.md#24-key-naming-conventions)) is clearer than `keyPrefix` and works the same everywhere.

## 3.11 Authentication on Azure

- **Access key:** in the URL (`rediss://:<key>@host:6380`) or `password`. Rotating the key needs
  a restart or reconnect with the new value.
- **Microsoft Entra ID** (needed for per-app data access policies, [section 2.4](02-data-structures.md#24-key-naming-conventions)): username = the
  object ID of the managed identity or service principal, password = an Entra token (scope
  `https://redis.azure.com/.default`). Tokens expire: Microsoft requires sending a new one **at
  least 3 minutes before expiry** with `AUTH`, or the connection is dropped.

  ioredis has no built-in refresh, and Microsoft links no ioredis sample (its Node.js sample uses
  node-redis with `@redis/entraid`, which renews tokens automatically). The pattern below follows
  the ioredis 5.10.0 source: every reconnect re-reads the credentials from `client.options`, and
  `duplicate()` copies the current `options`.

  ```ts
  import { DefaultAzureCredential } from "@azure/identity"
  import { type Redis } from "ioredis"

  const credential = new DefaultAzureCredential()

  // Create clients with { username: objectId, lazyConnect: true }, call this once, then connect()
  // them: the first call only sets the password; later calls also re-AUTH live connections.
  // Keep Pub/Sub subscribers in a separate array: under RESP2, Redis rejects AUTH on a subscribed
  // connection ("not allowed in this context"), so subscribers must reconnect after updating password
  // (or use RESP3 / node-redis + @redis/entraid). Blocking clients must use finite block timeouts.
  async function refreshRedisToken(
    clients: Redis[],
    subscribers: Redis[],
    objectId: string,
  ): Promise<void> {
    let nextRefreshMs = 30_000 // retry quickly if this attempt fails
    try {
      const { token, expiresOnTimestamp } = await credential.getToken("https://redis.azure.com/.default")
      // Refresh in parallel so a blocking consumer can't stall other clients.
      const results = await Promise.allSettled(
        clients.map(async (client) => {
          client.options.password = token // used by the next reconnect and by later duplicate()s
          if (client.status === "ready") await client.auth(objectId, token)
        }),
      )
      for (const r of results) {
        if (r.status === "rejected") logger.error({ err: r.reason }, "redis client re-AUTH failed")
      }
      for (const sub of subscribers) {
        sub.options.password = token
        if (sub.status === "ready") sub.disconnect(true) // reconnects with new token & autoResubscribe
      }
      nextRefreshMs = Math.max(expiresOnTimestamp - Date.now() - 5 * 60_000, 30_000)
    } catch (err) {
      logger.error({ err }, "redis token refresh failed")
    } finally {
      // Always reschedule in finally so a single transient error never stops future refreshes.
      setTimeout(() => void refreshRedisToken(clients, subscribers, objectId), nextRefreshMs).unref()
    }
  }
  ```

  Every non-subscriber connection must be in `clients` (including blocking `duplicate()`s with
  finite timeouts), and every RESP2 Pub/Sub subscriber in `subscribers`. Note that reconnecting a
  subscriber can miss messages published during the brief reconnect window — another reason to
  prefer `node-redis` + `@redis/entraid` (or RESP3) when using Entra ID with Pub/Sub.

## 3.12 Shutdown, debugging, testing

- **Shutdown:** stop taking work, then `await redis.quit()` — it waits for pending replies.
  `redis.disconnect()` drops the socket immediately (pending commands fail). Close workers before
  the connections they use.
- **Debug logs:** `DEBUG=ioredis:* node app.js` prints connection and command activity.
- **Testing:** prefer a real Redis in Docker ([README](README.md#how-to-use-this-guide)) — same commands, same Lua, same errors.
  `ioredis-mock` is fine for pure unit tests but doesn't reproduce timing, reconnects or every
  command.

## 3.13 ioredis vs node-redis

| | ioredis 5.10 | node-redis 5.x |
|--|--------------|----------------|
| Status | Stable, best-effort maintenance | Redis's recommended Node.js client |
| Connecting | On construction | Explicit `await client.connect()` |
| Command style | Lowercase, positional: `set("k", 1, "EX", 10)` | Uppercase or camelCase, option objects: `set("k", "1", { EX: 10 })` |
| Raw commands | `call()` | `sendCommand()` |
| Auto-pipelining | Opt-in (`enableAutoPipelining`) | Commands in the same tick are pipelined |
| Pipeline / transaction | `pipeline()` / `multi()` | `multi().execAsPipeline()` / `multi().exec()` |
| Isolated connections (blocking, `WATCH`) | `duplicate()` | `duplicate()`, `createClientPool()` |
| Lua scripts | `defineCommand` | `scripts` option with `defineScript` |
| Key iteration | `scanStream()` (stream) | `scanIterator()` (async iterator) |
| Keep-alive `PING` | Do it yourself | `pingInterval` option (its docs: "Useful with Azure Cache for Redis") |
| Azure Entra ID | Refresh and `AUTH` yourself | `@redis/entraid` |
| Cluster | `new Cluster(...)` | `createCluster(...)` |
| RESP3 | v6 default | Opt-in (`RESP: 3`) |
| Queue library | BullMQ v6 default (optional peer dep) | BullMQ v6 supported via `createNodeRedisClient` |

**Recommendation:** keep ioredis in existing services. For new services — including those adopting
BullMQ v6 — prefer node-redis (you also get built-in `pingInterval` and `@redis/entraid`); Redis
publishes a [migration guide](https://redis.io/docs/latest/develop/clients/nodejs/migration/). The
concepts in this guide — one client per process, separate blocking connections, offline-queue
choices, pipelining, idle `PING` — apply to both.

## Hands-on

Use the [README](README.md#how-to-use-this-guide) lab containers.

1. Create a client with default options, stop the container (`docker stop redis-lab`), and fire
   `get` every second. Watch the `reconnecting` events, then the `MaxRetriesPerRequestError`
   after ~20 attempts. Repeat with `enableOfflineQueue: false` and with
   `maxRetriesPerRequest: null`.
2. Run the [section 3.7](#37-pipelines-transactions-and-auto-pipelining) pipeline and confirm `SET` and `INCR` applied even though `HINCRBY` failed.
3. Fire 10,000 concurrent `get`s with and without `enableAutoPipelining`; compare the time.
4. Run a `brpoplpush` with a 30 s timeout and a `get` on the same client; then on a
   `duplicate()`.

## Official references

- ioredis: [README](https://github.com/redis/ioredis#readme) (options, auto-reconnect, offline queue, auto-pipelining, transparent key prefixing, blocking command timeout) · [Changelog](https://github.com/redis/ioredis/blob/main/CHANGELOG.md) · [Redis's ioredis guide](https://redis.io/docs/latest/develop/clients/ioredis/)
- node-redis: [Guide](https://redis.io/docs/latest/develop/clients/nodejs/) · [Production usage](https://redis.io/docs/latest/develop/clients/nodejs/produsage/) · [Migrate from ioredis](https://redis.io/docs/latest/develop/clients/nodejs/migration/)
- node-redis: [Client configuration](https://github.com/redis/node-redis/blob/master/docs/client-configuration.md) (`pingInterval`) · [Entra ID with `@redis/entraid`](https://redis.io/docs/latest/develop/clients/nodejs/amr/)
- Azure: [Connection resilience](https://learn.microsoft.com/azure/azure-cache-for-redis/cache-best-practices-connection) · [Microsoft Entra ID authentication](https://learn.microsoft.com/azure/azure-cache-for-redis/cache-azure-active-directory-for-authentication)
