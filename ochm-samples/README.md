# ochm-samples

Real-world uses of `ObservableConcurrentHashMap` (ochm). Each sample is a small, self-contained
class with a deterministic test (`src/test`, manual clock), and a live demo in
`switchx.research.samples.Demos`.

```bash
./run.sh                    # all demos, real clock, TTLs of a few seconds
./run.sh sessions dedup     # some of them
mvn -pl ochm-samples -am test   # from the project root: the samples' tests
```

| Sample | Real-world problem | ochm features it shows |
|---|---|---|
| [`sessions/SessionStore`](src/main/java/switchx/research/samples/sessions/SessionStore.java) | Web sessions with an idle timeout; clean up (audit, release locks) when a session ends | sliding expiry with `setTtl`; `entryDeleted` tells logout (`EXPLICIT`) from timeout (`EXPIRED`); `ASYNC` listener keeps cleanup off the request thread |
| [`ratelimit/FixedWindowRateLimiter`](src/main/java/switchx/research/samples/ratelimit/FixedWindowRateLimiter.java) | N requests per client per window (API keys, login attempts) | atomic `merge` per counter; default TTL lets old windows expire by themselves; standalone map, no factory or threads |
| [`readthrough/ProductCatalog`](src/main/java/switchx/research/samples/readthrough/ProductCatalog.java) | Cache in front of a slow database or REST service | `computeIfAbsent` loads once per key under a stampede; lock-free hits; TTL freshness; negative caching with a shorter `setTtl`; invalidation |
| [`dedup/IdempotentConsumer`](src/main/java/switchx/research/samples/dedup/IdempotentConsumer.java) | Exactly-once processing over an at-least-once broker (Kafka, SQS, webhooks) | `putIfAbsent` claim; dedup window by TTL; `replace(..., KEEP_TTL)` keeps the window anchored at the first delivery; failure releases the claim |
| [`index/OrderStore`](src/main/java/switchx/research/samples/index/OrderStore.java) | Secondary index (orders by customer) that never drifts from the primary map | `SYNC_UNDER_LOCK` listener: per-key event order; inserts, updates, removals and expiry all maintain the index |
| [`changefeed/PriceFeedPublisher`](src/main/java/switchx/research/samples/changefeed/PriceFeedPublisher.java) | Stream every change to subscribers (bus, WebSocket, search index) without slowing writers | `ASYNC` delivery with per-key order; stale quotes expire into "delisted" messages; bounded queues reject instead of blocking, `rejectItem` + `resync()` repairs gaps through the ordered queue |

## Notes for your own code

- **JVM flags.** ochm uses `java.base` internals, so every JVM that loads it needs
  `--add-exports java.base/jdk.internal.misc=ALL-UNNAMED`, `--add-exports java.base/jdk.internal.util=ALL-UNNAMED`, `--add-exports java.base/jdk.internal.vm.annotation=ALL-UNNAMED`, `--add-exports java.base/jdk.internal.access=ALL-UNNAMED`
  (see `run.sh`; Maven tests get them from the parent POM's surefire `argLine`).
- **Factory or standalone.** A `CacheFactory` gives caches a timekeeper thread (cached clock, so
  timed reads are as fast as untimed ones; idle caches still get cleaned) and event threads for
  `ASYNC` listeners. A standalone `ObservableConcurrentHashMap` starts no threads; expiry work runs
  on the calling threads.
- **Which listener mode.** `SYNC_UNDER_LOCK` for small, fast index updates that need strict
  per-key order; `SYNC_AFTER_LOCK` (the default) for cheap work on the writer's thread; `ASYNC` for
  anything slow or I/O-bound.
- **Expiry granularity.** Deadlines are rounded up to ~268 ms ticks: an entry never expires early,
  and may live up to one tick longer than its TTL.
- **Testing.** Give the factory a manual `Ticker` and `TimekeeperMode.MANUAL` (see
  `src/test/.../TestClock.java`): time moves only when the test advances it.
