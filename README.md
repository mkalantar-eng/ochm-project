# ochm-project

`ObservableConcurrentHashMap` (ochm): a fork of the JDK 25 `java.util.concurrent.ConcurrentHashMap`
that adds **per-entry expiry (TTL)** and **map events (listeners)** while keeping its lock-free
reads and per-bin locking. Plus `CacheFactory` for several named caches with a shared timekeeper
and event threads.

| Module | What |
|---|---|
| [`ochm`](ochm) | The library (package `org.ochm`) and its unit tests. No runtime dependencies. |
| [`ochm-samples`](ochm-samples) | Real-world usage samples (`org.ochm.samples`), each with a test and a live demo (`ochm-samples/run.sh`). |
| [`ochm-tests-jmh`](ochm-tests-jmh) | JMH benchmarks and runners (`org.ochm.bench`): ochm against the JDK map, Caffeine 3.3.1 and Coherence CE 26.1, expiry churn, memory per entry (`ochm-tests-jmh/bench.sh`); a large-heap G1 comparison (`ochm-tests-jmh/large-heap.sh`). |
| [`ochm-tests-stress`](ochm-tests-stress) | Randomized multi-threaded stress tests: per-thread models (also with 8 expiry shards and with colliding keys in tree bins), event shadows for every delivery mode, `clear()` races, expiry-index and intake bounds under full-speed churn, the maximum size, listener `Error`s, re-entrant listeners and compute functions (deadlock check), a steady heap under long churn, serialization and iteration racing writers, caches destroyed while written. 6 s per test in a normal build; `-Dstress.seconds=600` for a long run. |
| [`docs`](docs) | Developer manual (`docs/developer-manual.md`: API, recipes, best practices, pitfalls), architecture and design (`docs/architecture.md`: from `ConcurrentMap` and CHM to OCHM, step by step, with the reason for every decision), the original design notes and measurement log (`docs/design-history.md`), and benchmark results (`docs/bench-results/`). |

## Build

Needs **JDK 25** (ochm uses `java.base` internals; the build adds the required `--add-exports`).

```bash
mvn test                      # all modules: library, samples and short stress tests (compiles the benchmarks)
mvn -pl ochm-tests-stress -am test -Dstress.seconds=600   # long stress run (12 tests: about 2 h)
ochm-samples/run.sh           # the sample demos
ochm-tests-jmh/bench.sh --quick   # a quick benchmark pass (see the script header for modes)
```

## API at a glance

Program against the interfaces: `ObservableMap` (listeners) ← `ExpiringMap` (TTLs, `expireNow`, `expiryStats`) ← `Cache` (a named cache from a `CacheFactory`). All extend `java.util.concurrent.ConcurrentMap`. The class `ObservableConcurrentHashMap` is needed only to construct a standalone map and for the JDK's parallel bulk operations. Details: `docs/architecture.md` §12. Usage, recipes and pitfalls: `docs/developer-manual.md`.

```java
ExpiringMap<String, Session> sessions = new ObservableConcurrentHashMap<>(1024, Duration.ofMinutes(30));
sessions.put(id, s);                                   // default TTL
sessions.put(id, s, Duration.ofMinutes(5));            // per-entry TTL
sessions.addMapListener(new MapListener<>() {
    public void entryDeleted(MapEvent<String, Session> e) { if (e.isExpired()) audit(e.getOldValue()); }
});

try (var factory = CacheFactory.create()) {            // timekeeper and event threads
    Cache<String, Order> orders = factory.getCache("orders");
}
```

Every JVM that loads ochm needs:
`--add-exports java.base/jdk.internal.misc=ALL-UNNAMED`, `--add-exports java.base/jdk.internal.util=ALL-UNNAMED`, `--add-exports java.base/jdk.internal.vm.annotation=ALL-UNNAMED`, `--add-exports java.base/jdk.internal.access=ALL-UNNAMED`.
