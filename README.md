# ochm-project

`ObservableConcurrentHashMap` (ochm): a fork of the JDK 25 `java.util.concurrent.ConcurrentHashMap`
that adds **per-entry expiry (TTL)** and **map events (listeners)** while keeping its lock-free
reads and per-bin locking. Plus `CacheFactory` for several named caches with a shared timekeeper
and event threads.

| Module | What |
|---|---|
| [`ochm`](ochm) | The library (`switchx.research`), its tests, and the JMH benchmarks against the JDK map, Caffeine 3.3.1 and Coherence CE 26.1 (`ochm/bench.sh`). No runtime dependencies. |
| [`ochm-samples`](ochm-samples) | Real-world usage samples, each with a test and a live demo (`ochm-samples/run.sh`). |
| [`docs`](docs) | Design document (`docs/expiry-design.md`; §14 is a plain-language summary) and benchmark results (`docs/bench-results/`). |

## Build

Needs **JDK 25** (ochm uses `java.base` internals; the build adds the required `--add-exports`).

```bash
mvn test                      # both modules: library tests and samples' tests
ochm-samples/run.sh           # the sample demos
ochm/bench.sh --quick         # a quick benchmark pass (see the script header for modes)
```

Every JVM that loads ochm needs:
`--add-exports java.base/jdk.internal.misc=ALL-UNNAMED`, `--add-exports java.base/jdk.internal.util=ALL-UNNAMED`, `--add-exports java.base/jdk.internal.vm.annotation=ALL-UNNAMED`, `--add-exports java.base/jdk.internal.access=ALL-UNNAMED`.
