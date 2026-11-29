# Mode D vs Caffeine's async listener: profiling and fixes (2026-11-26)

Same machine as the long run, which turned out to be a VMware guest (4 vCPUs on an i7-7700K). Interpretation: `docs/design-history.md` §10.9.

| File | What |
|---|---|
| `caches-20261126-175050.txt` | Before the fixes, 1 fork, run with `-prof gc -prof jfr` (the profiler adds overhead). |
| `caches-20261126-180803.*` | After the fixes, 3 forks x 5 x 1 s. |

*ops/µs, HIGHER is better*

| Benchmark | before (long run) | after | Caffeine | events per op (ours / Caffeine) |
|---|---|---|---|---|
| putRemove, 1 writer | 1.97 | **3.92** | 3.75 | 2 / 1 |
| putRemove, 4 writers | 6.77 | **8.02** | 11.53 | 2 / 1 |
| putUpdate, 4 writers | 14.13 | **15.43** | 15.19 | 1 / 1 |

With 4 writers, our bounded queues reject 5–15 % of events (rejected=... in the log): the 4 writers
and 2 dispatcher threads share 4 vCPUs. Caffeine's commonPool queue is unbounded, so it never rejects.
