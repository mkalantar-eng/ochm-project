# Cache comparison, quick pass (2026-11-26)

Ours (`ocm`, `ocmCache`) vs Caffeine 3.3.1 vs Coherence CE 26.1.0-0-0 `LocalCache` (and `jdk` as baseline).
JDK 25.0.5, 4 CPUs, 2 GB heap; JMH 1 fork, 3x1 s warm-up, 3x1 s measurement. Summary and interpretation:
`docs/design-history.md` §10.6.

| File | What |
|---|---|
| `caches-20261126-114334.*` | `./bench.sh --caches --quick`: all `CacheTtlBenchmark` and `CacheListenerBenchmark` runs. **Its `Listener.putUpdate_4t` rows are invalid**: the benchmark rewrote the identical value object, which Caffeine does not report as a replacement (0 events). |
| `caches-20261126-115727.*` | `Listener.putUpdate_4t` rerun with a fresh value per write (replaces the rows above). |
| `churn-20261126-120113.txt` | `./bench.sh --churn --rate 1000000` |
| `churn-20261126-120341.txt` | `./bench.sh --churn --rate 3000000` |
| `churn-20261126-120446.txt` | `./bench.sh --churn --warmup-s 1 --measure-s 3 --idle-s 3` (unthrottled; short so the heap is not exhausted) |
| `footprint-20261126-120506.txt` | `./bench.sh --footprint` (1 M entries) |

In the churn files, `max/ideal` of the `perEntry` rows was computed against the 1 s base TTL; the per-entry TTLs
span 1–2 s (mean 1.49 s), so divide those ratios by 1.49 (done in §10.6; the runner now does it itself).
