# Complete long run (2026-11-26)

4 CPUs, JDK 25.0.5.1, JMH 1.37, `-Xms2g -Xmx2g`. Caffeine 3.3.1, Coherence CE 26.1.0-0-0.
Interpretation: `docs/design-history.md` §10.8.

| File | What |
|---|---|
| `standard-table.txt`, `comparison-*-polluted.csv`, `results-*-polluted*.json` | Standard suite (`./bench.sh --pollute`): `java.util.concurrent.ConcurrentHashMap` (jdk), ours (switchx), Caffeine (unbounded, `asMap()`), Coherence (`LocalCache`, no limit, no expiry); 2 forks, polluted key-type profile, plus a `-XX:-RestrictContended` pass for ours. Iteration benchmarks: jdk and ours only. |
| `caches-20261126-153912.*` | Cache suite (`./bench.sh --caches`): TTL and listener cost, 3 forks x 5 x 1 s. **Its `Ttl.putRemove` rows ran on the leaking code** (see below) and are superseded. |
| `caches-20261126-173045.*` | `Ttl.putRemove` rerun after the index-compaction fix, same settings. |
| `churn-*.txt` (`churn-headers.txt`) | Expiry churn: 4 writers, 1 s base TTL, 30 s measured; paced to 1 M/s, 3 M/s, and unthrottled. |
| `footprint-*.txt` | Retained heap per entry, 1 M entries, serial GC. |

## Defect found by this run: removed entries stayed in the expiry index

`Ttl.putRemove` with a 1 h TTL ran out of heap (`ocm:perEntry`, fork 1: 6.5 → 2.7 → 0.12 ops/µs, then
`OutOfMemoryError`; the forked JVM then hung and was killed). Removal did not unlink the node from the
wheel, so every removed entry stayed referenced (with its key and value) until its deadline. Earlier
3-second runs were too short to show it. Fixed by index compaction (`docs/design-history.md` §5.7, §10.8; `docs/architecture.md` §9.4); the rerun is
stable (iterations within ±5 %, no OOM):

*ops/µs, HIGHER is better; (x) = ratio to ocm*

| Ttl.putRemove, 1 thread | ocm | ocmCache | Caffeine | Coherence |
|---|---|---|---|---|
| none (no TTL) | 24.04 | 24.06 | 13.11 (0.55) | 5.56 (0.23) |
| default TTL | 7.20 | 7.71 | 5.97 (0.83) | 4.09 (0.57) |
| per-entry TTL | 5.70 | 7.41 | 5.85 (1.03) | 3.16 (0.55) |
