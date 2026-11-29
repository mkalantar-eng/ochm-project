# Lock-free pre-check for putIfAbsent / computeIfAbsent hits (2026-11-26)

Interpretation: `docs/design-history.md` §10.11. `./bench.sh --pollute`, 2 forks, 4 threads.

| File | What |
|---|---|
| `bin-scan-variant.txt` | First attempt (rejected): search the whole bin lock-free inside `putVal`/`computeIfAbsent`. |
| `get-first.txt`, `get-first.csv` | Chosen: a `get()` before the write path. |

*ops/µs, HIGHER is better; Δ vs jdk*

| Benchmark | jdk | ours, before (long run) | ours, bin scan | ours, get first | Caffeine |
|---|---|---|---|---|---|
| putIfAbsentHitConcurrent, 1 K | 447–468 | −4.7 % | −16 % | **816 (+83 %)** | 951 |
| putIfAbsentHitConcurrent, 1 M | 24–27 | −1.9 % | −17 % | **34.9 (+27 %)** | 36.4 |
| computeIfAbsentHit, 64 K | 145–156 | +6.8 % | +15 % | **175 (+21 %)** | 155 |
| computeIfAbsentMissRemove, 64 K | 34–35 | −0.4 % | −3 % | 33.9 (+1 %, ~) | 25.0 |
