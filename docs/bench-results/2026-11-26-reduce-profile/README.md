# reduceValuesSequential at 1 K: profiling and fix (2026-11-26)

Interpretation: `docs/design-history.md` §10.10. 2 forks x 5 x 1 s, untimed maps (no TTL entries).

| File | What |
|---|---|
| `variants.txt` | Raw scores, in order: baseline (jdk vs ours, plus the -RestrictContended pass), variant A (no expiry check), B (check skipped when the tick is 0), C (two loops; also at 1 M and for the parallel reduce). |
| `iteration-after.*` | Whole `IterationBenchmark` after the fix (both `BulkTask` and `Traverser` split). |

*µs/op, LOWER is better; Δ = change vs jdk, > 0 = faster than jdk*

| reduceValuesSequential, 1 K | µs/op | Δ vs jdk (5.01–5.03) |
|---|---|---|
| ours before | 6.51 | −23 % |
| A: no expiry check (lower bound) | 5.01 | 0 % |
| B: `expiryTick == 0 \|\|` inside the loop | 5.57 | −11 % |
| C: JDK loop when the tick is 0, checking loop otherwise (**chosen**) | 5.44 | −8 % |
