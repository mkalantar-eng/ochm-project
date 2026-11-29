# After the two fixes from the comparison (2026-11-26)

Same machine and settings as `../2026-11-26-cache-comparison-quick`. Interpretation: `docs/design-history.md` §10.7.

| File | What |
|---|---|
| `churn-20261126-122558.txt` | Unthrottled churn, 10 s measured, our four variants (shared expiry). `perEntry` ideal already uses the 1.49 s mean TTL. |
| `churn-20261126-122735.txt` | Unthrottled churn, 30 s measured, `ocm:default` and `ocmCache:default`: the backlog stays bounded. |
| `caches-20261126-122904.*` | `CacheListenerBenchmark` for `ocm:none/sync/underLock` and `caffeine:sync` after the mode-B rewrite. |
| `caches-20261126-123123.*` | `CacheTtlBenchmark.put*` for `ocm:default/perEntry`: no write regression from shared expiry. |
