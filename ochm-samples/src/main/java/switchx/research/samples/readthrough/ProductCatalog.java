package switchx.research.samples.readthrough;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.Optional;
import java.util.concurrent.atomic.LongAdder;

import switchx.research.Cache;
import switchx.research.CacheConfig;
import switchx.research.CacheFactory;
import switchx.research.CacheStats;

/**
 * Read-through cache in front of a slow product database (or REST service).
 *
 * <ul>
 *   <li><b>One load per key, even under a stampede:</b> {@code computeIfAbsent}
 *       runs the loader at most once per key; concurrent requests for the same
 *       product wait for that load instead of all hitting the database. Hits
 *       never lock (lock-free {@code get} first). The load runs holding one bin
 *       lock, so it should take milliseconds, not seconds; for very slow sources
 *       cache a {@code CompletableFuture<Product>} instead and complete it
 *       outside the map.</li>
 *   <li><b>Freshness by TTL:</b> products are cached for {@code ttl}, then
 *       reloaded on the next request.</li>
 *   <li><b>Negative caching:</b> unknown SKUs are cached too, as
 *       {@code Optional.empty()} with a much shorter TTL, so a client probing
 *       random SKUs cannot hammer the database, yet a newly added product shows
 *       up quickly.</li>
 *   <li><b>Invalidation:</b> when the product is changed through this service
 *       (or a change notification arrives), the entry is dropped and the next
 *       read loads the new version.</li>
 * </ul>
 */
public final class ProductCatalog {

    public record Product(String sku, String name, BigDecimal price) {}

    /** The slow source of truth. */
    @FunctionalInterface
    public interface ProductRepository {
        Optional<Product> findBySku(String sku);
    }

    private final Cache<String, Optional<Product>> cache;
    private final ProductRepository repository;
    private final Duration negativeTtl;
    private final LongAdder loads = new LongAdder();

    public ProductCatalog(CacheFactory factory, ProductRepository repository,
                          Duration ttl, Duration negativeTtl) {
        this.repository = repository;
        this.negativeTtl = negativeTtl;
        this.cache = factory.getCache("products",
            CacheConfig.<String, Optional<Product>>builder().defaultTtl(ttl).build());
    }

    public Optional<Product> find(String sku) {
        boolean[] loadedHere = {false};
        Optional<Product> p = cache.computeIfAbsent(sku, k -> {    // stored with the default TTL
            loadedHere[0] = true;
            return load(k);
        });
        // Shorten the TTL of a "not found" entry once, by the caller that loaded it.
        // (Doing it on every read would keep a probed unknown SKU alive forever.)
        if (loadedHere[0] && p.isEmpty())
            cache.setTtl(sku, negativeTtl);
        return p;
    }

    private Optional<Product> load(String sku) {
        loads.increment();
        return repository.findBySku(sku);
    }

    /** Call after the product changed in the repository. */
    public void invalidate(String sku) {
        cache.remove(sku);
    }

    /** Repository calls so far (cache misses). */
    public long loads() {
        return loads.sum();
    }

    public CacheStats stats() {
        return cache.stats();
    }
}
