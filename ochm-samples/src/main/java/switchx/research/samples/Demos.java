package switchx.research.samples;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

import switchx.research.CacheFactory;
import switchx.research.FactoryConfig;
import switchx.research.samples.changefeed.PriceFeedPublisher;
import switchx.research.samples.dedup.IdempotentConsumer;
import switchx.research.samples.index.OrderStore;
import switchx.research.samples.ratelimit.FixedWindowRateLimiter;
import switchx.research.samples.readthrough.ProductCatalog;
import switchx.research.samples.sessions.SessionStore;

/**
 * Runs the samples on the real clock with short TTLs (seconds), printing what
 * happens. Each sample is also covered by a deterministic test.
 *
 * <pre>
 *   ./run.sh                 # all samples
 *   ./run.sh sessions dedup  # some of them
 * </pre>
 */
public final class Demos {

    public static void main(String[] args) throws Exception {
        List<String> which = args.length > 0 ? List.of(args)
            : List.of("sessions", "ratelimit", "readthrough", "dedup", "index", "changefeed");
        for (String name : which) {
            System.out.println("\n=== " + name + " ===");
            // one factory per sample: its own timekeeper and event threads
            try (CacheFactory f = CacheFactory.create(FactoryConfig.builder().name(name).build())) {
                switch (name) {
                    case "sessions" -> sessions(f);
                    case "ratelimit" -> rateLimit();
                    case "readthrough" -> readThrough(f);
                    case "dedup" -> dedup(f);
                    case "index" -> index(f);
                    case "changefeed" -> changeFeed(f);
                    default -> System.out.println("unknown sample: " + name);
                }
            }
        }
    }

    static void sessions(CacheFactory f) throws InterruptedException {
        SessionStore store = new SessionStore(f, Duration.ofSeconds(2),
            (s, why) -> say("session of %s ended: %s", s.user(), why));
        var alice = store.login("alice");
        var bob = store.login("bob");
        say("alice and bob logged in; idle timeout 2 s");
        for (int i = 0; i < 4; i++) {                 // alice keeps clicking, bob does nothing
            Thread.sleep(1000);
            say("alice's request %d: session %s", i + 1, store.touch(alice.id()).isPresent() ? "valid" : "GONE");
        }
        say("bob after 4 s idle: %s", store.touch(bob.id()).isPresent() ? "valid" : "expired");
        store.logout(alice.id());
        f.flushEvents(Duration.ofSeconds(5));
    }

    static void rateLimit() {
        FixedWindowRateLimiter limiter = new FixedWindowRateLimiter(5, Duration.ofSeconds(1));
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < 8; i++)
            sb.append(limiter.tryAcquire("api-key-42") ? "ok " : "429 ");
        say("8 requests in one burst, limit 5/s: %s", sb.toString().trim());
    }

    static void readThrough(CacheFactory f) throws InterruptedException {
        Map<String, ProductCatalog.Product> db = new ConcurrentHashMap<>(Map.of(
            "SKU-1", new ProductCatalog.Product("SKU-1", "Espresso machine", new BigDecimal("349.00"))));
        ProductCatalog catalog = new ProductCatalog(f, sku -> {
            sleep(50);                                 // a slow database
            return Optional.ofNullable(db.get(sku));
        }, Duration.ofSeconds(2), Duration.ofMillis(500));
        long t0 = System.nanoTime();
        catalog.find("SKU-1");
        long miss = System.nanoTime() - t0;
        t0 = System.nanoTime();
        for (int i = 0; i < 1000; i++) catalog.find("SKU-1");
        long hits = (System.nanoTime() - t0) / 1000;
        say("first lookup (database) %d ms; then 1000 lookups at %d ns each; database calls: %d",
            miss / 1_000_000, hits, catalog.loads());
        Thread.sleep(2500);
        catalog.find("SKU-1");
        say("after the 2 s TTL: reloaded, database calls: %d", catalog.loads());
    }

    static void dedup(CacheFactory f) {
        IdempotentConsumer<String> consumer = new IdempotentConsumer<>(f, Duration.ofMinutes(5),
            payment -> say("booked %s", payment));
        for (String id : List.of("m-1", "m-2", "m-1", "m-3", "m-2"))   // the broker redelivers m-1, m-2
            consumer.onMessage(id, "payment for " + id);
        say("processed %d, duplicates skipped %d", consumer.processed(), consumer.duplicates());
    }

    static void index(CacheFactory f) throws InterruptedException {
        OrderStore store = new OrderStore(f, Duration.ofSeconds(1));
        store.save(new OrderStore.Order("o-1", "alice", new BigDecimal("20")));
        store.save(new OrderStore.Order("o-2", "alice", new BigDecimal("35")));
        store.save(new OrderStore.Order("o-3", "bob", new BigDecimal("12")));
        say("open orders: alice %s, bob %s", store.openOrdersOf("alice"), store.openOrdersOf("bob"));
        store.close("o-1");
        say("o-1 paid: alice %s", store.openOrdersOf("alice"));
        Thread.sleep(1500);
        say("after 1.5 s (orders expire after 1 s): customers with open orders %s",
            store.customersWithOpenOrders());
    }

    static void changeFeed(CacheFactory f) throws InterruptedException {
        PriceFeedPublisher feed = new PriceFeedPublisher(f, Duration.ofSeconds(1), new PriceFeedPublisher.Sink() {
            public void priceChanged(String symbol, BigDecimal price) { say("-> bus: %s %s", symbol, price); }
            public void delisted(String symbol) { say("-> bus: %s delisted (no quote for 1 s)", symbol); }
        });
        feed.onQuote("ACME", new BigDecimal("101.20"));
        feed.onQuote("INIT", new BigDecimal("12.50"));
        feed.onQuote("ACME", new BigDecimal("101.35"));
        f.flushEvents(Duration.ofSeconds(5));
        Thread.sleep(600);
        feed.onQuote("ACME", new BigDecimal("101.10"));        // ACME keeps trading
        Thread.sleep(900);                                     // INIT's quote is 1.5 s old
        f.flushEvents(Duration.ofSeconds(5));
    }

    static void say(String fmt, Object... args) {
        System.out.printf("  " + fmt + "%n", args);
    }

    static void sleep(long ms) {
        try { Thread.sleep(ms); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
    }
}
