package switchx.research.samples.readthrough;

import static org.junit.jupiter.api.Assertions.*;
import static switchx.research.samples.TestClock.advanceAndSettle;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import switchx.research.CacheFactory;
import switchx.research.samples.TestClock;
import switchx.research.samples.readthrough.ProductCatalog.Product;

class ProductCatalogTest {

    final TestClock clock = new TestClock();
    final CacheFactory factory = clock.factory("catalog-test");
    final Map<String, Product> db = new ConcurrentHashMap<>(Map.of(
        "SKU-1", new Product("SKU-1", "Espresso machine", new BigDecimal("349.00"))));
    volatile long dbLatencyMillis = 0;
    final ProductCatalog catalog = new ProductCatalog(factory, sku -> {
        sleep(dbLatencyMillis);
        return Optional.ofNullable(db.get(sku));
    }, Duration.ofMinutes(10), Duration.ofSeconds(30));

    @AfterEach
    void close() { factory.close(); }

    @Test
    void hitsDoNotReachTheDatabaseUntilTheTtlRunsOut() {
        for (int i = 0; i < 100; i++)
            assertEquals("Espresso machine", catalog.find("SKU-1").orElseThrow().name());
        assertEquals(1, catalog.loads());
        advanceAndSettle(clock, factory, Duration.ofMinutes(11));
        catalog.find("SKU-1");
        assertEquals(2, catalog.loads());
    }

    @Test
    void aStampedeLoadsOnce() throws Exception {
        dbLatencyMillis = 100;
        CountDownLatch go = new CountDownLatch(1);
        List<Thread> ts = new ArrayList<>();
        for (int t = 0; t < 16; t++) {
            Thread th = new Thread(() -> {
                try { go.await(); } catch (InterruptedException e) { return; }
                assertTrue(catalog.find("SKU-1").isPresent());
            });
            ts.add(th);
            th.start();
        }
        go.countDown();
        for (Thread th : ts) th.join();
        assertEquals(1, catalog.loads());
    }

    @Test
    void unknownSkusAreCachedBrieflyAndProbingDoesNotExtendThat() {
        for (int i = 0; i < 10; i++) {
            assertTrue(catalog.find("SKU-404").isEmpty());
            advanceAndSettle(clock, factory, Duration.ofSeconds(5));    // probed every 5 s
        }
        // 50 s of probing with a 30 s negative TTL: loaded twice, not once (no sliding)
        assertEquals(2, catalog.loads());
        db.put("SKU-404", new Product("SKU-404", "Grinder", new BigDecimal("99.00")));
        advanceAndSettle(clock, factory, Duration.ofSeconds(31));
        assertEquals("Grinder", catalog.find("SKU-404").orElseThrow().name(), "new product visible within 30 s");
    }

    @Test
    void invalidationLoadsTheNewVersion() {
        catalog.find("SKU-1");
        db.put("SKU-1", new Product("SKU-1", "Espresso machine", new BigDecimal("299.00")));
        assertEquals(new BigDecimal("349.00"), catalog.find("SKU-1").orElseThrow().price(), "still cached");
        catalog.invalidate("SKU-1");
        assertEquals(new BigDecimal("299.00"), catalog.find("SKU-1").orElseThrow().price());
    }

    static void sleep(long ms) {
        if (ms > 0) try { Thread.sleep(ms); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
    }
}
