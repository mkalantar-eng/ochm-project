package switchx.research.samples.changefeed;

import static org.junit.jupiter.api.Assertions.*;
import static switchx.research.samples.TestClock.advanceAndSettle;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import switchx.research.CacheFactory;
import switchx.research.samples.TestClock;

class PriceFeedPublisherTest {

    /** A downstream that remembers what it was told, per symbol. */
    static final class RecordingSink implements PriceFeedPublisher.Sink {
        final Map<String, List<String>> log = new ConcurrentHashMap<>();
        final Map<String, String> last = new ConcurrentHashMap<>();
        volatile long delayNanos;

        public void priceChanged(String symbol, BigDecimal price) { record(symbol, price.toPlainString()); }
        public void delisted(String symbol) { record(symbol, "DELISTED"); }

        private void record(String symbol, String what) {
            if (delayNanos > 0) java.util.concurrent.locks.LockSupport.parkNanos(delayNanos);
            log.computeIfAbsent(symbol, s -> new CopyOnWriteArrayList<>()).add(what);
            last.put(symbol, what);
        }
    }

    final TestClock clock = new TestClock();
    final List<CacheFactory> factories = new ArrayList<>();
    final RecordingSink sink = new RecordingSink();

    @AfterEach
    void close() { factories.forEach(CacheFactory::close); }

    CacheFactory factory(int queueCapacity) {
        CacheFactory f = clock.factory("prices-test-" + factories.size(), queueCapacity);
        factories.add(f);
        return f;
    }

    @Test
    void subscribersSeeEveryChangeInOrderAndStaleQuotesAreDelisted() {
        CacheFactory f = factory(8192);
        PriceFeedPublisher feed = new PriceFeedPublisher(f, Duration.ofSeconds(30), sink);
        for (int i = 1; i <= 100; i++)
            feed.onQuote("ACME", BigDecimal.valueOf(i));
        feed.onQuote("INIT", new BigDecimal("12.50"));
        f.flushEvents(Duration.ofSeconds(10));
        List<String> expected = new ArrayList<>();
        for (int i = 1; i <= 100; i++) expected.add(String.valueOf(i));
        assertEquals(expected, sink.log.get("ACME"), "per-symbol order");
        advanceAndSettle(clock, f, Duration.ofSeconds(20));
        feed.onQuote("ACME", BigDecimal.valueOf(101));          // ACME keeps trading, INIT goes quiet
        advanceAndSettle(clock, f, Duration.ofSeconds(15));
        assertEquals("DELISTED", sink.last.get("INIT"));
        assertEquals("101", sink.last.get("ACME"));
        assertNull(feed.price("INIT"));
    }

    @Test
    void rejectedEventsAreRepairedByResync() {
        CacheFactory f = factory(4);                              // tiny queue
        sink.delayNanos = 200_000;                                // slow downstream: 0.2 ms per message
        PriceFeedPublisher feed = new PriceFeedPublisher(f, Duration.ofMinutes(5), sink);
        for (int round = 0; round < 50; round++)
            for (int s = 0; s < 20; s++)
                feed.onQuote("SYM" + s, BigDecimal.valueOf(round * 100 + s));
        f.flushEvents(Duration.ofSeconds(30));
        assertTrue(feed.rejectedEvents() > 0, "the test needs the queue to overflow");
        sink.delayNanos = 0;
        for (int pass = 0; pass < 10 && feed.resync() > 0; pass++)
            f.flushEvents(Duration.ofSeconds(30));
        for (int s = 0; s < 20; s++)                              // the downstream converged
            assertEquals(feed.price("SYM" + s).toPlainString(), sink.last.get("SYM" + s), "SYM" + s);
    }
}
