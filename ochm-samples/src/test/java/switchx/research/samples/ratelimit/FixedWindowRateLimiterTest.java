package switchx.research.samples.ratelimit;

import static org.junit.jupiter.api.Assertions.*;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Test;

import switchx.research.samples.TestClock;

class FixedWindowRateLimiterTest {

    final TestClock clock = new TestClock();
    final FixedWindowRateLimiter limiter = new FixedWindowRateLimiter(3, Duration.ofMinutes(1), clock);

    @Test
    void limitsEachClientPerWindow() {
        // align to the start of a window
        clock.advance(Duration.ofNanos(Duration.ofMinutes(1).toNanos() - clock.read() % Duration.ofMinutes(1).toNanos()));
        assertTrue(limiter.tryAcquire("key-A"));
        assertTrue(limiter.tryAcquire("key-A"));
        assertTrue(limiter.tryAcquire("key-A"));
        assertFalse(limiter.tryAcquire("key-A"));
        assertTrue(limiter.tryAcquire("key-B"), "clients are independent");
        clock.advance(Duration.ofSeconds(59));
        assertFalse(limiter.tryAcquire("key-A"), "same window");
        clock.advance(Duration.ofSeconds(1));
        assertTrue(limiter.tryAcquire("key-A"), "new window");
        assertEquals(1, limiter.used("key-A"));
    }

    @Test
    void concurrentRequestsNeverExceedTheLimit() throws Exception {
        FixedWindowRateLimiter l = new FixedWindowRateLimiter(1000, Duration.ofHours(1), clock);
        AtomicInteger granted = new AtomicInteger();
        List<Thread> ts = new ArrayList<>();
        for (int t = 0; t < 8; t++) {
            Thread th = new Thread(() -> {
                for (int i = 0; i < 500; i++)
                    if (l.tryAcquire("shared-key")) granted.incrementAndGet();
            });
            ts.add(th);
            th.start();
        }
        for (Thread th : ts) th.join();
        assertEquals(1000, granted.get());          // 4000 attempts, exactly 1000 allowed
    }

    @Test
    void countersOfPastWindowsAreDroppedByTheMap() {
        for (int window = 0; window < 50; window++) {
            for (int c = 0; c < 100; c++)
                limiter.tryAcquire("client-" + c);
            clock.advance(Duration.ofMinutes(1));
        }
        // 50 windows x 100 clients were created; only the last two windows' are kept
        // (plus at most one window's worth not yet swept)
        limiter.tryAcquire("client-0");
        assertTrue(limiter.trackedCounters() <= 300, "tracked " + limiter.trackedCounters());
    }
}
