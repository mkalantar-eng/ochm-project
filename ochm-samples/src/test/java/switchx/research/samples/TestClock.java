package switchx.research.samples;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicLong;

import switchx.research.CacheFactory;
import switchx.research.FactoryConfig;
import switchx.research.Ticker;

/**
 * A hand-driven clock and a factory that uses it, so the samples' tests are
 * deterministic: time moves only when the test says so, and the timekeeper
 * (cleanup of expired entries) runs only when the test calls {@link #tick()}.
 */
public final class TestClock implements Ticker {

    private final AtomicLong now = new AtomicLong(1_000_000_000L);

    @Override public long read() { return now.get(); }

    public void advance(Duration d) { now.addAndGet(d.toNanos()); }

    /** A factory on this clock, timekeeper in MANUAL mode. */
    public CacheFactory factory(String name) {
        return CacheFactory.create(FactoryConfig.builder().name(name).ticker(this)
            .timekeeper(FactoryConfig.TimekeeperMode.MANUAL).build());
    }

    /** As {@link #factory}, with one event thread and the given queue capacity. */
    public CacheFactory factory(String name, int eventQueueCapacity) {
        return CacheFactory.create(FactoryConfig.builder().name(name).ticker(this)
            .timekeeper(FactoryConfig.TimekeeperMode.MANUAL)
            .eventThreads(1).eventQueueCapacity(eventQueueCapacity).build());
    }

    /** Advances time, runs the timekeeper until idle, and waits for async events. */
    public static void advanceAndSettle(TestClock clock, CacheFactory f, Duration d) {
        clock.advance(d);
        while (f.runTimekeeper()) { }
        f.flushEvents(Duration.ofSeconds(10));
    }
}
