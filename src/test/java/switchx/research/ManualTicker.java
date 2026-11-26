package switchx.research;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicLong;

/** A ticker the test moves by hand (shared by the expiry, event and factory tests). */
final class ManualTicker implements Ticker {
    final AtomicLong now = new AtomicLong(1_000_000_000L);

    @Override
    public long read() { return now.get(); }

    void advance(long nanos) { now.addAndGet(nanos); }

    void advance(Duration d) { advance(d.toNanos()); }
}
