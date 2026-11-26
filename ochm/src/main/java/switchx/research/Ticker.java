package switchx.research;

/**
 * A monotonic nanosecond time source for entry expiry. The default reads
 * {@link System#nanoTime()}; tests supply a manual ticker to move time
 * forward deterministically.
 */
@FunctionalInterface
public interface Ticker {

    /** Returns the current time in nanoseconds; only differences are meaningful. */
    long read();

    /** The system ticker, backed by {@link System#nanoTime()}. */
    static Ticker system() {
        return SystemTicker.INSTANCE;
    }
}

final class SystemTicker implements Ticker {
    static final SystemTicker INSTANCE = new SystemTicker();

    private SystemTicker() {}

    @Override
    public long read() {
        return System.nanoTime();
    }
}
