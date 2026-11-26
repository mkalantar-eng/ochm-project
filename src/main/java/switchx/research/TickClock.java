package switchx.research;

/**
 * A factory-wide cached expiry tick, published by the factory's
 * timekeeper (design §12.1). Reads of TTL entries use it instead of the
 * real clock; it is computed from real time, so it is never ahead of it
 * (a stalled timekeeper can only make expiry visible late, never early).
 */
final class TickClock {
    volatile int tick;
}
