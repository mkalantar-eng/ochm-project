package switchx.research.samples.dedup;

import java.time.Duration;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.Consumer;

import switchx.research.Cache;
import switchx.research.CacheConfig;
import switchx.research.CacheFactory;
import switchx.research.ObservableConcurrentHashMap;

/**
 * Exactly-once processing on top of an at-least-once message broker (Kafka,
 * RabbitMQ, SQS, webhooks with retries, ...): redelivered messages are
 * recognised by their id and skipped.
 *
 * <ul>
 *   <li><b>Claim before processing:</b> {@code putIfAbsent(id, ...)} is atomic,
 *       so when two consumers receive the same message concurrently exactly one
 *       of them processes it.</li>
 *   <li><b>Dedup window by TTL:</b> brokers redeliver within a bounded time
 *       (visibility timeout, retry policy), so ids only need to be remembered for
 *       that long. Each id expires after {@code window}; memory stays proportional
 *       to the message rate times the window.</li>
 *   <li><b>Failure releases the claim:</b> if the handler throws, the id is
 *       removed again, so the broker's retry is processed rather than skipped as a
 *       "duplicate".</li>
 * </ul>
 *
 * @param <M> the message type
 */
public final class IdempotentConsumer<M> {

    /** What the store remembers about a processed message. */
    public enum State { IN_PROGRESS, DONE }

    private final Cache<String, State> seen;
    private final Consumer<M> handler;
    private final LongAdder processed = new LongAdder(), duplicates = new LongAdder();

    public IdempotentConsumer(CacheFactory factory, Duration window, Consumer<M> handler) {
        this.handler = handler;
        this.seen = factory.getCache("processed-message-ids",
            CacheConfig.<String, State>builder().defaultTtl(window).build());
    }

    /**
     * Handles a delivery.
     *
     * @return true if the message was processed, false if it was a duplicate
     * @throws RuntimeException from the handler; the message may then be retried
     */
    public boolean onMessage(String messageId, M message) {
        if (seen.putIfAbsent(messageId, State.IN_PROGRESS) != null) {
            duplicates.increment();
            return false;
        }
        try {
            handler.accept(message);
        } catch (RuntimeException e) {
            seen.remove(messageId, State.IN_PROGRESS);   // let the redelivery through
            throw e;
        }
        // KEEP_TTL: the dedup window counts from the first delivery
        seen.replace(messageId, State.DONE, ObservableConcurrentHashMap.KEEP_TTL);
        processed.increment();
        return true;
    }

    public long processed() { return processed.sum(); }
    public long duplicates() { return duplicates.sum(); }
}
