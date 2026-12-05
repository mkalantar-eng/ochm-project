package org.ochm.samples.changefeed;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.LongAdder;

import org.ochm.Cache;
import org.ochm.CacheConfig;
import org.ochm.CacheFactory;
import org.ochm.Delivery;
import org.ochm.MapEvent;
import org.ochm.MapListener;
import org.ochm.ExpiringMap;

/**
 * Live price board that streams every change to downstream subscribers (a
 * message bus, WebSocket clients, a search index), without slowing down the
 * threads that update prices.
 *
 * <ul>
 *   <li><b>Asynchronous delivery:</b> the publishing listener is registered
 *       {@link Delivery#ASYNC}: price updates only enqueue the event (one CAS);
 *       a factory event thread calls the {@link Sink}. Changes to one symbol are
 *       still delivered in the order they happened.</li>
 *   <li><b>Stale quotes vanish:</b> every quote has a TTL; a symbol whose feed
 *       stops is removed, and subscribers get a "delisted" message from the
 *       DELETED(EXPIRED) event.</li>
 *   <li><b>Back-pressure without blocking:</b> the event queues are bounded. If
 *       the sink cannot keep up, an event is rejected rather than blocking the
 *       writer, and the listener's {@code rejectItem} is called. A rejected price
 *       is not lost for good: the symbol is marked dirty and {@link #resync()}
 *       later publishes its <em>current</em> value. Prices are "latest value
 *       wins", so a snapshot repairs any gap.</li>
 * </ul>
 */
public final class PriceFeedPublisher {

    /** Where changes go (e.g. a Kafka producer). Called on event threads. */
    public interface Sink {
        void priceChanged(String symbol, BigDecimal price);
        void delisted(String symbol);
    }

    private final Cache<String, BigDecimal> prices;
    private final Sink sink;
    /** Symbols whose last change was rejected; repaired by resync(). */
    private final Set<String> dirty = ConcurrentHashMap.newKeySet();
    private final LongAdder rejected = new LongAdder();

    public PriceFeedPublisher(CacheFactory factory, Duration quoteTtl, Sink sink) {
        this.sink = sink;
        this.prices = factory.getCache("prices",
            CacheConfig.<String, BigDecimal>builder().defaultTtl(quoteTtl).build());
        prices.addMapListener(new MapListener<>() {
            @Override public void entryInserted(MapEvent<String, BigDecimal> e) {
                sink.priceChanged(e.getKey(), e.getNewValue());
            }
            @Override public void entryUpdated(MapEvent<String, BigDecimal> e) {
                sink.priceChanged(e.getKey(), e.getNewValue());
            }
            @Override public void entryDeleted(MapEvent<String, BigDecimal> e) {
                sink.delisted(e.getKey());
            }
            @Override public void rejectItem(MapEvent<String, BigDecimal> e) {
                if (e.isMapFull())                     // a dropped insert, not a gap in the feed
                    return;
                rejected.increment();                  // on the writer's thread: keep it cheap
                dirty.add(e.getKey());
            }
        }, false, Delivery.ASYNC);
    }

    /** A new quote from the exchange feed. */
    public void onQuote(String symbol, BigDecimal price) {
        prices.put(symbol, price);                     // TTL restarts with every quote
    }

    public BigDecimal price(String symbol) {
        return prices.get(symbol);
    }

    /**
     * Publishes the current state of every symbol whose change was rejected
     * (call periodically, e.g. once a second).
     *
     * @return the number of symbols republished
     */
    public int resync() {
        var n = 0;
        for (var symbol : dirty) {
            dirty.remove(symbol);
            var p = prices.get(symbol);
            if (p == null) {
                sink.delisted(symbol);                 // gone: nothing left to order against
            } else {
                // Re-inject instead of calling the sink here: the UPDATED event goes
                // through the symbol's ordered queue, so it can never overtake (or be
                // overtaken by) a newer change. If it is rejected again, the symbol is
                // simply marked dirty again. If replace fails, a newer quote arrived
                // and publishes itself.
                prices.replace(symbol, p, p, ExpiringMap.KEEP_TTL);
            }
            n++;
        }
        return n;
    }

    /** Events the bounded queues rejected so far. */
    public long rejectedEvents() {
        return rejected.sum();
    }
}
