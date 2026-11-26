package switchx.research.samples.index;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

import switchx.research.Cache;
import switchx.research.CacheConfig;
import switchx.research.CacheFactory;
import switchx.research.Delivery;
import switchx.research.MapEvent;
import switchx.research.MapListener;

/**
 * Open orders by id, with a secondary index "orders of a customer" that a
 * listener keeps in step with the primary map.
 *
 * <ul>
 *   <li><b>One source of truth:</b> callers only write the primary map
 *       ({@code orders}). Inserts, updates (an order moved to another customer),
 *       explicit removals and expiry all reach the index through events, so it
 *       cannot drift because some code path forgot to update it.</li>
 *   <li><b>Per-key order:</b> the listener is registered
 *       {@link Delivery#SYNC_UNDER_LOCK}: it runs while the order's bin lock is
 *       held, so two concurrent writes to the same order reach the index in the
 *       order they happened (an "insert" can never be applied after the
 *       "delete" that followed it). It must therefore be quick and must not
 *       write to {@code orders} itself; updating a separate concurrent index is
 *       both.</li>
 *   <li><b>Abandoned orders expire:</b> an order not completed within
 *       {@code orderTtl} expires, and its DELETED(EXPIRED) event removes it from
 *       the index too.</li>
 * </ul>
 */
public final class OrderStore {

    public record Order(String id, String customer, BigDecimal total) {}

    private final Cache<String, Order> orders;
    /** customer -> ids of that customer's open orders. */
    private final ConcurrentHashMap<String, Set<String>> byCustomer = new ConcurrentHashMap<>();

    public OrderStore(CacheFactory factory, Duration orderTtl) {
        orders = factory.getCache("open-orders",
            CacheConfig.<String, Order>builder().defaultTtl(orderTtl).build());
        orders.addMapListener(new MapListener<>() {
            @Override public void entryInserted(MapEvent<String, Order> e) {
                link(e.getNewValue());
            }
            @Override public void entryUpdated(MapEvent<String, Order> e) {
                Order before = e.getOldValue(), after = e.getNewValue();
                if (!before.customer().equals(after.customer())) {
                    unlink(before);
                    link(after);
                }
            }
            @Override public void entryDeleted(MapEvent<String, Order> e) {
                unlink(e.getOldValue());               // completed, cancelled or expired
            }
        }, false, Delivery.SYNC_UNDER_LOCK);
    }

    private void link(Order o) {
        // add inside the atomic compute: a concurrent unlink of the customer's
        // last other order cannot drop the set between "get set" and "add"
        byCustomer.compute(o.customer(), (c, ids) -> {
            if (ids == null)
                ids = ConcurrentHashMap.newKeySet();
            ids.add(o.id());
            return ids;
        });
    }

    private void unlink(Order o) {
        // drop the customer's set when it becomes empty (atomically, so a
        // concurrent link for the same customer is never lost)
        byCustomer.computeIfPresent(o.customer(), (c, ids) -> {
            ids.remove(o.id());
            return ids.isEmpty() ? null : ids;
        });
    }

    /** Places or changes an order; the TTL restarts. */
    public void save(Order order) {
        orders.put(order.id(), order);
    }

    /** The order was paid or cancelled. */
    public void close(String orderId) {
        orders.remove(orderId);
    }

    public Order get(String orderId) {
        return orders.get(orderId);
    }

    /** Ids of the customer's open orders (a snapshot). */
    public Set<String> openOrdersOf(String customer) {
        Set<String> ids = byCustomer.get(customer);
        return ids == null ? Set.of() : Set.copyOf(ids);
    }

    /** Customers that have at least one open order. */
    public Set<String> customersWithOpenOrders() {
        return Set.copyOf(byCustomer.keySet());
    }
}
