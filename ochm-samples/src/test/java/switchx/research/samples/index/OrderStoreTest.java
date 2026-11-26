package switchx.research.samples.index;

import static org.junit.jupiter.api.Assertions.*;
import static switchx.research.samples.TestClock.advanceAndSettle;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ThreadLocalRandom;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import switchx.research.CacheFactory;
import switchx.research.samples.TestClock;
import switchx.research.samples.index.OrderStore.Order;

class OrderStoreTest {

    final TestClock clock = new TestClock();
    final CacheFactory factory = clock.factory("orders-test");
    final OrderStore store = new OrderStore(factory, Duration.ofHours(2));

    @AfterEach
    void close() { factory.close(); }

    static Order order(String id, String customer) {
        return new Order(id, customer, BigDecimal.TEN);
    }

    @Test
    void theIndexFollowsEveryChange() {
        store.save(order("o1", "alice"));
        store.save(order("o2", "alice"));
        store.save(order("o3", "bob"));
        assertEquals(Set.of("o1", "o2"), store.openOrdersOf("alice"));
        store.save(order("o2", "bob"));                         // order moved to another customer
        assertEquals(Set.of("o1"), store.openOrdersOf("alice"));
        assertEquals(Set.of("o2", "o3"), store.openOrdersOf("bob"));
        store.close("o1");                                      // paid
        assertEquals(Set.of(), store.openOrdersOf("alice"));
        assertEquals(Set.of("bob"), store.customersWithOpenOrders());
    }

    @Test
    void abandonedOrdersLeaveTheIndexWhenTheyExpire() {
        store.save(order("o1", "carol"));
        advanceAndSettle(clock, factory, Duration.ofMinutes(90));
        store.save(order("o2", "carol"));                      // a newer order
        advanceAndSettle(clock, factory, Duration.ofMinutes(40));   // o1 is 130 min old
        assertNull(store.get("o1"));
        assertEquals(Set.of("o2"), store.openOrdersOf("carol"));
        advanceAndSettle(clock, factory, Duration.ofHours(2));
        assertEquals(Set.of(), store.customersWithOpenOrders());
    }

    @Test
    void underConcurrentWritesTheIndexMatchesThePrimaryMap() throws Exception {
        String[] customers = {"c0", "c1", "c2", "c3", "c4"};
        List<Thread> ts = new ArrayList<>();
        for (int t = 0; t < 6; t++) {
            Thread th = new Thread(() -> {
                ThreadLocalRandom r = ThreadLocalRandom.current();
                for (int i = 0; i < 20_000; i++) {
                    String id = "o" + r.nextInt(200);           // few ids: lots of races per order
                    if (r.nextInt(4) == 0) store.close(id);
                    else store.save(order(id, customers[r.nextInt(customers.length)]));
                }
            });
            ts.add(th);
            th.start();
        }
        for (Thread th : ts) th.join();
        // rebuild the index from the primary map and compare
        Map<String, Set<String>> expected = new HashMap<>();
        for (int i = 0; i < 200; i++) {
            Order o = store.get("o" + i);
            if (o != null) expected.computeIfAbsent(o.customer(), c -> new HashSet<>()).add(o.id());
        }
        for (String c : customers)
            assertEquals(expected.getOrDefault(c, Set.of()), store.openOrdersOf(c), c);
    }
}
