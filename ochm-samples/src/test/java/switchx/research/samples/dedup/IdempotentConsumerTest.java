package switchx.research.samples.dedup;

import static org.junit.jupiter.api.Assertions.*;
import static switchx.research.samples.TestClock.advanceAndSettle;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import switchx.research.CacheFactory;
import switchx.research.samples.TestClock;

class IdempotentConsumerTest {

    record Payment(String id, long cents) {}

    final TestClock clock = new TestClock();
    final CacheFactory factory = clock.factory("dedup-test");
    final List<Payment> booked = new CopyOnWriteArrayList<>();
    final AtomicBoolean ledgerDown = new AtomicBoolean();
    final IdempotentConsumer<Payment> consumer = new IdempotentConsumer<>(factory, Duration.ofMinutes(15), p -> {
        if (ledgerDown.get()) throw new IllegalStateException("ledger unavailable");
        booked.add(p);
    });

    @AfterEach
    void close() { factory.close(); }

    @Test
    void redeliveriesAreSkipped() {
        Payment p = new Payment("pay-1", 1999);
        assertTrue(consumer.onMessage("msg-1", p));
        assertFalse(consumer.onMessage("msg-1", p));
        assertFalse(consumer.onMessage("msg-1", p));
        assertEquals(List.of(p), booked);
        assertEquals(2, consumer.duplicates());
    }

    @Test
    void concurrentDuplicatesAreProcessedOnce() throws Exception {
        CountDownLatch go = new CountDownLatch(1);
        List<Thread> ts = new ArrayList<>();
        for (int t = 0; t < 8; t++) {
            Thread th = new Thread(() -> {
                try { go.await(); } catch (InterruptedException e) { return; }
                for (int m = 0; m < 1000; m++)
                    consumer.onMessage("msg-" + m, new Payment("pay-" + m, m));
            });
            ts.add(th);
            th.start();
        }
        go.countDown();
        for (Thread th : ts) th.join();
        assertEquals(1000, booked.size());
        assertEquals(1000, consumer.processed());
        assertEquals(7000, consumer.duplicates());
    }

    @Test
    void aFailedAttemptDoesNotBlockTheRetry() {
        Payment p = new Payment("pay-2", 500);
        ledgerDown.set(true);
        assertThrows(IllegalStateException.class, () -> consumer.onMessage("msg-2", p));
        ledgerDown.set(false);
        assertTrue(consumer.onMessage("msg-2", p), "broker retry is processed");
        assertEquals(List.of(p), booked);
    }

    @Test
    void idsAreForgottenAfterTheWindow() {
        Payment p = new Payment("pay-3", 700);
        consumer.onMessage("msg-3", p);
        advanceAndSettle(clock, factory, Duration.ofMinutes(10));
        assertFalse(consumer.onMessage("msg-3", p), "inside the window");
        advanceAndSettle(clock, factory, Duration.ofMinutes(6));
        // 16 min after the first delivery: the window counts from the first delivery, not the last
        assertTrue(consumer.onMessage("msg-3", p));
    }
}
