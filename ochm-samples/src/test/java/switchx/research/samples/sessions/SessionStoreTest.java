package switchx.research.samples.sessions;

import static org.junit.jupiter.api.Assertions.*;
import static switchx.research.samples.TestClock.advanceAndSettle;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import switchx.research.CacheFactory;
import switchx.research.samples.TestClock;
import switchx.research.samples.sessions.SessionStore.EndReason;

class SessionStoreTest {

    final TestClock clock = new TestClock();
    final CacheFactory factory = clock.factory("sessions-test");
    final List<String> ended = new CopyOnWriteArrayList<>();
    final SessionStore store = new SessionStore(factory, Duration.ofMinutes(30),
        (s, why) -> ended.add(s.user() + ":" + why));

    @AfterEach
    void close() { factory.close(); }

    @Test
    void activityKeepsASessionAliveAndIdlenessEndsIt() {
        var s = store.login("alice");
        // a request every 20 minutes for 2 hours: well past the first 30-minute deadline
        for (int i = 0; i < 6; i++) {
            advanceAndSettle(clock, factory, Duration.ofMinutes(20));
            assertTrue(store.touch(s.id()).isPresent(), "request " + i);
        }
        assertEquals(List.of(), ended);
        advanceAndSettle(clock, factory, Duration.ofMinutes(31));       // idle
        assertTrue(store.touch(s.id()).isEmpty());
        assertEquals(List.of("alice:" + EndReason.TIMEOUT), ended);
        assertEquals(0, store.activeSessions());
    }

    @Test
    void logoutEndsTheSessionOnceAndAttributesTravelWithIt() {
        var s = store.login("bob");
        s.attributes().put("cart", "3 items");
        assertEquals("3 items", store.touch(s.id()).orElseThrow().attributes().get("cart"));
        assertTrue(store.logout(s.id()));
        assertFalse(store.logout(s.id()));
        advanceAndSettle(clock, factory, Duration.ofHours(1));
        assertEquals(List.of("bob:" + EndReason.LOGOUT), ended);
    }

    @Test
    void unknownSessionsAreEmpty() {
        assertTrue(store.touch("no-such-session").isEmpty());
    }
}
