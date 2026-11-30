package org.ochm;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;

/**
 * Mode D (design §10.6): T dispatcher threads per {@link CacheFactory},
 * shared by all its caches. Each thread owns one bounded MPSC queue (a
 * "lane"). A write's events are routed to lane
 * {@code hash(cache, key) % T} and enqueued under the bin lock, so the
 * queue order of one key's events is the bin-lock order: per-cache,
 * per-key order is kept.
 *
 * <p>A full lane rejects the incoming item; the writer then calls
 * {@code rejectItem} outside the lock (decision D8). Writers never block.
 */
final class EventDispatcher {

    private static final System.Logger LOG = System.getLogger(EventDispatcher.class.getName());
    /*
     * Idle strategy: spin, then yield, then park. Parking is expensive (an
     * unpark is a futex wake on the writer's thread; in a VM, an IPI), so
     * a lane parks only after ~16 yields without work. On a busy machine
     * the yields hand the CPU to writers.
     */
    private static final int SPINS = 64;
    private static final int YIELDS = 16;
    /** Backstop for a missed wake-up (should not happen); bounds delivery delay. */
    private static final long PARK_NANOS = TimeUnit.MILLISECONDS.toNanos(100);

    /*
     * Inheritance-based padding (as CounterCell): HotSpot lays out a
     * superclass's fields before a subclass's, so the producer index and
     * the consumer-side fields sit on separate cache lines.
     */
    abstract static class LanePad0 { long p00, p01, p02, p03, p04, p05, p06, p07; }
    abstract static class LaneProducer extends LanePad0 {
        volatile long producerIndex;
        /**
         * Producers' cached bound: offers below it need not read
         * consumerIndex (a line the consumer writes per item). Never above
         * the true bound, since consumerIndex only grows.
         */
        volatile long producerLimit;
    }
    abstract static class LanePad1 extends LaneProducer { long p10, p11, p12, p13, p14, p15, p16, p17; }
    abstract static class LaneConsumer extends LanePad1 {
        volatile long consumerIndex;
        /** Items delivered (consumerIndex counts items taken); read by flush. */
        volatile long deliveredIndex;
    }
    abstract static class LanePad2 extends LaneConsumer { long p20, p21, p22, p23, p24, p25, p26, p27; }
    /**
     * On its own line: every write reads it (wake), so it must not share
     * the line the consumer writes per item.
     */
    abstract static class LaneParked extends LanePad2 { volatile boolean parked; }
    abstract static class LanePad3 extends LaneParked { long p30, p31, p32, p33, p34, p35, p36, p37; }

    /** One lane: a bounded MPSC array queue drained by one thread. */
    static final class Lane extends LanePad3 {
        final Object[] buffer;
        final int mask;
        Thread thread;

        Lane(int capacity) {
            buffer = new Object[capacity];
            mask = capacity - 1;
            producerLimit = capacity;
        }

        /** Multi-producer offer: one CAS; false if the lane is full. */
        boolean offer(Object item) {
            long limit = producerLimit, p;
            do {
                p = producerIndex;
                if (p >= limit) {           // looks full: refresh from consumerIndex
                    limit = consumerIndex + mask + 1;
                    if (p >= limit)
                        return false;
                    producerLimit = limit;
                }
            } while (!PRODUCER.compareAndSet(this, p, p + 1));
            SLOT.setRelease(buffer, (int) p & mask, item);
            return true;
        }

        /** Single-consumer poll; null if empty. */
        Object poll() {
            var c = consumerIndex;
            var i = (int) c & mask;
            var item = SLOT.getAcquire(buffer, i);
            if (item == null) {
                if (c == producerIndex)
                    return null;
                do {                    // claimed, not yet stored: a store is imminent
                    Thread.onSpinWait();
                } while ((item = SLOT.getAcquire(buffer, i)) == null);
            }
            buffer[i] = null;
            CONSUMER.setRelease(this, c + 1);   // frees the slot for producers
            return item;
        }

        boolean isEmpty() {
            return consumerIndex == producerIndex;
        }

        private static final VarHandle PRODUCER, CONSUMER, SLOT, PARKED_, DELIVERED_;
        static {
            try {
                var l = MethodHandles.lookup();
                PRODUCER = l.findVarHandle(LaneProducer.class, "producerIndex", long.class);
                CONSUMER = l.findVarHandle(LaneConsumer.class, "consumerIndex", long.class);
                SLOT = MethodHandles.arrayElementVarHandle(Object[].class);
                PARKED_ = l.findVarHandle(LaneParked.class, "parked", boolean.class);
                DELIVERED_ = l.findVarHandle(LaneConsumer.class, "deliveredIndex", long.class);
            } catch (ReflectiveOperationException e) {
                throw new ExceptionInInitializerError(e);
            }
        }
    }

    private static final VarHandle PARKED = Lane.PARKED_, DELIVERED = Lane.DELIVERED_;

    private final String name;
    private final Lane[] lanes;
    private final Object lifecycle = new Object();
    private boolean started;                // guarded by lifecycle
    private volatile boolean stopping;

    EventDispatcher(String name, int threads, int capacity) {
        if (threads < 1)
            throw new IllegalArgumentException("threads < 1");
        if (capacity < 1 || capacity > (1 << 30))
            throw new IllegalArgumentException("capacity out of range: " + capacity);
        var cap = capacity <= 2 ? 2 : Integer.highestOneBit(capacity - 1) << 1;   // power of two >= capacity
        this.name = name;
        this.lanes = new Lane[threads];
        for (var i = 0; i < threads; i++)
            lanes[i] = new Lane(cap);
    }

    int threadCount() { return lanes.length; }

    /** True once shutdown began: new items are rejected. */
    boolean isStopped() { return stopping; }

    int laneCapacity() { return lanes[0].mask + 1; }

    /** Starts the dispatcher threads (once); false if stopped. */
    boolean ensureStarted() {
        synchronized (lifecycle) {
            if (stopping)
                return false;
            if (!started) {
                started = true;
                for (var i = 0; i < lanes.length; i++) {
                    var lane = lanes[i];
                    var t = new Thread(() -> run(lane), name + "-events-" + i);
                    t.setDaemon(true);
                    lane.thread = t;
                    t.start();
                }
            }
            return true;
        }
    }

    /** Lane for a key of a cache: per-cache, per-key routing (design §10.6). */
    int laneFor(int cacheSeed, Object key) {
        var h = (key.hashCode() ^ cacheSeed) * 0x9E3779B9;
        h ^= h >>> 16;
        return (int) (((h & 0xFFFFFFFFL) * lanes.length) >>> 32);
    }

    /**
     * Enqueues item on a lane; called under the bin lock. Does not wake
     * the lane (call {@link #wake} after the lock is released).
     */
    boolean offer(int lane, Object item) {
        return !stopping && lanes[lane].offer(item);
    }

    /** Wakes the lane's thread if it parked; cheap when it is busy. */
    void wake(int lane) {
        var l = lanes[lane];
        // only the waker that clears the flag unparks: one unpark per park
        if (l.parked && PARKED.compareAndSet(l, true, false)) {
            LockSupport.unpark(l.thread);
        }
    }

    /** True if the calling thread is one of this dispatcher's threads. */
    boolean isDispatcherThread() {
        var me = Thread.currentThread();
        for (var l : lanes)
            if (l.thread == me)
                return true;
        return false;
    }

    /**
     * Waits until every item enqueued before this call has been delivered.
     * Returns at once (true) on a dispatcher thread, which cannot wait for
     * its own lane.
     *
     * @return false on timeout
     */
    boolean flush(long timeoutNanos) {
        if (isDispatcherThread())
            return true;
        var targets = new long[lanes.length];
        for (var i = 0; i < lanes.length; i++)
            targets[i] = lanes[i].producerIndex;
        var deadline = System.nanoTime() + timeoutNanos;
        for (var i = 0; i < lanes.length; i++) {
            var l = lanes[i];
            while (l.deliveredIndex < targets[i]) {
                if (l.thread == null || System.nanoTime() - deadline >= 0)
                    return false;
                LockSupport.parkNanos(this, 20_000L);
            }
        }
        return true;
    }

    /** Delivers what is queued, then stops the threads. Idempotent. */
    void shutdown(long timeoutNanos) {
        synchronized (lifecycle) {
            if (stopping)
                return;
            stopping = true;
        }
        var deadline = System.nanoTime() + timeoutNanos;
        for (var l : lanes) {
            var t = l.thread;
            if (t == null)
                continue;
            LockSupport.unpark(t);
            if (t == Thread.currentThread())
                continue;
            try {
                t.join(Math.max(1L, TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime())));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
        }
    }

    /**
     * Delivers one write's events (DELETED(EXPIRED) first, then its own)
     * to its mode-D registrations, unless its cache was killed by
     * destroyCacheNow, whose queued events are dropped.
     */
    private static void deliver(ObservableConcurrentHashMap.WriteOp op) {
        MapEvent<?,?> e1 = op.e1, e2 = op.e2;
        var map = (e1 != null ? e1 : e2).map();
        Throwable failure = null;           // a listener's Error: logged by run(), lane goes on
        if (e1 != null && !map.eventsDiscarded)
            failure = ListenerSupport.deliver(op.regs, Delivery.ASYNC, e1);
        if (e2 != null && !map.eventsDiscarded)
            failure = ListenerSupport.first(failure, ListenerSupport.deliver(op.regs, Delivery.ASYNC, e2));
        if (failure != null)
            ObservableConcurrentHashMap.rethrowListenerFailure(failure);
    }

    private void run(Lane lane) {
        var idle = 0;
        for (;;) {
            var item = lane.poll();
            if (item != null) {
                idle = 0;
                try {
                    deliver((ObservableConcurrentHashMap.WriteOp) item);
                } catch (Throwable ex) {         // never let the lane die
                    LOG.log(System.Logger.Level.ERROR, "event delivery failed", ex);
                }
                DELIVERED.setRelease(lane, lane.consumerIndex);   // no full fence per item
                continue;
            }
            if (stopping)
                return;                          // empty and stopping: queued work is done
            if (++idle < SPINS) {
                Thread.onSpinWait();
                continue;
            }
            if (idle < SPINS + YIELDS) {
                Thread.yield();
                continue;
            }
            // Dekker with offer()+wake(): set parked, then re-check the queue;
            // a producer CASes producerIndex, then reads parked.
            lane.parked = true;
            if (lane.isEmpty() && !stopping)
                LockSupport.parkNanos(this, PARK_NANOS);
            lane.parked = false;
            idle = 0;
        }
    }
}
