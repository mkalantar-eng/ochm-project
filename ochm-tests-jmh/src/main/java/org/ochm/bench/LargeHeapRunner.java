package org.ochm.bench;

import java.lang.management.GarbageCollectorMXBean;
import java.lang.management.ManagementFactory;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;
import java.util.concurrent.locks.LockSupport;

import javax.management.NotificationEmitter;
import javax.management.openmbean.CompositeData;

import com.sun.management.GarbageCollectionNotificationInfo;

/**
 * Large-heap stress and comparison: one workload, one implementation, one JVM.
 * Meant for heaps above 32 GB (no compressed oops) with G1; see {@code large-heap.sh}.
 *
 * <pre>
 *   LargeHeapRunner --workload populate|mixed|churn|removeChurn --variant impl:mode
 *                   [--keys N] [--threads T] [--seconds S] [--ttl-s X] [--rate R]
 *                   [--min-available-gb G] [--sample-s S]   (removeChurn live-heap sampling, default 30)
 * </pre>
 * Variants are those of {@link CacheAdapters} (jdk:none, ocm:none, ocm:default,
 * ocmCache:default, caffeine:none, caffeine:default, ...).
 * <ul>
 *   <li><b>populate</b>: T threads insert N keys; time, and live heap per entry.</li>
 *   <li><b>mixed</b>: populate N, then S seconds of 90 % get, 8 % put, 2 % remove on
 *       random keys; throughput, GC pauses, live heap at the end.</li>
 *   <li><b>churn</b>: fresh keys at a paced total rate R with TTL X for S seconds; the
 *       entries kept against the ideal R x X, then an idle phase. jdk:none removes each
 *       key X seconds of inserts later itself (the ideal).</li>
 *   <li><b>removeChurn</b>: N live keys with a 1 h TTL; each op puts a fresh key and
 *       removes the oldest, at full speed; live heap (full GC) every 30 s. Shows memory
 *       kept for removed entries.</li>
 * </ul>
 * Keys are Integers; each entry's key object is also its value. Explicit full GCs
 * (to measure live heap) are excluded from the pause statistics. A watchdog exits
 * (status 3) if the machine's MemAvailable drops below the given limit.
 */
public final class LargeHeapRunner {

    public static void main(String[] args) throws Exception {
        String workload = "mixed", variant = "ocm:none";
        int keys = 50_000_000, threads = Runtime.getRuntime().availableProcessors();
        int seconds = 120, ttlS = 20;
        long rate = 2_000_000;
        double minAvailableGb = 4;
        int sampleS = 30;
        for (var i = 0; i < args.length; i++) {
            switch (args[i]) {
                case "--workload" -> workload = args[++i];
                case "--variant" -> variant = args[++i];
                case "--keys" -> keys = Integer.parseInt(args[++i]);
                case "--threads" -> threads = Integer.parseInt(args[++i]);
                case "--seconds" -> seconds = Integer.parseInt(args[++i]);
                case "--ttl-s" -> ttlS = Integer.parseInt(args[++i]);
                case "--rate" -> rate = Long.parseLong(args[++i]);
                case "--min-available-gb" -> minAvailableGb = Double.parseDouble(args[++i]);
                case "--sample-s" -> sampleS = Integer.parseInt(args[++i]);
                default -> throw new IllegalArgumentException("unknown option " + args[i]);
            }
        }
        startWatchdog(minAvailableGb);
        var r = new Result(workload, variant, threads);
        r.put("maxHeapGB", Runtime.getRuntime().maxMemory() / 1e9);
        r.put("compressedOops", ManagementFactory.getPlatformMXBean(com.sun.management.HotSpotDiagnosticMXBean.class)
            .getVMOption("UseCompressedOops").getValue());
        var gc = new GcMonitor();
        var base = liveHeap();
        r.put("baseMB", base / 1e6);
        var ttl = workload.equals("churn") ? Duration.ofSeconds(ttlS) : Duration.ofHours(1);
        var capacity = workload.equals("churn") ? (int) Math.min(Integer.MAX_VALUE / 2, rate * ttlS) : keys;
        var c = CacheAdapters.create(CacheAdapters.impl(variant),
            CacheAdapters.Ttl.of(CacheAdapters.mode(variant), ttl), "none", capacity, null);
        switch (workload) {
            case "populate" -> populate(c, keys, threads, r, base);
            case "mixed" -> {
                populate(c, keys, threads, r, base);
                mixed(c, keys, threads, seconds, r, gc, base);
            }
            case "churn" -> churn(c, variant, threads, seconds, ttlS, rate, r, gc, base);
            case "removeChurn" -> {
                populate(c, keys, threads, r, base);
                removeChurn(c, keys, threads, seconds, sampleS, r, gc, base);
            }
            default -> throw new IllegalArgumentException("unknown workload " + workload);
        }
        r.put("rssPeakMB", procStatusKb("VmHWM") / 1e3);
        System.out.println(r);
        c.close();
        System.exit(0);
    }

    // ---------------- workloads

    static void populate(CacheAdapters.TtlCache c, int keys, int threads, Result r, long base)
            throws InterruptedException {
        var t0 = System.nanoTime();
        run(threads, t -> {
            for (var k = t; k < keys; k += threads) {
                Integer x = k;
                c.put(x, x);
            }
        });
        var secs = (System.nanoTime() - t0) / 1e9;
        r.put("populateS", secs);
        r.put("populateMops", keys / secs / 1e6);
        var live = liveHeap();
        r.put("populatedMB", live / 1e6);
        r.put("bytesPerEntry", (double) (live - base) / keys);
        r.put("size", c.size());
        log("populated %,d keys in %.1f s; live heap %.0f MB (%.1f B/entry)", keys, secs, live / 1e6,
            (double) (live - base) / keys);
    }

    static void mixed(CacheAdapters.TtlCache c, int keys, int threads, int seconds, Result r,
                      GcMonitor gc, long base) throws InterruptedException {
        var ops = new LongAdder();
        var stop = new AtomicLong(System.nanoTime() + seconds * 1_000_000_000L);
        gc.start();
        var t0 = System.nanoTime();
        var sampler = sampler("mixed", ops, c, stop);
        run(threads, t -> {
            var rnd = ThreadLocalRandom.current();
            long n = 0;
            var end = stop.get();
            for (;;) {
                Integer k = rnd.nextInt(keys);
                var p = rnd.nextInt(100);
                if (p < 90) c.get(k);
                else if (p < 98) c.put(k, k);
                else c.remove(k);
                if ((++n & 1023) == 0) {
                    ops.add(1024);
                    if (System.nanoTime() > end) break;
                }
            }
        });
        var secs = (System.nanoTime() - t0) / 1e9;
        sampler.interrupt();
        gc.stop(r);
        r.put("Mops", ops.sum() / secs / 1e6);
        r.put("size", c.size());
        var live = liveHeap();
        r.put("endMB", live / 1e6);
        r.put("endBytesPerEntry", (double) (live - base) / Math.max(1, c.size()));
    }

    static void churn(CacheAdapters.TtlCache c, String variant, int threads, int seconds, int ttlS,
                      long rate, Result r, GcMonitor gc, long base) throws InterruptedException {
        var emulate = CacheAdapters.mode(variant).equals("none");   // jdk: remove TTL-old keys itself
        var perThread = (double) rate / threads;
        var window = (long) (perThread * ttlS);
        var inserted = new LongAdder();
        var stop = new AtomicLong(System.nanoTime() + seconds * 1_000_000_000L);
        var sizes = Collections.synchronizedList(new ArrayList<Long>());
        gc.start();
        var t0 = System.nanoTime();
        var sampler = Thread.ofPlatform().daemon().start(() -> {
            try {
                for (;;) {
                    Thread.sleep(5000);
                    var s = c.size();
                    var el = (System.nanoTime() - t0) / 1e9;
                    if (el > ttlS + 5) sizes.add(s);        // steady state only
                    log("churn t=%.0fs inserted=%,d size=%,d ideal=%,.0f", el, inserted.sum(), s,
                        Math.min(el, ttlS) * inserted.sum() / el);
                }
            } catch (InterruptedException e) { /* done */ }
        });
        run(threads, t -> {
            var start = System.nanoTime();
            var end = stop.get();
            for (long j = 0;; j++) {
                Integer k = (int) (t + (long) threads * j);
                c.put(k, k);
                if (emulate && j >= window)
                    c.remove((int) (t + (long) threads * (j - window)));
                if ((j & 255) == 255) {
                    inserted.add(256);
                    var now = System.nanoTime();
                    if (now > end) break;
                    var due = start + (long) ((j + 1) / perThread * 1e9);
                    if (due > now) LockSupport.parkNanos(due - now);
                }
            }
        });
        var secs = (System.nanoTime() - t0) / 1e9;
        sampler.interrupt();
        gc.stop(r);
        var achieved = inserted.sum() / secs;
        var ideal = achieved * ttlS;
        r.put("Mops", achieved / 1e6);
        r.put("ideal", ideal);
        var maxSize = sizes.stream().mapToLong(Long::longValue).max().orElse(0);
        var meanSize = sizes.stream().mapToLong(Long::longValue).average().orElse(0);
        r.put("keptMean/ideal", meanSize / ideal);
        r.put("keptMax/ideal", maxSize / ideal);
        var live = liveHeap();
        r.put("endMB", live / 1e6);
        r.put("bytesPerIdealEntry", (live - base) / ideal);
        Thread.sleep(Duration.ofSeconds(ttlS + 10));        // idle: no calls at all
        r.put("idleSize", c.size());
        r.put("idleMB", liveHeap() / 1e6);
    }

    static void removeChurn(CacheAdapters.TtlCache c, int keys, int threads, int seconds, int sampleS, Result r,
                            GcMonitor gc, long base) throws InterruptedException {
        var ops = new LongAdder();
        var stop = new AtomicLong(System.nanoTime() + seconds * 1_000_000_000L);
        var window = keys / threads;                        // keys each thread keeps live
        var samples = Collections.synchronizedList(new ArrayList<Double>());
        gc.start();
        var t0 = System.nanoTime();
        var sampler = Thread.ofPlatform().daemon().start(() -> {
            try {
                for (;;) {
                    Thread.sleep(sampleS * 1000L);
                    var live = liveHeap();
                    samples.add((live - base) / 1e6);
                    log("removeChurn t=%.0fs ops=%,d size=%,d liveHeap=%.0f MB",
                        (System.nanoTime() - t0) / 1e9, ops.sum(), c.size(), live / 1e6);
                }
            } catch (InterruptedException e) { /* done */ }
        });
        run(threads, t -> {
            var end = stop.get();
            for (long j = window;; j++) {                   // keys t + threads * [0, window) are live
                Integer k = (int) (t + (long) threads * j);
                c.put(k, k);
                c.remove((int) (t + (long) threads * (j - window)));
                if ((j & 1023) == 1023) {
                    ops.add(1024);
                    if (System.nanoTime() > end) break;
                }
            }
        });
        var secs = (System.nanoTime() - t0) / 1e9;
        sampler.interrupt();
        gc.stop(r);
        r.put("Mops", ops.sum() / secs / 1e6);
        r.put("size", c.size());
        r.put("liveHeapSamplesMB", samples.toString().replace(" ", ""));
        var live = liveHeap();
        r.put("endMB", live / 1e6);
        r.put("endBytesPerEntry", (double) (live - base) / keys);
        r.put("maxSampleBytesPerEntry", samples.stream().mapToDouble(Double::doubleValue).max().orElse(0) * 1e6 / keys);
    }

    // ---------------- helpers

    interface Body { void run(int thread); }

    static void run(int threads, Body body) throws InterruptedException {
        var ts = new Thread[threads];
        var failure = new AtomicLong();
        for (var t = 0; t < threads; t++) {
            var id = t;
            ts[t] = Thread.ofPlatform().name("worker-" + t).start(() -> {
                try {
                    body.run(id);
                } catch (Throwable e) {
                    failure.incrementAndGet();
                    e.printStackTrace();
                }
            });
        }
        for (var t : ts) t.join();
        if (failure.get() != 0) {
            System.out.println("FAILED: " + failure.get() + " worker(s) threw");
            System.exit(2);
        }
    }

    static Thread sampler(String name, LongAdder ops, CacheAdapters.TtlCache c, AtomicLong stop) {
        var t0 = System.nanoTime();
        return Thread.ofPlatform().daemon().start(() -> {
            try {
                long prev = 0;
                for (;;) {
                    Thread.sleep(10_000);
                    var n = ops.sum();
                    log("%s t=%.0fs %.1f Mops/s size=%,d heapUsed=%.0f MB", name, (System.nanoTime() - t0) / 1e9,
                        (n - prev) / 10e6, c.size(), heapUsed() / 1e6);
                    prev = n;
                }
            } catch (InterruptedException e) { /* done */ }
        });
    }

    /** Heap used after two explicit full GCs. */
    static long liveHeap() {
        System.gc();
        System.gc();
        return heapUsed();
    }

    static long heapUsed() {
        return ManagementFactory.getMemoryMXBean().getHeapMemoryUsage().getUsed();
    }

    static long procStatusKb(String field) {
        try {
            for (var line : Files.readAllLines(Path.of("/proc/self/status")))
                if (line.startsWith(field + ":"))
                    return Long.parseLong(line.replaceAll("\\D+", ""));
        } catch (Exception e) { /* not Linux */ }
        return -1;
    }

    /** Exits the JVM if the machine runs low on memory, so other processes are never at risk. */
    static void startWatchdog(double minAvailableGb) {
        Thread.ofPlatform().daemon().name("memory-watchdog").start(() -> {
            for (;;) {
                try {
                    for (var line : Files.readAllLines(Path.of("/proc/meminfo"))) {
                        if (line.startsWith("MemAvailable:")) {
                            var gb = Long.parseLong(line.replaceAll("\\D+", "")) / 1e6;
                            if (gb < minAvailableGb) {
                                System.out.printf(Locale.ROOT, "ABORTED: MemAvailable %.1f GB < %.1f GB%n", gb, minAvailableGb);
                                Runtime.getRuntime().halt(3);
                            }
                        }
                    }
                    Thread.sleep(500);
                } catch (Exception e) {
                    return;
                }
            }
        });
    }

    static void log(String fmt, Object... args) {
        System.out.println("  " + String.format(Locale.ROOT, fmt, args));
    }

    /** GC pauses (explicit System.gc() excluded) while measuring. */
    static final class GcMonitor {
        final List<Long> pausesMs = Collections.synchronizedList(new ArrayList<>());
        volatile boolean measuring;
        long count0, time0;

        GcMonitor() {
            for (GarbageCollectorMXBean b : ManagementFactory.getGarbageCollectorMXBeans()) {
                ((NotificationEmitter) b).addNotificationListener((n, h) -> {
                    if (!measuring || !n.getType().equals(GarbageCollectionNotificationInfo.GARBAGE_COLLECTION_NOTIFICATION))
                        return;
                    var info = GarbageCollectionNotificationInfo.from((CompositeData) n.getUserData());
                    if (info.getGcCause().equals("System.gc()") || info.getGcName().equals("G1 Concurrent GC")
                        && !info.getGcCause().contains("Remark") && !info.getGcCause().contains("Cleanup"))
                        return;
                    pausesMs.add(info.getGcInfo().getDuration());
                }, null, null);
            }
        }

        void start() {
            pausesMs.clear();
            measuring = true;
        }

        void stop(Result r) {
            measuring = false;
            List<Long> p;
            synchronized (pausesMs) { p = new ArrayList<>(pausesMs); }
            Collections.sort(p);
            r.put("pauses", p.size());
            r.put("pauseTotalMs", p.stream().mapToLong(Long::longValue).sum());
            r.put("pauseP50Ms", p.isEmpty() ? 0 : p.get(p.size() / 2));
            r.put("pauseP99Ms", p.isEmpty() ? 0 : p.get(Math.min(p.size() - 1, (int) (p.size() * 0.99))));
            r.put("pauseMaxMs", p.isEmpty() ? 0 : p.get(p.size() - 1));
        }
    }

    static final class Result {
        final StringBuilder sb = new StringBuilder("RESULT");
        Result(String workload, String variant, int threads) {
            put("workload", workload);
            put("variant", variant);
            put("threads", threads);
        }
        void put(String k, Object v) {
            sb.append(' ').append(k).append('=');
            sb.append(v instanceof Double d ? String.format(Locale.ROOT, "%.3f", d) : String.valueOf(v));
        }
        @Override public String toString() { return sb.toString(); }
    }
}
