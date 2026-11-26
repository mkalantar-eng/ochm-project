package switchx.research.bench;

import java.io.IOException;
import java.io.PrintWriter;
import java.lang.management.ManagementFactory;
import java.lang.management.MemoryMXBean;
import java.lang.ref.Reference;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;

/**
 * Retained heap per entry: N entries (keys and values preallocated and shared,
 * so only the cache's own structures are counted), measured as the heap used
 * after full GCs, before and after filling the cache. TTLs are long, so
 * nothing expires. Each variant runs in its own JVM with the serial collector
 * (precise "used" numbers).
 *
 * <pre>
 *   CacheFootprintRunner [--entries 1000000] [variant ...]
 * </pre>
 */
public final class CacheFootprintRunner {

    static final String[] DEFAULT_VARIANTS = {
        "jdk:none",
        "ocm:none", "ocm:default", "ocm:perEntry",
        "ocmCache:default", "ocmCache:perEntry",
        "caffeine:none", "caffeine:default", "caffeine:perEntry",
        "coherence:none", "coherence:default", "coherence:perEntry"};

    public static void main(String[] args) throws Exception {
        int entries = 1_000_000;
        boolean child = false;
        List<String> variants = new ArrayList<>();
        for (int i = 0; i < args.length; i++) {
            switch (args[i]) {
                case "--entries" -> entries = Integer.parseInt(args[++i]);
                case "--child" -> child = true;
                default -> variants.add(args[i]);
            }
        }
        if (variants.isEmpty())
            variants.addAll(Arrays.asList(DEFAULT_VARIANTS));
        if (child) {
            System.out.println("RESULT " + measure(variants.get(0), entries));
            System.exit(0);
        }
        String header = String.format(Locale.ROOT, "%-20s %14s %14s", "variant", "bytes/entry", "vs jdk");
        System.out.println("==== Retained heap per entry: " + entries + " entries, Integer keys/values not counted ====");
        System.out.println("Legend: bytes/entry LOWER is better; vs jdk = extra bytes per entry over java.util.concurrent.ConcurrentHashMap");
        System.out.println(header);
        List<String> lines = new ArrayList<>();
        Double jdk = null;
        for (String v : variants) {
            Double b = spawn(v, entries);
            if (v.equals("jdk:none")) jdk = b;
            String line = b == null
                ? String.format(Locale.ROOT, "%-20s %14s", v, "FAILED")
                : String.format(Locale.ROOT, "%-20s %14.1f %14s", v, b,
                                jdk == null ? "" : String.format(Locale.ROOT, "%+.1f", b - jdk));
            System.out.println(line);
            lines.add(line);
        }
        String stamp = LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyyMMdd-HHmmss"));
        Path out = Path.of("target", "jmh-results", "footprint-" + stamp + ".txt");
        Files.createDirectories(out.getParent());
        try (PrintWriter w = new PrintWriter(Files.newBufferedWriter(out))) {
            w.println(header);
            lines.forEach(w::println);
        }
        System.out.println("Saved: " + out.toAbsolutePath());
    }

    private static Double spawn(String v, int entries) throws IOException, InterruptedException {
        List<String> cmd = new ArrayList<>();
        cmd.add(Path.of(System.getProperty("java.home"), "bin", "java").toString());
        cmd.addAll(Arrays.asList(CompareRunner.EXPORTS));
        cmd.addAll(List.of("-Xms2g", "-Xmx2g", "-XX:+UseSerialGC",
            "-cp", System.getProperty("java.class.path"), CacheFootprintRunner.class.getName(),
            "--child", "--entries", "" + entries, v));
        Process p = new ProcessBuilder(cmd).redirectErrorStream(true).start();
        Double r = null;
        for (String l : new String(p.getInputStream().readAllBytes()).split("\n"))
            if (l.startsWith("RESULT "))
                r = Double.parseDouble(l.substring(7).trim());
        return p.waitFor() == 0 ? r : null;
    }

    static double measure(String variant, int n) throws InterruptedException {
        Integer[] keys = new Integer[n];
        for (int i = 0; i < n; i++)
            keys[i] = i + 1_000_000;
        boolean perEntry = CacheAdapters.mode(variant).equals("perEntry");
        // warm-up build (loads classes, starts threads), then drop it
        build(variant, keys, perEntry, Math.min(n, 10_000)).close();
        long before = usedAfterGc();
        CacheAdapters.TtlCache c = build(variant, keys, perEntry, n);
        long after = usedAfterGc();
        if (c.liveNoMaintenance(n) != n)
            throw new IllegalStateException("expected " + n + " entries, got " + c.liveNoMaintenance(n));
        Reference.reachabilityFence(c);
        Reference.reachabilityFence(keys);
        c.close();
        return (after - before) / (double) n;
    }

    private static CacheAdapters.TtlCache build(String variant, Integer[] keys, boolean perEntry, int n) {
        // default capacity (the table grows as a real cache would)
        CacheAdapters.TtlCache c = CacheAdapters.create(CacheAdapters.impl(variant),
            CacheAdapters.Ttl.of(CacheAdapters.mode(variant), Duration.ofHours(1)), "none", 16, null);
        for (int i = 0; i < n; i++) {
            if (perEntry) c.putTtl(keys[i], keys[i], i);
            else c.put(keys[i], keys[i]);
        }
        return c;
    }

    private static long usedAfterGc() throws InterruptedException {
        MemoryMXBean mx = ManagementFactory.getMemoryMXBean();
        long best = Long.MAX_VALUE;
        for (int i = 0; i < 4; i++) {
            System.gc();
            Thread.sleep(100);
            best = Math.min(best, mx.getHeapMemoryUsage().getUsed());
        }
        return best;
    }
}
