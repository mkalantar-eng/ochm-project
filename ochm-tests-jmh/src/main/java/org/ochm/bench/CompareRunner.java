package org.ochm.bench;

import java.io.IOException;
import java.io.PrintWriter;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;

import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.infra.BenchmarkParams;
import org.openjdk.jmh.results.Result;
import org.openjdk.jmh.results.RunResult;
import org.openjdk.jmh.results.format.ResultFormatType;
import org.openjdk.jmh.runner.Runner;
import org.openjdk.jmh.runner.RunnerException;
import org.openjdk.jmh.runner.options.ChainedOptionsBuilder;
import org.openjdk.jmh.runner.options.CommandLineOptionException;
import org.openjdk.jmh.runner.options.CommandLineOptions;
import org.openjdk.jmh.runner.options.OptionsBuilder;
import org.openjdk.jmh.runner.options.TimeValue;

/**
 * Runs the standard map benchmarks for the JDK ConcurrentHashMap, the ochm copy
 * (ObservableConcurrentHashMap), Caffeine and Coherence CE, then prints a side-by-side
 * comparison with each column's difference to the JDK map.
 *
 * <p>Passes:
 * <ol>
 *   <li>{@code jdk} and {@code ochm} with identical JVM flags.</li>
 *   <li>{@code ochm} again with {@code -XX:-RestrictContended}. The copy is loaded by the
 *       application class loader, so HotSpot ignores its {@code @Contended} annotation on
 *       CounterCell unless that flag is given. This pass separates "the code changes" from
 *       "lost CounterCell padding". Skip it with {@code --no-contended-variant}.</li>
 * </ol>
 *
 * <p>Own options: {@code --quick} (1 fork, 3x1s warmup, 3x1s measurement),
 * {@code --no-contended-variant}, {@code --pollute} (warm both maps up with mixed key types first, see
 * {@link Maps#pollute()}). Every other argument is passed to JMH unchanged
 * (e.g. a benchmark regex, {@code -f 3}, {@code -p size=1000}, {@code -prof gc}).
 */
public final class CompareRunner {

    /** Must match ${jdk.internal.exports} in pom.xml. */
    static final String[] EXPORTS = {
            "--add-exports", "java.base/jdk.internal.misc=ALL-UNNAMED",
            "--add-exports", "java.base/jdk.internal.util=ALL-UNNAMED",
            "--add-exports", "java.base/jdk.internal.vm.annotation=ALL-UNNAMED",
            "--add-exports", "java.base/jdk.internal.access=ALL-UNNAMED",
    };
    /** Same fixed heap for every fork so GC sizing is not a variable. */
    static final String[] HEAP = {"-Xms2g", "-Xmx2g", "-XX:+AlwaysPreTouch"};

    static boolean pollute;

    static final String COL_JDK = "jdk";
    static final String COL_OCHM = "ochm";
    static final String COL_OCHM_CONTENDED = "ochm -RestrictContended";

    public static void main(String[] args) throws RunnerException, IOException {
        var quick = false;
        var contendedVariant = true;
        var tag = "";
        List<String> jmhArgs = new ArrayList<>();
        for (var a : args) {
            switch (a) {
                case "--quick" -> quick = true;
                case "--no-contended-variant" -> contendedVariant = false;
                case "--pollute" -> { pollute = true; tag = "-polluted"; }
                case "-h", "-l", "-lp", "-lprof", "-lrf" -> {
                    org.openjdk.jmh.Main.main(args);
                    return;
                }
                default -> jmhArgs.add(a);
            }
        }

        CommandLineOptions cli;
        try {
            cli = new CommandLineOptions(jmhArgs.toArray(String[]::new));
        } catch (CommandLineOptionException e) {
            System.err.println("Bad JMH options: " + e.getMessage());
            System.exit(1);
            return;
        }

        // null: each benchmark's own @Param list (IterationBenchmark has jdk and ochm only)
        List<String> impls = cli.getParameter("impl").hasValue()
                ? new ArrayList<>(cli.getParameter("impl").get())
                : null;

        var stamp = LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyyMMdd-HHmmss")) + tag;
        var outDir = Path.of("target", "jmh-results");
        Files.createDirectories(outDir);

        // column -> results
        Map<String, Collection<RunResult>> byColumn = new java.util.LinkedHashMap<>();

        byColumn.put("main", run(cli, quick, impls, new String[0],
                outDir.resolve("results-" + stamp + ".json")));

        if (contendedVariant && (impls == null || impls.contains(Maps.OCHM))) {
            byColumn.put(COL_OCHM_CONTENDED, run(cli, quick, List.of(Maps.OCHM),
                    new String[]{"-XX:-RestrictContended"},
                    outDir.resolve("results-" + stamp + "-unrestricted-contended.json")));
        }

        var table = new Table();
        for (var r : byColumn.get("main")) {
            table.add(r, r.getParams().getParam("impl"));
        }
        var variant = byColumn.get(COL_OCHM_CONTENDED);
        if (variant != null) {
            for (var r : variant) {
                table.add(r, COL_OCHM_CONTENDED);
            }
        }

        System.out.println();
        System.out.println("==== ConcurrentHashMap comparison  (JVM: " + System.getProperty("java.vm.name") + " "
                + System.getProperty("java.runtime.version") + ", CPUs: " + Runtime.getRuntime().availableProcessors() + ") ====");
        System.out.println("key-type profile pollution: " + (pollute ? "ON (both maps warmed up with mixed key types)" : "off"));
        System.out.println("thrpt (ops/us): HIGHER is better; avgt (us/op, ms/op): LOWER is better");
        System.out.println("delta: each column vs jdk; positive = faster than jdk; '~' = difference within combined 99.9% error");
        System.out.println();
        table.print(System.out, variant != null);

        var csv = outDir.resolve("comparison-" + stamp + ".csv");
        try (var w = new PrintWriter(Files.newBufferedWriter(csv))) {
            table.csv(w);
        }
        System.out.println();
        System.out.println("CSV:  " + csv.toAbsolutePath());
        System.out.println("JSON: " + outDir.toAbsolutePath() + "/results-" + stamp + "*.json");
    }

    private static Collection<RunResult> run(CommandLineOptions cli, boolean quick, List<String> impls,
                                             String[] extraJvmArgs, Path json) throws RunnerException {
        var b = new OptionsBuilder().parent(cli);

        if (cli.getIncludes().isEmpty()) {
            // the Cache* benchmarks have their own runner (CacheCompareRunner)
            b.include(CompareRunner.class.getPackageName()
                      + "\\.(Read|Write|Compute|Mixed|Populate|Iteration)Benchmark");
        }
        if (impls != null) b.param("impl", impls.toArray(String[]::new));

        List<String> jvmArgs = new ArrayList<>();
        jvmArgs.addAll(Arrays.asList(EXPORTS));
        jvmArgs.addAll(Arrays.asList(HEAP));
        if (pollute) jvmArgs.add("-Dbench.pollute=true");
        jvmArgs.addAll(Arrays.asList(extraJvmArgs));
        if (cli.getJvmArgsAppend().hasValue()) {
            jvmArgs.addAll(cli.getJvmArgsAppend().get());
        }
        b.jvmArgsAppend(jvmArgs.toArray(String[]::new));

        if (!cli.getForkCount().hasValue()) b.forks(quick ? 1 : 2);
        if (!cli.getWarmupIterations().hasValue()) b.warmupIterations(quick ? 3 : 5);
        if (!cli.getWarmupTime().hasValue()) b.warmupTime(TimeValue.seconds(1));
        if (!cli.getMeasurementIterations().hasValue()) b.measurementIterations(quick ? 3 : 5);
        if (!cli.getMeasurementTime().hasValue()) b.measurementTime(TimeValue.seconds(1));
        if (!cli.getTimeout().hasValue()) b.timeout(TimeValue.minutes(5));

        b.result(json.toString()).resultFormat(ResultFormatType.JSON);
        return new Runner(b.build()).run();
    }

    /** Rows keyed by benchmark + non-impl params + threads; columns by implementation. */
    static final class Table {
        record Cell(double score, double error, String unit) {}
        static final class Row {
            final String bench, params, mode;
            final int threads;
            final Map<String, Cell> cells = new java.util.HashMap<>();
            Row(String bench, String params, int threads, String mode) {
                this.bench = bench; this.params = params; this.threads = threads; this.mode = mode;
            }
        }

        final Map<String, Row> rows = new TreeMap<>();

        void add(RunResult r, String column) {
            var p = r.getParams();
            var full = p.getBenchmark();
            var pkg = CompareRunner.class.getPackageName() + ".";
            String bench = full.startsWith(pkg) ? full.substring(pkg.length()) : full;

            var ps = new StringBuilder();
            for (var k : new java.util.TreeSet<>(p.getParamsKeys())) {
                if (!k.equals("impl")) {
                    if (!ps.isEmpty()) ps.append(',');
                    ps.append(k).append('=').append(p.getParam(k));
                }
            }
            var mode = p.getMode().shortLabel();
            put(bench, ps.toString(), p.getThreads(), mode, column, r.getPrimaryResult());

            // @Group members (and profiler outputs, if any) come as secondary results
            for (var e : r.getSecondaryResults().entrySet()) {
                put(bench + ":" + e.getKey(), ps.toString(), p.getThreads(), mode, column, e.getValue());
            }
        }

        private void put(String bench, String params, int threads, String mode, String column, Result res) {
            var key = bench + "|" + params + "|" + String.format("%04d", threads) + "|" + mode;
            rows.computeIfAbsent(key, k -> new Row(bench, params, threads, mode))
                    .cells.put(column, new Cell(res.getScore(), res.getScoreError(), res.getScoreUnit()));
        }

        /** Positive = b is faster than a. */
        static String delta(Row row, Cell a, Cell b) {
            if (a == null || b == null || a.score == 0 || b.score == 0) return "";
            var higherIsBetter = row.mode.equals(Mode.Throughput.shortLabel());
            double rel = higherIsBetter ? b.score / a.score - 1 : a.score / b.score - 1;
            var err = (Double.isNaN(a.error) ? 0 : a.error) + (Double.isNaN(b.error) ? 0 : b.error);
            var noise = Math.abs(a.score - b.score) <= err;
            return String.format(Locale.ROOT, "%+.1f%%%s", rel * 100, noise ? " ~" : "");
        }

        static String fmt(Cell c) {
            if (c == null) return "-";
            return Double.isNaN(c.error)
                    ? String.format(Locale.ROOT, "%.3f", c.score)
                    : String.format(Locale.ROOT, "%.3f ± %.3f", c.score, c.error);
        }

        static final List<String> IMPL_COLUMNS = List.of(COL_JDK, COL_OCHM, Maps.OCHM_TTL, Maps.OCHM_CACHE,
                Maps.CAFFEINE, Maps.COHERENCE);

        /** The columns present in this table, in a fixed order. */
        List<String> columns(boolean withVariant) {
            List<String> cols = new ArrayList<>();
            for (var c : IMPL_COLUMNS)
                if (rows.values().stream().anyMatch(r -> r.cells.containsKey(c))) cols.add(c);
            if (withVariant) cols.add(COL_OCHM_CONTENDED);
            return cols;
        }

        void print(java.io.PrintStream out, boolean withVariant) {
            var cols = columns(withVariant);
            var f = new StringBuilder("%-50s %-13s %3s %-5s %-10s");
            List<Object> hdr = new ArrayList<>(List.of("Benchmark", "Params", "Thr", "Mode", "Unit"));
            for (var c : cols) {
                f.append(c.equals(COL_JDK) ? " %24s" : " %24s %11s");
                hdr.add(c);
                if (!c.equals(COL_JDK)) hdr.add("delta");
            }
            var fmt = f.append("%n").toString();
            out.printf(fmt, hdr.toArray());
            for (var row : rows.values()) {
                var j = row.cells.get(COL_JDK);
                var unit = row.cells.values().stream().findFirst().map(c -> c.unit).orElse("");
                List<Object> vals = new ArrayList<>(List.of(row.bench, row.params, row.threads, row.mode, unit));
                for (var c : cols) {
                    var x = row.cells.get(c);
                    vals.add(fmt(x));
                    if (!c.equals(COL_JDK)) vals.add(delta(row, j, x));
                }
                out.printf(fmt, vals.toArray());
            }
        }

        void csv(PrintWriter w) {
            var cols = columns(rows.values().stream().anyMatch(r -> r.cells.containsKey(COL_OCHM_CONTENDED)));
            var h = new StringBuilder("benchmark,params,threads,mode,unit");
            for (var c : cols) {
                var n = c.replace(' ', '_').replace("-", "");
                h.append(',').append(n).append(',').append(n).append("_error");
            }
            w.println(h);
            for (var row : rows.values()) {
                var unit = row.cells.values().stream().findFirst().map(c -> c.unit).orElse("");
                var l = new StringBuilder(String.format(Locale.ROOT, "%s,\"%s\",%d,%s,%s",
                        row.bench, row.params, row.threads, row.mode, unit));
                for (var c : cols) l.append(',').append(num(row.cells.get(c)));
                w.println(l);
            }
        }

        private static String num(Cell c) {
            return c == null ? "," : String.format(Locale.ROOT, "%s,%s", c.score, c.error);
        }
    }

    private CompareRunner() {}

}
