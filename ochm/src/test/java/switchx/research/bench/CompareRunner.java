package switchx.research.bench;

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
 * Runs the standard map benchmarks for the JDK ConcurrentHashMap, the switchx copy
 * (ObservableConcurrentHashMap), Caffeine and Coherence CE, then prints a side-by-side
 * comparison with each column's difference to the JDK map.
 *
 * <p>Passes:
 * <ol>
 *   <li>{@code jdk} and {@code switchx} with identical JVM flags.</li>
 *   <li>{@code switchx} again with {@code -XX:-RestrictContended}. The copy is loaded by the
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
    static final String COL_SW = "switchx";
    static final String COL_SW_CONTENDED = "switchx -RestrictContended";

    public static void main(String[] args) throws RunnerException, IOException {
        boolean quick = false;
        boolean contendedVariant = true;
        String tag = "";
        List<String> jmhArgs = new ArrayList<>();
        for (String a : args) {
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

        // null: each benchmark's own @Param list (IterationBenchmark has jdk and switchx only)
        List<String> impls = cli.getParameter("impl").hasValue()
                ? new ArrayList<>(cli.getParameter("impl").get())
                : null;

        String stamp = LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyyMMdd-HHmmss")) + tag;
        Path outDir = Path.of("target", "jmh-results");
        Files.createDirectories(outDir);

        // column -> results
        Map<String, Collection<RunResult>> byColumn = new java.util.LinkedHashMap<>();

        byColumn.put("main", run(cli, quick, impls, new String[0],
                outDir.resolve("results-" + stamp + ".json")));

        if (contendedVariant && (impls == null || impls.contains(Maps.SWITCHX))) {
            byColumn.put(COL_SW_CONTENDED, run(cli, quick, List.of(Maps.SWITCHX),
                    new String[]{"-XX:-RestrictContended"},
                    outDir.resolve("results-" + stamp + "-unrestricted-contended.json")));
        }

        Table table = new Table();
        for (RunResult r : byColumn.get("main")) {
            table.add(r, r.getParams().getParam("impl"));
        }
        Collection<RunResult> variant = byColumn.get(COL_SW_CONTENDED);
        if (variant != null) {
            for (RunResult r : variant) {
                table.add(r, COL_SW_CONTENDED);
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

        Path csv = outDir.resolve("comparison-" + stamp + ".csv");
        try (PrintWriter w = new PrintWriter(Files.newBufferedWriter(csv))) {
            table.csv(w);
        }
        System.out.println();
        System.out.println("CSV:  " + csv.toAbsolutePath());
        System.out.println("JSON: " + outDir.toAbsolutePath() + "/results-" + stamp + "*.json");
    }

    private static Collection<RunResult> run(CommandLineOptions cli, boolean quick, List<String> impls,
                                             String[] extraJvmArgs, Path json) throws RunnerException {
        ChainedOptionsBuilder b = new OptionsBuilder().parent(cli);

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
            BenchmarkParams p = r.getParams();
            String full = p.getBenchmark();
            String pkg = CompareRunner.class.getPackageName() + ".";
            String bench = full.startsWith(pkg) ? full.substring(pkg.length()) : full;

            StringBuilder ps = new StringBuilder();
            for (String k : new java.util.TreeSet<>(p.getParamsKeys())) {
                if (!k.equals("impl")) {
                    if (!ps.isEmpty()) ps.append(',');
                    ps.append(k).append('=').append(p.getParam(k));
                }
            }
            String mode = p.getMode().shortLabel();
            put(bench, ps.toString(), p.getThreads(), mode, column, r.getPrimaryResult());

            // @Group members (and profiler outputs, if any) come as secondary results
            for (Map.Entry<String, Result> e : r.getSecondaryResults().entrySet()) {
                put(bench + ":" + e.getKey(), ps.toString(), p.getThreads(), mode, column, e.getValue());
            }
        }

        private void put(String bench, String params, int threads, String mode, String column, Result res) {
            String key = bench + "|" + params + "|" + String.format("%04d", threads) + "|" + mode;
            rows.computeIfAbsent(key, k -> new Row(bench, params, threads, mode))
                    .cells.put(column, new Cell(res.getScore(), res.getScoreError(), res.getScoreUnit()));
        }

        /** Positive = b is faster than a. */
        static String delta(Row row, Cell a, Cell b) {
            if (a == null || b == null || a.score == 0 || b.score == 0) return "";
            boolean higherIsBetter = row.mode.equals(Mode.Throughput.shortLabel());
            double rel = higherIsBetter ? b.score / a.score - 1 : a.score / b.score - 1;
            double err = (Double.isNaN(a.error) ? 0 : a.error) + (Double.isNaN(b.error) ? 0 : b.error);
            boolean noise = Math.abs(a.score - b.score) <= err;
            return String.format(Locale.ROOT, "%+.1f%%%s", rel * 100, noise ? " ~" : "");
        }

        static String fmt(Cell c) {
            if (c == null) return "-";
            return Double.isNaN(c.error)
                    ? String.format(Locale.ROOT, "%.3f", c.score)
                    : String.format(Locale.ROOT, "%.3f ± %.3f", c.score, c.error);
        }

        static final List<String> IMPL_COLUMNS = List.of(COL_JDK, COL_SW, Maps.CAFFEINE, Maps.COHERENCE);

        /** The columns present in this table, in a fixed order. */
        List<String> columns(boolean withVariant) {
            List<String> cols = new ArrayList<>();
            for (String c : IMPL_COLUMNS)
                if (rows.values().stream().anyMatch(r -> r.cells.containsKey(c))) cols.add(c);
            if (withVariant) cols.add(COL_SW_CONTENDED);
            return cols;
        }

        void print(java.io.PrintStream out, boolean withVariant) {
            List<String> cols = columns(withVariant);
            StringBuilder f = new StringBuilder("%-50s %-13s %3s %-5s %-10s");
            List<Object> hdr = new ArrayList<>(List.of("Benchmark", "Params", "Thr", "Mode", "Unit"));
            for (String c : cols) {
                f.append(c.equals(COL_JDK) ? " %24s" : " %24s %11s");
                hdr.add(c);
                if (!c.equals(COL_JDK)) hdr.add("delta");
            }
            String fmt = f.append("%n").toString();
            out.printf(fmt, hdr.toArray());
            for (Row row : rows.values()) {
                Cell j = row.cells.get(COL_JDK);
                String unit = row.cells.values().stream().findFirst().map(c -> c.unit).orElse("");
                List<Object> vals = new ArrayList<>(List.of(row.bench, row.params, row.threads, row.mode, unit));
                for (String c : cols) {
                    Cell x = row.cells.get(c);
                    vals.add(fmt(x));
                    if (!c.equals(COL_JDK)) vals.add(delta(row, j, x));
                }
                out.printf(fmt, vals.toArray());
            }
        }

        void csv(PrintWriter w) {
            List<String> cols = columns(rows.values().stream().anyMatch(r -> r.cells.containsKey(COL_SW_CONTENDED)));
            StringBuilder h = new StringBuilder("benchmark,params,threads,mode,unit");
            for (String c : cols) {
                String n = c.replace(' ', '_').replace("-", "");
                h.append(',').append(n).append(',').append(n).append("_error");
            }
            w.println(h);
            for (Row row : rows.values()) {
                String unit = row.cells.values().stream().findFirst().map(c -> c.unit).orElse("");
                StringBuilder l = new StringBuilder(String.format(Locale.ROOT, "%s,\"%s\",%d,%s,%s",
                        row.bench, row.params, row.threads, row.mode, unit));
                for (String c : cols) l.append(',').append(num(row.cells.get(c)));
                w.println(l);
            }
        }

        private static String num(Cell c) {
            return c == null ? "," : String.format(Locale.ROOT, "%s,%s", c.score, c.error);
        }
    }

    private CompareRunner() {}

}
