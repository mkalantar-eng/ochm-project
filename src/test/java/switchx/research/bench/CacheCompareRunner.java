package switchx.research.bench;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;

import org.openjdk.jmh.infra.BenchmarkParams;
import org.openjdk.jmh.results.Result;
import org.openjdk.jmh.results.RunResult;
import org.openjdk.jmh.results.format.ResultFormatType;
import org.openjdk.jmh.runner.Runner;
import org.openjdk.jmh.runner.options.ChainedOptionsBuilder;
import org.openjdk.jmh.runner.options.CommandLineOptionException;
import org.openjdk.jmh.runner.options.CommandLineOptions;
import org.openjdk.jmh.runner.options.OptionsBuilder;
import org.openjdk.jmh.runner.options.TimeValue;

/**
 * Runs the Cache* JMH benchmarks (ours vs Caffeine vs Coherence CE) and prints
 * one row per benchmark + mode + threads, one column per implementation.
 * Each cell is ops/us with its 99.9% error, and the ratio to our map
 * ({@code ocm}, or {@code ocmCache} when the row has no {@code ocm}).
 *
 * <p>Own option: {@code --quick} (1 fork, 3x1 s warm-up, 3x1 s measurement).
 * Everything else goes to JMH (a benchmark regex, {@code -p variant=...}, {@code -f 3}, ...).
 */
public final class CacheCompareRunner {

    static final List<String> COLUMNS = List.of("jdk", "ocm", "ocmCache", "caffeine", "coherence");

    public static void main(String[] args) throws Exception {
        boolean quick = false;
        List<String> jmhArgs = new ArrayList<>();
        for (String a : args) {
            if (a.equals("--quick")) quick = true;
            else jmhArgs.add(a);
        }
        CommandLineOptions cli;
        try {
            cli = new CommandLineOptions(jmhArgs.toArray(String[]::new));
        } catch (CommandLineOptionException e) {
            System.err.println("Bad JMH options: " + e.getMessage());
            System.exit(1);
            return;
        }
        String stamp = LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyyMMdd-HHmmss"));
        Path outDir = Path.of("target", "jmh-results");
        Files.createDirectories(outDir);
        Path json = outDir.resolve("caches-" + stamp + ".json");

        ChainedOptionsBuilder b = new OptionsBuilder().parent(cli);
        if (cli.getIncludes().isEmpty())
            b.include(CacheCompareRunner.class.getPackageName() + "\\.Cache.*Benchmark");
        List<String> jvm = new ArrayList<>(Arrays.asList(CompareRunner.EXPORTS));
        jvm.addAll(Arrays.asList(CompareRunner.HEAP));
        if (cli.getJvmArgsAppend().hasValue()) jvm.addAll(cli.getJvmArgsAppend().get());
        b.jvmArgsAppend(jvm.toArray(String[]::new));
        if (!cli.getForkCount().hasValue()) b.forks(quick ? 1 : 3);
        if (!cli.getWarmupIterations().hasValue()) b.warmupIterations(quick ? 3 : 5);
        if (!cli.getWarmupTime().hasValue()) b.warmupTime(TimeValue.seconds(1));
        if (!cli.getMeasurementIterations().hasValue()) b.measurementIterations(quick ? 3 : 5);
        if (!cli.getMeasurementTime().hasValue()) b.measurementTime(TimeValue.seconds(1));
        if (!cli.getTimeout().hasValue()) b.timeout(TimeValue.minutes(5));
        b.result(json.toString()).resultFormat(ResultFormatType.JSON);

        Collection<RunResult> results = new Runner(b.build()).run();

        // row key -> column -> result
        Map<String, Map<String, Result<?>>> rows = new TreeMap<>();
        for (RunResult r : results) {
            BenchmarkParams p = r.getParams();
            String bench = p.getBenchmark().substring(p.getBenchmark().lastIndexOf('.', p.getBenchmark().lastIndexOf('.') - 1) + 1)
                .replace("Cache", "").replace("Benchmark", "");
            String variant = p.getParam("variant");
            String impl = CacheAdapters.impl(variant), mode = CacheAdapters.mode(variant);
            String key = String.format(Locale.ROOT, "%-32s %-10s %2d", bench, mode, p.getThreads());
            rows.computeIfAbsent(key, k -> new LinkedHashMap<>()).put(impl, r.getPrimaryResult());
        }

        StringBuilder out = new StringBuilder();
        out.append("==== Cache comparison  (JVM: ")
           .append(System.getProperty("java.runtime.version")).append(", CPUs: ")
           .append(Runtime.getRuntime().availableProcessors()).append(") ====\n");
        out.append("Legend: ops/us, HIGHER is better; ± = 99.9% error; (x) = ratio to ours (ocm, or ocmCache"
                   + " where the row has no ocm): > 1.00 = faster than ours, < 1.00 = slower\n");
        out.append(String.format(Locale.ROOT, "%-32s %-10s %2s", "benchmark", "mode", "t"));
        for (String c : COLUMNS) out.append(String.format(Locale.ROOT, " %22s", c));
        out.append('\n');
        StringBuilder csv = new StringBuilder("benchmark,mode,threads,impl,score,error,unit\n");
        for (var e : rows.entrySet()) {
            Map<String, Result<?>> cells = e.getValue();
            Result<?> ref = cells.containsKey("ocm") ? cells.get("ocm") : cells.get("ocmCache");
            out.append(e.getKey());
            for (String c : COLUMNS) {
                Result<?> r = cells.get(c);
                if (r == null) {
                    out.append(String.format(Locale.ROOT, " %22s", "-"));
                    continue;
                }
                String ratio = ref == null ? "" : String.format(Locale.ROOT, "(%.2f)", r.getScore() / ref.getScore());
                out.append(String.format(Locale.ROOT, " %9.2f ±%5.2f %6s", r.getScore(),
                    Double.isNaN(r.getScoreError()) ? 0.0 : r.getScoreError(), ratio));
                String[] k = e.getKey().trim().split("\\s+");
                csv.append(String.join(",", k[0], k[1], k[2], c, "" + r.getScore(), "" + r.getScoreError(),
                    r.getScoreUnit())).append('\n');
            }
            out.append('\n');
        }
        System.out.println();
        System.out.print(out);
        Path table = outDir.resolve("caches-" + stamp + ".txt");
        Path csvPath = outDir.resolve("caches-" + stamp + ".csv");
        Files.writeString(table, out);
        Files.writeString(csvPath, csv);
        System.out.println("Table: " + table.toAbsolutePath());
        System.out.println("CSV:   " + csvPath.toAbsolutePath());
        System.out.println("JSON:  " + json.toAbsolutePath());
    }
}
