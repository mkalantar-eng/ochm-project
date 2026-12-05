#!/usr/bin/env bash
# Benchmarks org.ochm.ObservableConcurrentHashMap against the JDK's java.util.concurrent.ConcurrentHashMap.
#
#   ./bench.sh                         # full suite (~1h with the -RestrictContended pass)
#   ./bench.sh --quick                 # shorter iterations, 1 fork
#   ./bench.sh --quick WriteBenchmark  # only benchmarks matching a regex
#   ./bench.sh -p size=1000 -prof gc   # any JMH option is passed through
#   ./bench.sh --no-contended-variant  # skip the extra ochm run with -XX:-RestrictContended
#   ./bench.sh --pollute               # warm both maps up with mixed key types (fair JIT type profiles)
#   ./bench.sh IterationBenchmark -jvmArgsAppend "-Dbench.keys=scrambled -Dbench.gcAfterSetup=true"
#                                      # iteration with random key order and/or a compacted heap
#   ./bench.sh -l                      # list benchmarks
#
# Cache comparison (ours vs Caffeine 3.3.1 vs Coherence CE 26.1 LocalCache):
#   ./bench.sh --caches [--quick] [JMH options]   # TTL and listener cost (Cache*Benchmark)
#   ./bench.sh --churn [--threads 4 --ttl-ms 1000 ...] [variant ...]   # expiry churn, live size
#   ./bench.sh --footprint [--entries 1000000] [variant ...]           # bytes per entry
#
# Needs JDK 25: set JAVA_HOME_25=/path/to/jdk-25, otherwise the first of the
# known install locations below that exists is used.
set -euo pipefail
cd "$(dirname "$0")"

if [[ -z "${JAVA_HOME_25:-}" ]]; then
  for d in /usr/lib/jvm/java-25-openjdk /usr/lib/jvm/java-25 /opt/java/jdk-25.0.5.0.3; do
    if [[ -x "$d/bin/java" ]]; then JAVA_HOME_25="$d"; break; fi
  done
fi
if [[ -z "${JAVA_HOME_25:-}" || ! -x "$JAVA_HOME_25/bin/java" ]]; then
  echo "bench.sh: JDK 25 not found; set JAVA_HOME_25=/path/to/jdk-25" >&2
  exit 1
fi
export JAVA_HOME="$JAVA_HOME_25"
export PATH="$JAVA_HOME/bin:$PATH"

if [[ "${SKIP_BUILD:-0}" != 1 ]]; then
  # build ochm and the benchmarks in one reactor run from the project root, so the
  # classpath points at the freshly built ochm jar (nothing is installed)
  (cd .. && mvn -q -DskipTests -pl ochm-tests-jmh -am package dependency:build-classpath \
      -Dmdep.outputFile=target/bench.classpath -DincludeScope=runtime)
fi

CP="target/classes:$(cat target/bench.classpath)"

MAIN=org.ochm.bench.CompareRunner
case "${1:-}" in
  --caches)    MAIN=org.ochm.bench.CacheCompareRunner; shift ;;
  --churn)     MAIN=org.ochm.bench.CacheChurnRunner; shift ;;
  --footprint) MAIN=org.ochm.bench.CacheFootprintRunner; shift ;;
esac

exec "$JAVA_HOME/bin/java" \
  --add-exports java.base/jdk.internal.misc=ALL-UNNAMED \
  --add-exports java.base/jdk.internal.util=ALL-UNNAMED \
  --add-exports java.base/jdk.internal.vm.annotation=ALL-UNNAMED \
  --add-exports java.base/jdk.internal.access=ALL-UNNAMED \
  -cp "$CP" "$MAIN" "$@"
