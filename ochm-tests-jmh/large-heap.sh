#!/usr/bin/env bash
# Large-heap stress and comparison (org.ochm.bench.LargeHeapRunner) with G1:
# OCHM (standalone and factory cache) against Caffeine and the JDK's ConcurrentHashMap.
# Each (workload, variant) runs in its own JVM; results go to $OUT/results.txt, GC logs
# and per-run output next to it.
#
#   ./large-heap.sh                         # the full matrix
#   ./large-heap.sh mixed churn             # some workloads
#   HEAP=36g KEYS=50000000 RUN_SECONDS=120 ./large-heap.sh
#
# Safety on a shared machine: the JVM gets the highest OOM-killer score, and the runner
# exits by itself when MemAvailable drops below MIN_AVAILABLE_GB. G1 runs with its
# defaults; G1_EXTRA adds options, e.g. when the machine has less free memory than the
# heap: G1_EXTRA="-XX:+UnlockExperimentalVMOptions -XX:G1MaxNewSizePercent=20
#   -XX:-G1UseAdaptiveIHOP -XX:InitiatingHeapOccupancyPercent=35".
set -euo pipefail
cd "$(dirname "$0")"

JAVA_HOME_25="${JAVA_HOME_25:-/opt/java/jdk-25.0.5.0.3}"
JAVA="$JAVA_HOME_25/bin/java"
HEAP="${HEAP:-36g}"
KEYS="${KEYS:-50000000}"
SECONDS_PER_RUN="${RUN_SECONDS:-120}"   # not $SECONDS: bash sets that one itself
THREADS="${THREADS:-$(nproc)}"
CHURN_RATE="${CHURN_RATE:-2000000}"
CHURN_TTL_S="${CHURN_TTL_S:-20}"
REMOVE_KEYS="${REMOVE_KEYS:-30000000}"
MIN_AVAILABLE_GB="${MIN_AVAILABLE_GB:-4}"
OUT="${OUT:-target/large-heap-$(date +%Y%m%d-%H%M)}"
WORKLOADS=("$@")
[[ ${#WORKLOADS[@]} -eq 0 ]] && WORKLOADS=(populate mixed churn removeChurn)

if [[ ! -f target/bench.classpath || "${REBUILD:-0}" == 1 ]]; then
  (cd .. && mvn -q -o -DskipTests -pl ochm-tests-jmh -am package dependency:build-classpath \
      -Dmdep.outputFile=target/bench.classpath -DincludeScope=runtime)
fi
CP="target/classes:$(cat target/bench.classpath)"
mkdir -p "$OUT"

JVM=(-Xmx"$HEAP" -XX:+UseG1GC ${G1_EXTRA:-}
     --add-exports java.base/jdk.internal.misc=ALL-UNNAMED
     --add-exports java.base/jdk.internal.util=ALL-UNNAMED
     --add-exports java.base/jdk.internal.vm.annotation=ALL-UNNAMED
     --add-exports java.base/jdk.internal.access=ALL-UNNAMED)

variants_for() {
  case "$1" in
    populate|mixed|removeChurn) echo "jdk:none ocm:none caffeine:none ocm:default ocmCache:default caffeine:default" ;;
    churn) echo "jdk:none ocm:default ocmCache:default caffeine:default" ;;
  esac
}

{
  echo "# $(date -Is)  heap=$HEAP keys=$KEYS seconds=$SECONDS_PER_RUN threads=$THREADS churnRate=$CHURN_RATE churnTtl=$CHURN_TTL_S removeKeys=$REMOVE_KEYS"
  echo "# $("$JAVA" -version 2>&1 | head -1); $(nproc) CPUs; $(grep MemTotal /proc/meminfo | tr -s ' ')"
  echo "# JVM: ${JVM[*]}"
} >> "$OUT/results.txt"

for w in "${WORKLOADS[@]}"; do
  for v in $(variants_for "$w"); do
    name="$w-${v/:/-}"
    keys="$KEYS"; [[ "$w" == removeChurn ]] && keys="$REMOVE_KEYS"
    echo "=== $name"
    # highest OOM score for the benchmark JVM only (the subshell is replaced by java)
    ( echo 1000 > /proc/self/oom_score_adj
      exec "$JAVA" "${JVM[@]}" -Xlog:gc*:file="$OUT/$name.gc.log":time,uptime,level,tags \
        -cp "$CP" org.ochm.bench.LargeHeapRunner --workload "$w" --variant "$v" --keys "$keys" \
        --threads "$THREADS" --seconds "$SECONDS_PER_RUN" --rate "$CHURN_RATE" --ttl-s "$CHURN_TTL_S" \
        --min-available-gb "$MIN_AVAILABLE_GB" ) > "$OUT/$name.out" 2>&1 || true
    grep -E "^RESULT|^ABORTED|^FAILED" "$OUT/$name.out" | tee -a "$OUT/results.txt" \
      || { echo "NO RESULT $name" | tee -a "$OUT/results.txt"; tail -5 "$OUT/$name.out"; }
  done
done
echo "results: $OUT/results.txt"
