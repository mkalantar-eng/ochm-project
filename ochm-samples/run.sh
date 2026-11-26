#!/usr/bin/env bash
# Runs the ochm samples (switchx.research.samples.Demos) on the real clock.
#
#   ./run.sh                    # all samples
#   ./run.sh sessions dedup     # some: sessions ratelimit readthrough dedup index changefeed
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
  echo "run.sh: JDK 25 not found; set JAVA_HOME_25=/path/to/jdk-25" >&2
  exit 1
fi
export JAVA_HOME="$JAVA_HOME_25"
export PATH="$JAVA_HOME/bin:$PATH"

if [[ "${SKIP_BUILD:-0}" != 1 ]]; then
  # build ochm and the samples in one reactor run from the project root, so the
  # classpath points at the freshly built ochm jar (nothing is installed)
  (cd .. && mvn -q -DskipTests -pl ochm-samples -am package dependency:build-classpath \
      -Dmdep.outputFile=target/samples.classpath -DincludeScope=runtime)
fi

# ochm uses java.base internals: every JVM that loads it needs these exports
exec "$JAVA_HOME/bin/java" \
  --add-exports java.base/jdk.internal.misc=ALL-UNNAMED \
  --add-exports java.base/jdk.internal.util=ALL-UNNAMED \
  --add-exports java.base/jdk.internal.vm.annotation=ALL-UNNAMED \
  --add-exports java.base/jdk.internal.access=ALL-UNNAMED \
  -cp "target/classes:$(cat target/samples.classpath)" switchx.research.samples.Demos "$@"
