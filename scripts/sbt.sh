#!/bin/bash
# sbt with JDK 17: the JDK from scripts/java_home.sh (work/tools, $JAVA_HOME, the system JDK), the sbt in
# work/tools when it is there, else the sbt on the PATH.
REPO=$(cd "$(dirname "$0")/.." && pwd)
export JAVA_HOME=$("$REPO/scripts/java_home.sh")
export PATH="$JAVA_HOME/bin:$PATH"
SBT="$REPO/work/tools/sbt/bin/sbt"
[ -x "$SBT" ] || SBT=$(command -v sbt) || { echo "sbt not found (install sbt 1.11)" >&2; exit 1; }
exec "$SBT" -java-home "$JAVA_HOME" "$@"
