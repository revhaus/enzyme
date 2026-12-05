#!/bin/bash
# Prints the JDK 17 home used by every script: $ENZYME_JAVA_HOME when set, else the JDK
# downloaded into work/tools (macOS layout jdk-17*/Contents/Home, or a Linux tarball jdk-17*), else $JAVA_HOME
# when it is a JDK 17, else the distribution's OpenJDK 17 (Ubuntu: /usr/lib/jvm/java-17-openjdk-<arch>), else
# macOS's /usr/libexec/java_home -v 17.
REPO=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
# $1 when it is the home of a JDK 17
jdk17() { [ -n "$1" ] && [ -x "$1/bin/java" ] && "$1/bin/java" -version 2>&1 | grep -q 'version "17' && echo "$1" || true; }
for h in "${ENZYME_JAVA_HOME:-}" "$REPO"/work/tools/jdk-17*/Contents/Home "$REPO"/work/tools/jdk-17* \
    "$(jdk17 "${JAVA_HOME:-}")" /usr/lib/jvm/java-17-openjdk-* \
    "$( [ -x /usr/libexec/java_home ] && /usr/libexec/java_home -v 17 2>/dev/null || true)"; do
  if [ -n "$h" ] && [ -x "$h/bin/java" ]; then echo "$h"; exit 0; fi
done
echo "no JDK 17 found (set ENZYME_JAVA_HOME)" >&2; exit 1
