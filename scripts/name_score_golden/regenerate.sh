#!/bin/sh
# Usage: regenerate.sh <ReCiter checkout> [work directory]
set -eu
here=$(cd "$(dirname "$0")" && pwd)
reciter=$(cd "$1" && pwd)
work=${2:-$(mktemp -d)}
mkdir -p "$work/classes"
: "${JAVA_HOME:?set JAVA_HOME to a Java 17 JDK}"

(cd "$reciter" && mvn -q -DskipTests compile dependency:build-classpath -Dmdep.outputFile="$work/classpath.txt")
classpath="$reciter/target/classes:$(cat "$work/classpath.txt")"

python3 "$here/build_cases.py" "$work/cases.json"
"$JAVA_HOME/bin/javac" -proc:none -cp "$classpath" -d "$work/classes" "$here/NameScoreHarness.java"
"$JAVA_HOME/bin/java" ${HARNESS_JAVA_OPTS:-} -cp "$work/classes:$classpath" NameScoreHarness \
    "$work/cases.json" "$work/scored.json" > "$work/harness.log" 2>&1 || { tail -20 "$work/harness.log"; exit 1; }
python3 "$here/make_golden.py" "$work/scored.json" "$here/../../tests/fixtures/name_score_golden.json"
echo "full harness output: $work/scored.json"
