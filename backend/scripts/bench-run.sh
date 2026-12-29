#!/usr/bin/env bash
# Entry point for the V0.7.2 benchmark scenarios.
#
# Wraps src/test/tokenhub_v08_bench.py so that every scenario is launched with the same
# connection details, the same artifact check and the same evidence layout. Without this
# wrapper the scenarios were being started with hand-typed environment variables, and the
# first attempt pointed three of them at the acceptance schema.
#
# Unlike scripts/run-acceptance.sh this does NOT reset the schema between runs: the whole
# point of the benchmark is a persistent 1e6-row fixture. Resetting is scripts/bench-seed.sh.
#
# Usage
#   bash scripts/bench-run.sh explain
#   bash scripts/bench-run.sh sweep
#   LEVELS=50,100 RUNS=1 WARMUP=10 MEASURE=30 bash scripts/bench-run.sh sweep
set -uo pipefail
cd "$(dirname "$0")/.."

SCENARIO=${1:-}
[ -n "$SCENARIO" ] || { echo "usage: scripts/bench-run.sh <explain|sweep|users|backlog|soak>" >&2; exit 2; }

PYTHON=${PYTHON:-$(command -v python || command -v python3 || true)}
[ -n "$PYTHON" ] || { echo "REFUSING: python not found" >&2; exit 2; }

. scripts/lib/testenv.sh
th_load_env_file || true
MYSQL_BIN=${MYSQL_BIN:-$(th_mysql_client || echo "")}
[ -n "$MYSQL_BIN" ] || { echo "REFUSING: mysql client not found" >&2; exit 2; }

# The backend reads TOKENHUB_DB_PORT (profile v06-test); the python helpers read the same
# variable for their own CLI calls. One export covers both.
th_export_app_env
export TOKENHUB_DB_PORT="$TOKENHUB_TEST_DB_PORT"
export TOKENHUB_DB_HOST="${TOKENHUB_DB_HOST:-127.0.0.1}"
th_assert_test_mysql || exit 3

BENCH_DB=${BENCH_DB:-tokenhub_v08_bench_test}
export BENCH_DB
ROWS=$(th_mysql_root -N -e "SELECT COUNT(*) FROM \`$BENCH_DB\`.token_order;" 2>/dev/null || echo MISSING)
[ "$ROWS" = "MISSING" ] && { echo "REFUSING: $BENCH_DB not found - run scripts/bench-seed.sh" >&2; exit 3; }

# Same artifact gate the acceptance suite uses. A benchmark run against a jar that does
# not contain the sources under review measures something nobody can name.
bash scripts/verify-build.sh || { echo "REFUSING: stale artifact" >&2; exit 2; }
JAR=$(grep '^jar.path=' target/build-info.properties | cut -d= -f2)

if netstat -ano 2>/dev/null | grep -q ":18088 .*LISTENING"; then
  echo "REFUSING: port 18088 already in use (stale backend?)" >&2
  netstat -ano | grep ":18088 .*LISTENING" | head -3 >&2
  exit 2
fi

RUN_ID=$(date +%Y%m%d-%H%M%S)
OUT="src/test/evidence/${RUN_ID}-bench-${SCENARIO}"
mkdir -p "$OUT"

echo "== scenario : $SCENARIO"
echo "== schema   : $BENCH_DB ($ROWS orders)"
echo "== artifact : $JAR"
echo "== evidence : $OUT"
echo "== commit   : $(git rev-parse --short HEAD 2>/dev/null) $(git status --porcelain src/main | wc -l) dirty src/main files"
echo

START=$(date +%s)
"$PYTHON" src/test/tokenhub_v08_bench.py "$JAR" "$MYSQL_BIN" "$OUT" "$SCENARIO" 2>&1 \
  | tee "$OUT/console.log"
RC=${PIPESTATUS[0]}
END=$(date +%s)
echo "exit=$RC duration=$((END-START))s" | tee "$OUT/result.txt"
exit "$RC"
