#!/usr/bin/env bash
# Run the V0.6 acceptance suite N times (default 2) against the ISOLATED env.
#
# Contract:
#   * never points at tokenhub_dev / 6384 / 18084
#   * refuses to start if the artifact is stale (T3)
#   * keeps every run's evidence in its own timestamped directory
#   * does NOT edit assertions to make a run pass
#
# Required env: TOKENHUB_TEST_DB_PASSWORD, TOKENHUB_DB_ROOT_PASSWORD (only for env-up)
# Optional:     RUNS=2, PYTHON=python, MYSQL_BIN=...
set -uo pipefail
cd "$(dirname "$0")/.."

# SUITE selects which acceptance script to run. Both share the same isolated environment
# and the same reset step, so switching suites must not change anything else.
SUITE=${SUITE:-tokenhub_v06_acceptance.py}
RUNS=${RUNS:-2}
TEST_DB=${TEST_DB:-tokenhub_v06_test}
PYTHON=${PYTHON:-$(command -v python || command -v python3 || true)}

# Connection details for the isolated test MySQL live in one place.
. scripts/lib/testenv.sh
# Allows a bare `bash scripts/run-acceptance.sh` to work right after
# mysql-env-up.sh, instead of demanding a fresh `export` in every shell.
th_load_env_file || true
MYSQL_BIN=${MYSQL_BIN:-$(th_mysql_client || echo "")}

# The backend reads TOKENHUB_DB_PORT (see tokenhub-env.yml, profile v06-test).
# Exporting it here is what makes the JVM connect to :13306 instead of the host
# service on :3306. tokenhub_v06_acceptance.py forwards os.environ to the child
# process wholesale, so this single line covers every backend start it performs.
th_export_app_env
export TOKENHUB_DB_PORT="$TOKENHUB_TEST_DB_PORT"
export TOKENHUB_DB_HOST="${TOKENHUB_DB_HOST:-127.0.0.1}"
EXPECTED_TABLES=${EXPECTED_TABLES:-24}

echo "=== preflight ==============================================="
bash scripts/verify-build.sh || { echo "REFUSING: stale artifact" >&2; exit 2; }
JAR=$(grep '^jar.path=' target/build-info.properties | cut -d= -f2)

[ -n "$PYTHON" ] || { echo "REFUSING: python not found" >&2; exit 2; }

# Credentials are env-only on purpose (wiki/README 维护规则 3: no secrets in Git).
# A bare "not set" leaves the operator guessing which account is meant, so spell out
# what each variable is for and how to obtain the value.
need_env() {
  local name="$1" purpose="$2" how="$3"
  [ -n "${!name:-}" ] && return 0
  echo "REFUSING: $name is not set" >&2
  echo "  what it is : $purpose" >&2
  echo "  how to set : $how" >&2
  echo "  why env    : credentials never go into Git, and this script is committed" >&2
  exit 2
}

need_env TOKENHUB_TEST_DB_PASSWORD \
  "password of the restricted account the backend uses (tokenhub_app_test)" \
  "export TOKENHUB_TEST_DB_PASSWORD='<the password chosen when scripts/test-env-up.sh created the account>'"

need_env TOKENHUB_DB_ROOT_PASSWORD \
  "MySQL root password; only used to DROP/CREATE the schema between runs and to create triggers" \
  "export TOKENHUB_DB_ROOT_PASSWORD='<your local MySQL root password>'"

[ -n "${TOKENHUB_DB_ROOT_PASSWORD:-}" ] || { echo "REFUSING: TOKENHUB_DB_ROOT_PASSWORD needed to reset the schema between runs" >&2; exit 2; }

# Same container/port identity check test-env-up.sh performs; without it this
# script could happily reset a schema on an instance the suite never talks to.
th_assert_test_mysql || exit 3

th_mysql_root -N \
  -e "SELECT CONCAT(table_schema,':',COUNT(*)) FROM information_schema.tables WHERE table_schema='$TEST_DB';" \
  | grep -q "^$TEST_DB:${EXPECTED_TABLES}$" || { echo "REFUSING: $TEST_DB missing or incomplete - run scripts/test-env-up.sh" >&2; exit 2; }

REDIS_PORT=$(docker port tokenhub-v06-test-redis 6379/tcp | sed 's/.*://')
[ "$REDIS_PORT" = "6388" ] || { echo "REFUSING: redis not on 6388" >&2; exit 2; }

if netstat -ano 2>/dev/null | grep -q ":18088 .*LISTENING"; then
  echo "REFUSING: port 18088 already in use (stale backend?)" >&2
  netstat -ano | grep ":18088 .*LISTENING" | head -3 >&2
  exit 2
fi

RUN_ID=$(date +%Y%m%d-%H%M%S)
ROOT="src/test/evidence/$RUN_ID"
echo "artifact : $JAR"
echo "suite    : $SUITE"
echo "database : $TEST_DB (redis 6388, port 18088)"
echo "evidence : $ROOT"
echo

FAILED=0
for i in $(seq 1 "$RUNS"); do
  OUT="$ROOT/run$i"
  mkdir -p "$OUT"
  echo "=== run $i/$RUNS ============================================"
  # Repeatability requirement: every run starts from an empty schema, otherwise
  # fixed fixtures (users 941/942/999, account balances) collide on the 2nd run.
  # (TOKENHUB_DB_ROOT_PASSWORD was already required in preflight.)
  if ! bash scripts/test-env-up.sh > "$OUT/env-up.log" 2>&1; then
    echo "FAIL: env reset failed for run $i (see $OUT/env-up.log)" >&2
    tail -20 "$OUT/env-up.log" >&2
    echo "exit=ENV_RESET_FAILED" > "$OUT/result.txt"
    FAILED=$((FAILED+1)); continue
  fi
  START=$(date +%s)
  "$PYTHON" "src/test/$SUITE" "$JAR" "$MYSQL_BIN" "$OUT" 2>&1 | tee "$OUT/console.log"
  RC=${PIPESTATUS[0]}
  END=$(date +%s)
  echo "--- run $i exit=$RC duration=$((END-START))s"
  echo "exit=$RC duration=$((END-START))s" > "$OUT/result.txt"
  [ "$RC" -ne 0 ] && FAILED=$((FAILED+1))
done

echo
echo "=== summary ==================================================="
echo "evidence root : $ROOT"
echo "runs          : $RUNS"
echo "failed        : $FAILED"
[ -f "$ROOT/run1/result.txt" ] && cat "$ROOT/run1/result.txt" | sed 's/^/  run1 /'
[ -f "$ROOT/run2/result.txt" ] && cat "$ROOT/run2/result.txt" | sed 's/^/  run2 /'
[ "$FAILED" -eq 0 ] || exit 1
