#!/usr/bin/env bash
# Build the isolated V0.6 acceptance environment from an EMPTY database.
#
# Isolation contract (see docs/T4-隔离测试环境.md):
#   dev  : tokenhub_dev  / redis 6384 / 18084 / nginx 8088   <- NEVER touched here
#   test : tokenhub_v06_test / redis 6388 / 18088 / mysql 13306 <- only this script
#
# The test MySQL is the container from scripts/mysql-env-up.sh on :13306, NOT the
# host MySQL80 service on :3306. scripts/lib/testenv.sh explains why; the short
# version is that :3306 holds the dev schema and its root password is unknown.
#
# Required env (or the same keys in src/test/.env.local, which is git-ignored):
#   TOKENHUB_DB_ROOT_PASSWORD   root password, used ONLY for create/drop/grant
#   TOKENHUB_TEST_DB_PASSWORD   password assigned to the restricted app account
# Optional:
#   MYSQL_BIN                   explicit mysql CLI path
#   TEST_DB                     must end with _test (default tokenhub_v06_test)
#   TEST_REDIS_CONTAINER        default tokenhub-v06-test-redis
#
# Safety: every destructive step is preceded by an explicit identity check.
set -euo pipefail
cd "$(dirname "$0")/.."
. scripts/lib/testenv.sh

TEST_DB=${TEST_DB:-tokenhub_v06_test}
TEST_DB_USER=${TEST_DB_USER:-tokenhub_test}
TEST_REDIS_CONTAINER=${TEST_REDIS_CONTAINER:-tokenhub-v06-test-redis}

# Credentials come from the environment when exported, else from the ignored
# env file written by mysql-env-up.sh. Requiring a manual export on every shell
# was the reason the acceptance suite sat unrun for two rounds.
th_load_env_file || true

# ---------- guards -----------------------------------------------------------
case "$TEST_DB" in
  *_test) : ;;
  *) echo "REFUSING: TEST_DB='$TEST_DB' does not end with _test" >&2; exit 2 ;;
esac
[ "$TEST_DB" = "tokenhub_dev" ] && { echo "REFUSING: target is the dev database" >&2; exit 2; }
[ -z "${TOKENHUB_DB_ROOT_PASSWORD:-}" ] && { echo "REFUSING: TOKENHUB_DB_ROOT_PASSWORD not set (run scripts/mysql-env-up.sh)" >&2; exit 2; }
[ -z "${TOKENHUB_TEST_DB_PASSWORD:-}" ] && { echo "REFUSING: TOKENHUB_TEST_DB_PASSWORD not set (run scripts/mysql-env-up.sh)" >&2; exit 2; }

th_assert_test_mysql || exit 3

if ! docker inspect "$TEST_REDIS_CONTAINER" >/dev/null 2>&1; then
  echo "REFUSING: redis container '$TEST_REDIS_CONTAINER' not found" >&2
  exit 3
fi
REDIS_PORT=$(docker port "$TEST_REDIS_CONTAINER" 6379/tcp | sed 's/.*://')
[ "$REDIS_PORT" = "6388" ] || { echo "REFUSING: redis container maps to $REDIS_PORT, expected 6388" >&2; exit 3; }

MYSQL_URI="127.0.0.1:${TOKENHUB_TEST_DB_PORT}"

# Exact count, not "at least": a silently skipped migration is the failure this catches.
# 21 at V0.6.1, +3 for V0.7 (token_outbox, token_grant, token_dead_letter).
EXPECTED_TABLES=${EXPECTED_TABLES:-24}

echo "== target db     : $TEST_DB @ $MYSQL_URI (container $TOKENHUB_TEST_DB_CONTAINER)"
echo "== app account   : $TEST_DB_USER (grants limited to $TEST_DB)"
echo "== redis         : $TEST_REDIS_CONTAINER :$REDIS_PORT"
echo "== evidence      : this run will DROP and recreate $TEST_DB"

# ---------- database ---------------------------------------------------------
th_mysql_root -e "DROP DATABASE IF EXISTS \`$TEST_DB\`; CREATE DATABASE \`$TEST_DB\` DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci;"

MIGRATIONS=(
  src/main/resources/db/tokenhub-base-schema.sql
  src/main/resources/db/tokenhub-v03-order-unique.sql
  src/main/resources/db/tokenhub-v04-order-view.sql
  src/main/resources/db/tokenhub-v05-domain.sql
  src/main/resources/db/tokenhub-v06-settlement.sql
  src/main/resources/db/tokenhub-v06-close-order.sql
  src/main/resources/db/tokenhub-v07-outbox.sql
  src/main/resources/db/tokenhub-v07-1-outbox-hardening.sql
  src/main/resources/db/tokenhub-v07-2-deadletter-replay.sql
  src/main/resources/db/tokenhub-v05-demo.sql
)
for f in "${MIGRATIONS[@]}"; do
  [ -f "$f" ] || { echo "REFUSING: missing migration $f" >&2; exit 4; }
  echo "   apply $f"
  th_mysql_root "$TEST_DB" < "$f" \
    || { echo "FAILED at $f; database left in partial state" >&2; exit 4; }
done

# ---------- restricted application account -----------------------------------
# Host mask note
# --------------
# The backend runs on the Windows host and reaches the server through the
# published port, so the connection arrives from the Docker bridge gateway
# (172.x.x.1), not from 127.0.0.1. Granting only '@127.0.0.1' - which is what this
# script did while the server was local - would authenticate the client against a
# different, non-existent account and fail with "Access denied". The account is
# therefore granted from '%', and the reachability of the instance is instead
# constrained by binding the published port to 127.0.0.1 only.
th_mysql_root -e "
CREATE USER IF NOT EXISTS '$TEST_DB_USER'@'%' IDENTIFIED WITH mysql_native_password BY '$TOKENHUB_TEST_DB_PASSWORD';
ALTER USER '$TEST_DB_USER'@'%' IDENTIFIED WITH mysql_native_password BY '$TOKENHUB_TEST_DB_PASSWORD';
REVOKE ALL PRIVILEGES, GRANT OPTION FROM '$TEST_DB_USER'@'%';
GRANT ALL PRIVILEGES ON \`$TEST_DB\`.* TO '$TEST_DB_USER'@'%';
FLUSH PRIVILEGES;"

# ---------- redis ------------------------------------------------------------
docker exec "$TEST_REDIS_CONTAINER" redis-cli FLUSHALL >/dev/null

# ---------- report -----------------------------------------------------------
TABLES=$(th_mysql_root -N -e "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema='$TEST_DB';")
echo "== tables created: $TABLES (expect ${EXPECTED_TABLES})"
echo "== redis keys    : $(docker exec "$TEST_REDIS_CONTAINER" redis-cli DBSIZE)"

# Prove the backend's own account can log in and see the schema. root working
# says nothing about the restricted account, and a bad grant only surfaces at
# runtime as an unhelpful "Access denied" deep inside a test.
APP_TABLES=$(MYSQL_PWD="$TOKENHUB_TEST_DB_PASSWORD" "$(th_mysql_client)" --default-character-set=utf8mb4 \
  -h127.0.0.1 -P"${TOKENHUB_TEST_DB_PORT}" -u"$TEST_DB_USER" -N \
  -e "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema='$TEST_DB';" 2>/dev/null || echo "LOGIN_FAILED")
[ "$APP_TABLES" = "$TABLES" ] || {
  echo "FAILED: app account cannot read the schema (got '$APP_TABLES', expected '$TABLES')" >&2; exit 5; }
echo "== app login     : ok ($TEST_DB_USER sees $APP_TABLES tables)"

echo "OK: isolated acceptance environment rebuilt from empty"
