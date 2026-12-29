#!/usr/bin/env bash
# Build the V0.8 benchmark fixture: 100k users / 1e6 history orders / 1e6 ledger rows /
# 1e6 dispatched outbox rows, in a schema of its own.
#
# Isolation
# ---------
# This script NEVER touches tokenhub_v06_test or tokenhub_dev. It creates (or recreates)
# $BENCH_DB, default tokenhub_v08_bench_test, inside the same isolated MySQL container the
# acceptance suite uses (127.0.0.1:13306). The suffix guard below is the same one
# scripts/test-env-up.sh applies, for the same reason: a mistyped variable must not be
# able to drop a schema whose name does not say "test".
#
# Reproducibility
# ---------------
# No RAND(), no UUID(), no NOW() in the fixture. Every value is a pure function of the
# integer n, so two runs produce identical rows and "the dataset was the same size in
# every run" becomes something a reviewer can diff rather than take on trust.
#
# What this data is NOT
# ---------------------
# None of it is throughput. These rows exist so that the indexes, the scans and the
# pagination queries meet realistic cardinality. Every performance number in the report
# comes from HTTP traffic issued by src/test/tokenhub_v08_*.py, and the report separates
# the two explicitly.
#
# Usage
# -----
#   bash scripts/bench-seed.sh                     # 100k users, 1e6 orders (defaults)
#   USERS=20000 HIST_ACTS=5 bash scripts/bench-seed.sh   # smaller, for a quick check
#   CHUNK_SIZE=50000 bash scripts/bench-seed.sh    # smaller transactions
set -euo pipefail
cd "$(dirname "$0")/.."
. scripts/lib/testenv.sh

BENCH_DB=${BENCH_DB:-tokenhub_v08_bench_test}
USERS=${USERS:-100000}
HIST_ACTS=${HIST_ACTS:-10}
SUPPLY_ACTS=${SUPPLY_ACTS:-30}
CHUNK_SIZE=${CHUNK_SIZE:-100000}
ORDERS=$(( USERS * HIST_ACTS ))

TOK=100000                 # token_count of token_package.id=1
PRICE=1250                 # price_cents of token_package.id=1
BASE_TIME='2026-05-01 00:00:00'
PKG_NAME='文本推理 10 万 Token（演示）'
HIST_BEGIN=$(date -u -d '2025-12-01 00:00:00' +%s)
HIST_END=$(date -u -d '2026-11-30 00:00:00' +%s)

STAMP=$(date +%Y%m%d-%H%M%S)
EVID="src/test/evidence/${STAMP}-bench-seed"
mkdir -p "$EVID"
RAW="$EVID/seed.log"

# ---------- guards -----------------------------------------------------------
case "$BENCH_DB" in
  *_test) : ;;
  *) echo "REFUSING: BENCH_DB='$BENCH_DB' does not end with _test" >&2; exit 2 ;;
esac
[ "$BENCH_DB" = "tokenhub_dev" ] && { echo "REFUSING: target is the dev database" >&2; exit 2; }
[ "$BENCH_DB" = "tokenhub_v06_test" ] && {
  echo "REFUSING: target is the acceptance schema; pick a separate BENCH_DB" >&2; exit 2; }
th_load_env_file || true
[ -z "${TOKENHUB_DB_ROOT_PASSWORD:-}" ] && { echo "REFUSING: TOKENHUB_DB_ROOT_PASSWORD not set" >&2; exit 2; }
th_assert_test_mysql || exit 3

# ---------- helpers ----------------------------------------------------------
mysql_root() { th_mysql_root "$@"; }
# Every statement runs as one mysql invocation against $BENCH_DB. The preamble is
# prepended rather than relying on server-side variables, because a fresh session is a
# fresh variable namespace and a chunk that silently ran with @users unset would divide
# by NULL and produce a plausible-looking but wrong fixture.
preamble() {
  cat <<EOF
SET @users := ${USERS};
SET @hist_acts := ${HIST_ACTS};
SET @supply_acts := ${SUPPLY_ACTS};
SET @orders := ${ORDERS};
SET @tok := ${TOK};
SET @price := ${PRICE};
SET @base := TIMESTAMP('${BASE_TIME}');
SET @pkg_name := '${PKG_NAME}';
SET @hist_begin := ${HIST_BEGIN};
SET @hist_end := ${HIST_END};
EOF
}
run_sql() {  # run_sql <label> <file-or-empty> [extra preamble lines]
  local label=$1 file=$2 extra=${3:-}
  local tmp="target/bench/run.sql"
  mkdir -p target/bench
  { preamble; printf '%s\n' "$extra"; [ -n "$file" ] && cat "$file"; } > "$tmp"
  local started=$SECONDS
  mysql_root "$BENCH_DB" < "$tmp" >>"$RAW" 2>&1 || {
    echo "FAILED: $label (see $RAW)" >&2; tail -5 "$RAW" >&2; exit 4; }
  echo "   $label  $(( SECONDS - started ))s"
}

echo "== bench db   : $BENCH_DB @ 127.0.0.1:${TOKENHUB_TEST_DB_PORT} (container $TOKENHUB_TEST_DB_CONTAINER)"
echo "== shape      : users=$USERS hist_acts=$HIST_ACTS orders=$ORDERS supply_acts=$SUPPLY_ACTS chunk=$CHUNK_SIZE"
echo "== evidence   : $EVID"
echo "== WARNING    : this DROPS and recreates $BENCH_DB" | tee -a "$RAW"

# ---------- schema -----------------------------------------------------------
mysql_root -e "DROP DATABASE IF EXISTS \`$BENCH_DB\`; CREATE DATABASE \`$BENCH_DB\` DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci;"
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
  mysql_root "$BENCH_DB" < "$f" >>"$RAW" 2>&1 || { echo "FAILED at $f" >&2; exit 4; }
done
echo "   migrations   ${#MIGRATIONS[@]} applied"

# ---------- sequence ---------------------------------------------------------
# seq.sql cross-joins six 10-row digit tables, which yields exactly 1e6 values. Anything
# larger is reached by repeatedly doubling the table with itself, so the cost is two
# statements per doubling rather than a per-row loop.
run_sql "seq base" scripts/bench/seq.sql
COUNT=$(mysql_root "$BENCH_DB" -N -e "SELECT COUNT(*) FROM bench_seq;")
while [ "$COUNT" -lt "$ORDERS" ]; do
  mysql_root "$BENCH_DB" -e "INSERT INTO bench_seq(n) SELECT n + $COUNT FROM bench_seq;" >>"$RAW" 2>&1
  COUNT=$(mysql_root "$BENCH_DB" -N -e "SELECT COUNT(*) FROM bench_seq;")
done
[ "$COUNT" -gt "$ORDERS" ] && mysql_root "$BENCH_DB" -e "DELETE FROM bench_seq WHERE n > $ORDERS;" >>"$RAW" 2>&1
echo "   seq          $ORDERS rows"

# ---------- dimensions -------------------------------------------------------
run_sql "dimensions" scripts/bench/dim.sql

# ---------- facts ------------------------------------------------------------
STARTED=$SECONDS
LO=1
while [ "$LO" -le "$ORDERS" ]; do
  HI=$(( LO + CHUNK_SIZE - 1 ))
  [ "$HI" -gt "$ORDERS" ] && HI=$ORDERS
  run_sql "facts $LO..$HI" scripts/bench/fact.sql "SET @lo := $LO; SET @hi := $HI;"
  LO=$(( HI + 1 ))
done
echo "   facts total  $(( SECONDS - STARTED ))s"

# Optimizer statistics are what EXPLAIN ANALYZE reads. Without this the plan for a
# freshly loaded 1e6-row table can be based on the 0 rows InnoDB reported at creation,
# which would make the plan look better than it is.
echo "   analyze tables"
for t in token_order token_transaction token_outbox token_grant token_account bench_hist; do
  mysql_root "$BENCH_DB" -e "ANALYZE TABLE $t;" >>"$RAW" 2>&1
done

# ---------- verification -----------------------------------------------------
mysql_root "$BENCH_DB" -N -e "
SELECT 'orders',         COUNT(*) FROM token_order;
SELECT 'orders_settled', COUNT(*) FROM token_order WHERE status='MOCK_SETTLED';
SELECT 'ledger',         COUNT(*) FROM token_transaction;
SELECT 'grants',         COUNT(*) FROM token_grant WHERE state='GRANTED';
SELECT 'outbox_total',   COUNT(*) FROM token_outbox;
SELECT 'outbox_sent',    COUNT(*) FROM token_outbox WHERE state='SENT';
SELECT 'outbox_pending', COUNT(*) FROM token_outbox WHERE state<>'SENT';
SELECT 'payments',       COUNT(*) FROM token_mock_payment;
SELECT 'decisions',      COUNT(*) FROM token_order_decision;
SELECT 'users',          COUNT(*) FROM tb_user;
SELECT 'accounts',       COUNT(*) FROM token_account;
" 2>/dev/null | tee -a "$RAW" | sed 's/^/   /'

# The relationship checks live in their own file because the report quotes them verbatim
# as the definition of "the fixture is internally consistent".
mysql_root "$BENCH_DB" -N < <(preamble; cat scripts/bench/verify.sql) 2>/dev/null \
  | tee "$EVID/verify.txt" | sed 's/^/   /'

BAD=$(grep -c '^MISMATCH' "$EVID/verify.txt" || true)
if [ "$BAD" != "0" ]; then
  echo "FAILED: $BAD consistency check(s) reported MISMATCH" >&2
  grep '^MISMATCH' "$EVID/verify.txt" >&2
  exit 5
fi

# ---------- manifest ---------------------------------------------------------
# Written into the schema so that anyone who finds the database a month later can tell
# seeded history from measured traffic without reading this repository.
mysql_root "$BENCH_DB" -e "
DROP TABLE IF EXISTS bench_seed_manifest;
CREATE TABLE bench_seed_manifest (
  k VARCHAR(64) NOT NULL PRIMARY KEY, v VARCHAR(255) NOT NULL
) ENGINE=InnoDB;
INSERT INTO bench_seed_manifest VALUES
 ('schema','$BENCH_DB'),('users','$USERS'),('hist_acts','$HIST_ACTS'),
 ('supply_acts','$SUPPLY_ACTS'),('orders','$ORDERS'),('chunk_size','$CHUNK_SIZE'),
 ('history_id_range','1..$ORDERS'),('supply_id_range','10000000+N'),
 ('live_id_range','RedisIdWorker time-based, ~6.6e17 today'),
 ('seeded_at','$(date '+%Y-%m-%d %H:%M:%S')'),
 ('git_commit','$(git rev-parse --short HEAD 2>/dev/null || echo unknown)');
" >>"$RAW" 2>&1

mysql_root "$BENCH_DB" -N -e "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema='$BENCH_DB';" \
  | sed 's/^/   tables       /'

echo "OK: benchmark fixture ready in $BENCH_DB (evidence: $EVID)"
