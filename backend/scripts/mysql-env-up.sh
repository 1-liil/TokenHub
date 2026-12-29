#!/usr/bin/env bash
# Bring up / heal the ISOLATED V0.6 test MySQL container.
#
# Why a container instead of the host service
# -------------------------------------------
# This workstation already runs MySQL Server 8.0 as a Windows service on :3306
# (service name MySQL80). It holds tokenhub_dev - the schema the 8088 demo site
# reads - plus the v03/v04/v05 test schemas. Two independent reasons not to use it
# for the V0.6 acceptance runs:
#
#   a) its root password was never provided, and guessing it is not a plan;
#   b) docs/T4-隔离测试环境.md promises the test run cannot damage dev data.
#       A separate instance makes that promise structural rather than procedural.
#
# So: mysql:8.0 in a container on 127.0.0.1:13306, own named volume, generated
# root password. Port 3306 on the host is never opened by anything here.
#
# The auth plugin choice is not cosmetic
# --------------------------------------
# pom.xml pins mysql-connector-java 5.1.47. That driver predates MySQL 8.0's
# caching_sha2_password and cannot authenticate against it. The image is
# therefore started with --default-authentication-plugin=mysql_native_password,
# which is also how the existing host instance must be configured for the current
# code to connect at all. Without this flag every JDBC connection fails with
# "Unable to load authentication plugin 'caching_sha2_password'".
#
# Usage:
#   bash scripts/mysql-env-up.sh            # create if absent, heal if broken
#   bash scripts/mysql-env-up.sh --reset    # destroy the volume and start clean
#
# Credentials resolution order (never printed, never committed):
#   1. exported TOKENHUB_DB_ROOT_PASSWORD / TOKENHUB_TEST_DB_PASSWORD
#   2. src/test/.env.local
#   3. generate 16 random bytes each, write them to src/test/.env.local (mode 600)
set -uo pipefail
cd "$(dirname "$0")/.."
. scripts/lib/testenv.sh

CONTAINER="$TOKENHUB_TEST_DB_CONTAINER"
PORT="$TOKENHUB_TEST_DB_PORT"
VOLUME="${CONTAINER}-data"
IMAGE="${TOKENHUB_TEST_DB_IMAGE:-mysql:8.0}"
ENVFILE="$TOKENHUB_TEST_ENV_FILE"
RESET=0
[ "${1:-}" = "--reset" ] && RESET=1

# ---------- guards -----------------------------------------------------------
# Same defensive shape as rmq-env-up.sh: the destructive paths are only reachable
# for the one instance this repository owns. A typo in an env var must fail loudly
# rather than drop somebody's real database.
[ "$CONTAINER" = "tokenhub-v06-test-mysql" ] || {
  echo "REFUSING: TOKENHUB_TEST_DB_CONTAINER='$CONTAINER' is not the test container" >&2; exit 2; }
[ "$PORT" = "13306" ] || {
  echo "REFUSING: TOKENHUB_TEST_DB_PORT='$PORT' must be 13306 (3306 is the host dev instance)" >&2; exit 2; }

# ---------- credentials ------------------------------------------------------
# Reuse whatever is already exported; otherwise read the ignored env file; only
# generate on a genuinely empty slot. Regenerating on every run would silently
# invalidate the password the backend is currently configured with.
th_load_env_file || true

gen_pw() { openssl rand -hex 16 2>/dev/null || head -c 16 /dev/urandom | od -An -tx1 | tr -d ' \n'; }

set_kv() {
  local k="$1" v="$2"
  [ -f "$ENVFILE" ] || { : > "$ENVFILE"; }
  chmod 600 "$ENVFILE" 2>/dev/null || true
  if grep -q "^${k}=" "$ENVFILE" 2>/dev/null; then
    awk -v k="$k" -v v="$v" 'BEGIN{FS="=";OFS="="} $1==k{print k"="v; next} {print}' \
      "$ENVFILE" > "${ENVFILE}.tmp" && mv "${ENVFILE}.tmp" "$ENVFILE"
  else
    printf '%s=%s\n' "$k" "$v" >> "$ENVFILE"
  fi
  chmod 600 "$ENVFILE" 2>/dev/null || true
}

if [ -z "${TOKENHUB_DB_ROOT_PASSWORD:-}" ]; then
  TOKENHUB_DB_ROOT_PASSWORD=$(gen_pw); export TOKENHUB_DB_ROOT_PASSWORD
  set_kv TOKENHUB_DB_ROOT_PASSWORD "$TOKENHUB_DB_ROOT_PASSWORD"
  echo "== generated TOKENHUB_DB_ROOT_PASSWORD (written to $ENVFILE)"
fi
if [ -z "${TOKENHUB_TEST_DB_PASSWORD:-}" ]; then
  TOKENHUB_TEST_DB_PASSWORD=$(gen_pw); export TOKENHUB_TEST_DB_PASSWORD
  set_kv TOKENHUB_TEST_DB_PASSWORD "$TOKENHUB_TEST_DB_PASSWORD"
  echo "== generated TOKENHUB_TEST_DB_PASSWORD (written to $ENVFILE)"
fi

echo "== container : $CONTAINER"
echo "== endpoint  : 127.0.0.1:$PORT"
echo "== volume    : $VOLUME"
echo "== image     : $IMAGE"

# ---------- reset path -------------------------------------------------------
if [ "$RESET" = "1" ]; then
  echo "== --reset: removing container and volume (all test data is dropped)"
  docker rm -f "$CONTAINER" >/dev/null 2>&1 || true
  docker volume rm "$VOLUME" >/dev/null 2>&1 || true
fi

# ---------- create if absent -------------------------------------------------
if ! docker inspect "$CONTAINER" >/dev/null 2>&1; then
  docker volume create "$VOLUME" >/dev/null
  echo "== creating container"
  docker run -d --name "$CONTAINER" \
    -e MYSQL_ROOT_PASSWORD="$TOKENHUB_DB_ROOT_PASSWORD" \
    -v "$VOLUME:/var/lib/mysql" \
    -p "127.0.0.1:${PORT}:3306" \
    "$IMAGE" \
    --default-authentication-plugin=mysql_native_password \
    --character-set-server=utf8mb4 \
    --collation-server=utf8mb4_general_ci \
    --max-connections=300 >/dev/null || { echo "FAILED: docker run" >&2; exit 4; }
else
  echo "== container exists; ensuring it is running"
  docker start "$CONTAINER" >/dev/null 2>&1 || true
fi

# ---------- wait for readiness ----------------------------------------------
# mysqladmin ping answers only after the server accepts authenticated
# connections. That distinction matters here: the first boot spends ~20s
# initialising the datadir, during which the port is bound but every statement
# returns "server is not ready". Pinging with real credentials makes the wait
# end exactly when migrations can start.
wait_ready() {
  local i
  for i in $(seq 1 90); do
    if docker exec "$CONTAINER" mysqladmin ping -uroot -p"$TOKENHUB_DB_ROOT_PASSWORD" \
         --silent >/dev/null 2>&1; then
      echo " ready after ${i}s"; return 0
    fi
    case $((i % 15)) in 0) echo "   ... ${i}s" ;; esac
    sleep 1
  done
  return 1
}

echo "== waiting for the server"
if ! wait_ready; then
  echo "FAILED: server did not accept connections in 90s" >&2
  echo "--- last 40 log lines ---" >&2
  docker logs --tail 40 "$CONTAINER" >&2 2>&1 || true
  exit 5
fi

# ---------- verify the two properties the app depends on ---------------------
PLUGIN=$(docker exec "$CONTAINER" mysql -uroot -p"$TOKENHUB_DB_ROOT_PASSWORD" -N -B \
  -e "SELECT plugin FROM mysql.user WHERE user='root' AND host='localhost';" 2>/dev/null | tr -d '\r')
echo "== root plugin : ${PLUGIN:-unknown}"
if [ "$PLUGIN" != "mysql_native_password" ]; then
  echo "FAILED: root authenticates with '$PLUGIN'; connector 5.1.47 only speaks mysql_native_password" >&2
  echo "        rebuild with: bash scripts/mysql-env-up.sh --reset" >&2
  exit 6
fi

VERSION=$(docker exec "$CONTAINER" mysql -uroot -p"$TOKENHUB_DB_ROOT_PASSWORD" -N -B \
  -e "SELECT VERSION();" 2>/dev/null | tr -d '\r')
CHARSET=$(docker exec "$CONTAINER" mysql -uroot -p"$TOKENHUB_DB_ROOT_PASSWORD" -N -B \
  -e "SELECT @@character_set_server;" 2>/dev/null | tr -d '\r')
echo "== version     : ${VERSION:-unknown}"
echo "== charset     : ${CHARSET:-unknown}"

# Confirm the host-side client can actually reach it, not just docker exec.
# A container that answers internally but is unreachable through the published
# port is exactly the failure mode the JDBC driver would hit.
if ! th_mysql_client >/dev/null 2>&1; then
  echo "WARN: no host mysql client found; skipping the TCP reachability probe" >&2
else
  th_mysql_root -N -B -e "SELECT 1;" >/dev/null 2>&1 || {
    echo "FAILED: root cannot connect over 127.0.0.1:$PORT (published port broken?)" >&2; exit 7; }
  echo "== tcp probe   : ok (127.0.0.1:$PORT)"
fi

echo "OK: isolated MySQL ready (schema is NOT created here - run scripts/test-env-up.sh)"
