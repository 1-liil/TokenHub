#!/usr/bin/env bash
# Shared connection details for the ISOLATED V0.6 test environment.
#
# Why this file exists
# --------------------
# The test MySQL used to be "whatever mysqld happens to answer on :3306", and
# each script spelled out `-h127.0.0.1 -uroot` on its own. That had two problems:
#
#   1. It meant the test suite could only run on a machine that already had a
#      MySQL with a known root password. On this workstation :3306 is a real
#      MySQL Server 8.0 service (MySQL80) holding tokenhub_dev and the older
#      v03/v04/v05 test schemas, and its root password was never handed over.
#      Pointing the suite at it was therefore both impossible and undesirable.
#   2. The connection tuple (host, port, user) lived in three files, so any move
#      of the instance would silently desynchronise them.
#
# The test MySQL is now a dedicated container (scripts/mysql-env-up.sh) on
# 127.0.0.1:13306 with a generated root password. The host service on :3306 is
# never contacted by anything in this directory, which is what
# docs/T4-隔离测试环境.md promises.
#
# This file is *sourced*, never executed. It only defines functions and
# constants; it performs no I/O and prints nothing on its own.

# Container name and port are pinned twice: here (as defaults) and inside
# mysql-env-up.sh (as guards that refuse to run on anything else). A reviewer
# should be able to grep for 13306 and see the same number everywhere.
TOKENHUB_TEST_DB_CONTAINER=${TOKENHUB_TEST_DB_CONTAINER:-tokenhub-v06-test-mysql}
TOKENHUB_TEST_DB_PORT=${TOKENHUB_TEST_DB_PORT:-13306}

# Credentials live in one ignored file, never in Git. .gitignore already covers
# `.env*`, and mysql-env-up.sh writes this with mode 600.
TOKENHUB_TEST_ENV_FILE=${TOKENHUB_TEST_ENV_FILE:-src/test/.env.local}

# th_load_env_file - load KEY=VALUE pairs from the local env file into the
# environment, without overwriting anything the caller already exported.
#
# Order matters: an explicit `export TOKENHUB_DB_ROOT_PASSWORD=...` in the shell
# must win over the file, so that a one-off run against a different instance
# stays possible. Returns 1 when the file is absent so callers can distinguish
# "no file" from "file with no useful keys".
th_load_env_file() {
  local f="${TOKENHUB_TEST_ENV_FILE}"
  [ -f "$f" ] || return 1
  local line key val
  while IFS= read -r line || [ -n "$line" ]; do
    case "$line" in
      ''|'#'*) continue ;;
    esac
    key=${line%%=*}
    val=${line#*=}
    # Only set when currently empty: an exported value always wins.
    if [ -z "$(eval "printf '%s' \"\${$key:-}\"")" ]; then
      export "$key=$val"
    fi
  done < "$f"
  return 0
}

# th_mysql_client - absolute path to a usable mysql CLI, or failure.
#
# Windows install of MySQL 8.0 does not add bin/ to PATH, and the Git Bash that
# runs these scripts cannot execute the extension-less shim, so mysql.exe is
# probed explicitly.
th_mysql_client() {
  if [ -n "${MYSQL_BIN:-}" ] && [ -x "${MYSQL_BIN}" ]; then
    printf '%s\n' "${MYSQL_BIN}"; return 0
  fi
  local found
  found=$(command -v mysql 2>/dev/null || true)
  [ -n "$found" ] && { printf '%s\n' "$found"; return 0; }
  local p
  for p in \
    "/c/Program Files/MySQL/MySQL Server 8.0/bin/mysql.exe" \
    "/c/Program Files/MySQL/MySQL Server 8.0/bin/mysql"; do
    [ -x "$p" ] && { printf '%s\n' "$p"; return 0; }
  done
  return 1
}

# th_mysql_root - run the root client against the ISOLATED instance.
#
# The port is always explicit. Omitting it would reconnect to :3306 on the host,
# i.e. to somebody else's database - the exact accident this file prevents.
th_mysql_root() {
  local bin
  bin=$(th_mysql_client) || {
    echo "REFUSING: no mysql client found (set MYSQL_BIN)" >&2
    return 3
  }
  [ -n "${TOKENHUB_DB_ROOT_PASSWORD:-}" ] || {
    echo "REFUSING: TOKENHUB_DB_ROOT_PASSWORD is not set" >&2
    return 3
  }
  MYSQL_PWD="${TOKENHUB_DB_ROOT_PASSWORD}" "$bin" --default-character-set=utf8mb4 \
    -h127.0.0.1 -P"${TOKENHUB_TEST_DB_PORT}" -uroot "$@"
}

# th_export_app_env - map the test-environment credentials onto the variable names the
# application actually reads.
#
# The two sets of names exist for a reason: the backend reads TOKENHUB_DB_PASSWORD /
# TOKENHUB_MQ_PASSWORD (generic, profile-agnostic), while the environment files are named
# TOKENHUB_TEST_* so an accidental `source` of the wrong file cannot silently point a dev
# process at test data. This function is the single, explicit place where the rename
# happens; nothing else needs to know both spellings.
#
# Existing values win, so a one-off run against a different broker stays possible.
th_export_app_env() {
  export TOKENHUB_DB_HOST="${TOKENHUB_DB_HOST:-127.0.0.1}"
  export TOKENHUB_DB_PORT="${TOKENHUB_DB_PORT:-${TOKENHUB_TEST_DB_PORT}}"
  export TOKENHUB_DB_USER="${TOKENHUB_DB_USER:-tokenhub_test}"
  export TOKENHUB_DB_PASSWORD="${TOKENHUB_DB_PASSWORD:-${TOKENHUB_TEST_DB_PASSWORD:-}}"

  export TOKENHUB_MQ_USER="${TOKENHUB_MQ_USER:-tokenhub}"
  export TOKENHUB_MQ_PASSWORD="${TOKENHUB_MQ_PASSWORD:-${TOKENHUB_TEST_MQ_PASSWORD:-}}"
  export TOKENHUB_MQ_VHOST="${TOKENHUB_MQ_VHOST:-tokenhub}"
  if [ -z "${TOKENHUB_MQ_PORT:-}" ]; then
    local mapped
    mapped=$(docker port "${TOKENHUB_TEST_MQ_CONTAINER:-tokenhub-v06-test-rabbit}" 5672/tcp 2>/dev/null | sed 's/.*://')
    export TOKENHUB_MQ_PORT="${mapped:-5673}"
  fi
}

# th_assert_test_mysql - the container exists, is running, and maps 3306 to the
# pinned host port. Anything else is a configuration drift we refuse to guess at.
th_assert_test_mysql() {
  if ! docker inspect "$TOKENHUB_TEST_DB_CONTAINER" >/dev/null 2>&1; then
    echo "REFUSING: mysql container '$TOKENHUB_TEST_DB_CONTAINER' not found - run scripts/mysql-env-up.sh" >&2
    return 3
  fi
  local running
  running=$(docker inspect -f '{{.State.Running}}' "$TOKENHUB_TEST_DB_CONTAINER" 2>/dev/null || echo false)
  [ "$running" = "true" ] || {
    echo "REFUSING: mysql container '$TOKENHUB_TEST_DB_CONTAINER' is not running - run scripts/mysql-env-up.sh" >&2
    return 3
  }
  local mapped
  mapped=$(docker port "$TOKENHUB_TEST_DB_CONTAINER" 3306/tcp 2>/dev/null | sed 's/.*://')
  [ "$mapped" = "$TOKENHUB_TEST_DB_PORT" ] || {
    echo "REFUSING: mysql container maps to '$mapped', expected $TOKENHUB_TEST_DB_PORT" >&2
    return 3
  }
  return 0
}
