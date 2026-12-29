#!/usr/bin/env bash
# Rebuild the isolated RabbitMQ used by the V0.7 (Outbox) work.
#
# Isolation contract — same three rules as scripts/test-env-up.sh:
#   1. the container name must be the test one (tokenhub-v06-test-rabbit)
#   2. the host port must be 5673/15673, never 5672/15672 (a local broker)
#   3. the vhost is 'tokenhub'; the app never talks to '/'
#
# Credentials never enter Git. Order of resolution:
#   1. $TOKENHUB_TEST_MQ_PASSWORD
#   2. src/test/.env.local   (git-ignored, created on first run, chmod 600)
#   3. generate a random one and write it to src/test/.env.local
#
# Usage:
#   bash scripts/rmq-env-up.sh            # create or recreate
#   bash scripts/rmq-env-up.sh --keep     # reuse a running container
set -euo pipefail
cd "$(dirname "$0")/.."

CONTAINER=${TOKENHUB_TEST_MQ_CONTAINER:-tokenhub-v06-test-rabbit}
AMQP_PORT=${TOKENHUB_TEST_MQ_PORT:-5673}
MGMT_PORT=${TOKENHUB_TEST_MQ_MGMT_PORT:-15673}
VHOST=tokenhub
USER=tokenhub
ENVFILE=src/test/.env.local

[ "$CONTAINER" = "tokenhub-v06-test-rabbit" ] || { echo "REFUSING: container must be tokenhub-v06-test-rabbit, got $CONTAINER" >&2; exit 2; }
[ "$AMQP_PORT" = "5673" ] || { echo "REFUSING: amqp port must be 5673, got $AMQP_PORT" >&2; exit 2; }
[ "$MGMT_PORT" = "15673" ] || { echo "REFUSING: management port must be 15673, got $MGMT_PORT" >&2; exit 2; }

# ---------- password ----------
PASS=${TOKENHUB_TEST_MQ_PASSWORD:-}
if [ -z "$PASS" ] && [ -f "$ENVFILE" ]; then
  PASS=$(grep -E '^TOKENHUB_TEST_MQ_PASSWORD=' "$ENVFILE" | head -1 | cut -d= -f2-)
fi
if [ -z "$PASS" ]; then
  PASS=$(openssl rand -hex 16 2>/dev/null || head -c 16 /dev/urandom | od -An -tx1 | tr -d ' \n')
  umask 077
  touch "$ENVFILE"
  # Keep any other variables already in the file.
  grep -v '^TOKENHUB_TEST_MQ_PASSWORD=' "$ENVFILE" > "$ENVFILE.tmp" || true
  echo "TOKENHUB_TEST_MQ_PASSWORD=$PASS" >> "$ENVFILE.tmp"
  mv "$ENVFILE.tmp" "$ENVFILE"
  chmod 600 "$ENVFILE" 2>/dev/null || true
  echo "== generated a new RabbitMQ password and stored it in $ENVFILE (git-ignored)"
fi

echo "== container : $CONTAINER"
echo "== amqp      : 127.0.0.1:$AMQP_PORT  (vhost $VHOST, user $USER)"
echo "== management: http://127.0.0.1:$MGMT_PORT"

if [ "${1:-}" = "--keep" ] && [ "$(docker ps -q -f name="^${CONTAINER}$")" != "" ]; then
  echo "== reusing the running container"
else
  docker rm -f "$CONTAINER" >/dev/null 2>&1 || true
  # Deliberately NOT publishing 5672/15672: a stray local broker must not be
  # reachable by the tests, and the tests must not be able to reach it.
  #
  # Two Windows-specific gotchas, both hit on 2026-12-09:
  #
  # 1) /var/lib/rabbitmq must be a NAMED VOLUME. The image ships the directory as
  #    uid 999 (rabbitmq) with mode 1777, but Docker creates a fresh volume's root
  #    as root:root. The broker then cannot write .erlang.cookie, so it dies with
  #    "Error when reading .../.erlang.cookie: eacces".
  # 2) Even with a volume, the mountpoint stays root:root, so the volume has to be
  #    chowned to 999:999 BEFORE the broker starts. Doing it in a throwaway
  #    container is the least surprising way (no custom entrypoint, no --user hacks).
  docker volume rm "${CONTAINER}-data" >/dev/null 2>&1 || true
  docker volume create "${CONTAINER}-data" >/dev/null
  docker run --rm -u 0 -v "${CONTAINER}-data:/var/lib/rabbitmq" \
    --entrypoint sh rabbitmq:3.12-management -c 'chown -R 999:999 /var/lib/rabbitmq' >/dev/null

  docker run -d --name "$CONTAINER" \
    --hostname "$CONTAINER" \
    -v "${CONTAINER}-data:/var/lib/rabbitmq" \
    -p "127.0.0.1:${AMQP_PORT}:5672" \
    -p "127.0.0.1:${MGMT_PORT}:15672" \
    -e RABBITMQ_DEFAULT_USER="$USER" \
    -e RABBITMQ_DEFAULT_PASS="$PASS" \
    -e RABBITMQ_DEFAULT_VHOST="$VHOST" \
    rabbitmq:3.12-management >/dev/null
fi

# ---------- wait for readiness ----------
wait_ready() {
  for i in $(seq 1 60); do
    # await_startup waits for the 'rabbit' app, not just the Erlang node.
    # `rabbitmq-diagnostics ping` answers before the app is up, which then makes
    # `rabbitmqctl list_vhosts` fail with "requires the 'rabbit' app to be running".
    if docker exec "$CONTAINER" rabbitmqctl -q await_startup >/dev/null 2>&1; then
      echo " ready after ${i}s"
      return 0
    fi
    if [ "$(docker inspect -f '{{.State.Running}}' "$CONTAINER" 2>/dev/null)" != "true" ]; then
      return 1
    fi
    printf '.'
    sleep 1
  done
  return 1
}

printf '== waiting for the broker'
if ! wait_ready; then
  echo
  # Known Windows failure: the volume root ends up root:root and the broker (uid 999)
  # cannot create .erlang.cookie. Re-chown and give it one more chance, because the
  # only thing that changed between the failing and working case is ownership.
  echo "== broker did not come up; re-chowning the volume to 999:999 and retrying once"
  # Do NOT remove the container here: `docker start` needs it, and the volume is
  # still attached to it (a throwaway container can mount the same volume anyway).
  docker run --rm -u 0 -v "${CONTAINER}-data:/var/lib/rabbitmq" \
    --entrypoint sh rabbitmq:3.12-management -c 'chown -R 999:999 /var/lib/rabbitmq' >/dev/null
  docker start "$CONTAINER" >/dev/null
  printf '== waiting for the broker (retry)'
  if ! wait_ready; then
    echo
    echo "FAIL: broker did not become ready" >&2
    docker logs --tail 30 "$CONTAINER" >&2
    exit 3
  fi
fi

# ---------- second vhost for the dev / demo profile ----------
# One broker, two vhosts, on purpose.
#   tokenhub      <- v06-test, driven by the acceptance suite
#   tokenhub-dev  <- v06-dev, the 8088 demo site
# Sharing one vhost would put both environments' events in the same queues. A demo
# payment would then be consumed by whichever JVM happened to be running, against
# whichever schema that JVM is connected to, which is a cross-environment data leak
# dressed up as a queue. A vhost is the cheapest correct boundary: separate
# namespaces, same container, same credentials.
DEV_VHOST=tokenhub-dev
docker exec "$CONTAINER" rabbitmqctl -q add_vhost "$DEV_VHOST" >/dev/null 2>&1 || true
docker exec "$CONTAINER" rabbitmqctl -q set_permissions -p "$DEV_VHOST" "$USER" '.*' '.*' '.*' >/dev/null 2>&1 \
  || { echo "FAIL: could not grant '$USER' access to $DEV_VHOST" >&2; exit 4; }

# ---------- verify the isolation contract on the live container ----------
MAP=$(docker port "$CONTAINER" 5672/tcp | sed 's/.*://')
[ "$MAP" = "$AMQP_PORT" ] || { echo "FAIL: container maps 5672 to $MAP, expected $AMQP_PORT" >&2; exit 4; }

for v in "$VHOST" "$DEV_VHOST"; do
  docker exec "$CONTAINER" rabbitmqctl -q list_vhosts name | grep -qx "$v" \
    || { echo "FAIL: vhost $v missing" >&2; exit 4; }
done

echo "== vhosts    : $(docker exec "$CONTAINER" rabbitmqctl -q list_vhosts name | tr '\n' ' ')"
echo "== version   : $(docker exec "$CONTAINER" rabbitmqctl -q status 2>/dev/null | grep -i 'RabbitMQ version' | head -1 | sed 's/^ *//')"
echo "OK: isolated RabbitMQ ready (management http://127.0.0.1:$MGMT_PORT, user $USER)"
