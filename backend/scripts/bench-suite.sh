#!/usr/bin/env bash
# Runs the whole V0.7.2 benchmark suite in the order the report presents it.
#
# Why a suite runner and not five commands in a shell history
# ----------------------------------------------------------
# The scenarios share one fixture and one broker; running them by hand is how the first
# attempt pointed three scenarios at the acceptance schema and how two consecutive runs
# ended up with different consumer counts. Every scenario here is invoked through
# scripts/bench-run.sh, which owns the artifact gate, the schema check and the evidence
# directory, so a suite run produces a set of directories that differ only in the
# variable each scenario is meant to vary.
#
# Ordering matters in one place: the soak runs last because it is the only scenario whose
# result is meaningful on a quiet machine. Anything else running - including the operator
# probing `docker stats` - competes for the same 7.63 GiB VM and shows up as throughput
# loss. During a suite run, look at the evidence files that have already been written and
# nothing else.
#
# Usage
#   bash scripts/bench-suite.sh                 # full suite, ~3.5h
#   STEPS=sweep,users bash scripts/bench-suite.sh
#   SEED=0 bash scripts/bench-suite.sh          # reuse the existing fixture
#
# Every knob is an env var with the value the report used; see bench-one.sh for the
# individual scenario defaults.
set -uo pipefail
cd "$(dirname "$0")/.."

STEPS=${STEPS:-sweep,users,backlog,soak}
SEED=${SEED:-1}
CONSUMER_COUNTS=${CONSUMER_COUNTS:-"1 2 4"}

STAMP=$(date +%Y%m%d-%H%M%S)
LOG_ROOT=${LOG_ROOT:-/tmp/tokenhub-bench-$STAMP}
mkdir -p "$LOG_ROOT"
echo "== suite $STAMP  steps=$STEPS  logs=$LOG_ROOT"
git rev-parse HEAD > "$LOG_ROOT/commit.txt" 2>/dev/null
git status --porcelain src/main src/test scripts sql > "$LOG_ROOT/dirty.txt" 2>/dev/null
{ uname -a; docker info --format '{{.ServerVersion}} cpu={{.NCPU}} mem={{.MemTotal}}'; } \
  > "$LOG_ROOT/env.txt" 2>&1

run() {                       # run <name> <env-assignments...> -- <scenario>
  local name=$1; shift
  local envs=()
  while [ "$1" != "--" ]; do envs+=("$1"); shift; done
  shift
  local scenario=$1
  echo
  echo "===== $name ($scenario) $(date +%H:%M:%S)"
  env "${envs[@]}" bash scripts/bench-run.sh "$scenario" > "$LOG_ROOT/$name.log" 2>&1
  local rc=$?
  echo "===== $name exit=$rc  tail:"
  tail -4 "$LOG_ROOT/$name.log"
  return $rc
}

if [ "$SEED" = "1" ]; then
  echo "===== seed $(date +%H:%M:%S)"
  bash scripts/bench-seed.sh > "$LOG_ROOT/seed.log" 2>&1 || { echo "seed FAILED"; exit 3; }
  tail -3 "$LOG_ROOT/seed.log"
fi

case ",$STEPS," in *,sweep,*)
  run sweep LEVELS=50,100,200,500,1000 RUNS=3 WARMUP=60 MEASURE=180 \
      USERS_POOL=1000 SECKILL=10 PAY_RATE=20 -- sweep ;;
esac

case ",$STEPS," in *,users,*)
  # One variable at a time: the pool changes across a consumer count, then the consumer
  # count changes. Prefetch is left at the application default in every cell, because two
  # changed variables produce a table nobody can attribute.
  for c in $CONSUMER_COUNTS; do
    run "users-c$c" CONSUMERS="$c" POOLS=1,100,1000,-1 USERS_LEVEL=200 \
        WARMUP=60 MEASURE=180 PAY_RATE=20 -- users
  done ;;
esac

case ",$STEPS," in *,backlog,*)
  # Two modes, because "the broker was up" and "the broker came back" are different
  # claims about the same code path.
  run backlog-drain BACKLOG=1000,10000,50000 BACKLOG_MODE=drain CONSUMERS=1 -- backlog
  run backlog-outage BACKLOG=1000,10000,50000 BACKLOG_MODE=outage CONSUMERS=1 \
      OUTAGE_SECONDS=30 -- backlog ;;
esac

case ",$STEPS," in *,soak,*)
  run soak SOAK_MINUTES=45 SOAK_LEVEL=100 SOAK_POOL=1000 SOAK_WINDOW=60 \
      SECKILL=10 PAY_RATE=20 -- soak ;;
esac

echo
echo "== suite done $(date +%H:%M:%S); logs in $LOG_ROOT"
