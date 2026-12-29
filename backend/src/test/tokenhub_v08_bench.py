"""V0.7.2 benchmark: graded concurrency, multi-user contention, backlog recovery, soak.

Read this before quoting any number it prints
---------------------------------------------
Two different kinds of data live in this file's output, and the report never mixes them:

  * **Seeded history** - 1e6 orders, ledger rows and dispatched outbox rows in
    ``tokenhub_v08_bench_test`` (scripts/bench-seed.sh). It exists only so that indexes,
    scans and pagination meet realistic cardinality. It is never counted as throughput.
  * **Measured traffic** - HTTP requests issued from here against the running backend,
    timestamped on the client, correlated with the application log and with row counts
    read back out of MySQL. Every QPS, percentile and arrival number in the report comes
    from this second category.

Nothing is estimated. Where a metric could not be captured on this machine (JVM
process CPU - ``wmic`` is blocked by local security policy and ``/actuator/metrics`` is
not exposed) the field is left empty and the report says so instead of substituting a
proxy that looks like a measurement.

Why one tool instead of JMeter/ab/wrk
-------------------------------------
The questions being asked here are not all "how many requests per second":

  * arrival latency needs the payment response time correlated with the OUTBOX_SENT /
    GRANT_APPLIED lines the application writes, i.e. a client that can read the log;
  * correctness needs order ids read back out of MySQL after the run;
  * backlog recovery needs the broker stopped and started mid-run;
  * the multi-user comparison needs the *same* client with only one variable changed.

A load generator that reports response times but cannot see the system under test
answers the first question and none of the others, and splitting the experiment across
two tools would make the cells incomparable. The cost is Python's threading model, which
is why every level also reports the achieved request rate: if the client were the
bottleneck that fact would be visible in the numbers rather than assumed away.

Usage
-----
  python src/test/tokenhub_v08_bench.py <jar> <mysql> <evidence-dir> <scenario> [k=v ...]

  scenarios
    sweep     graded concurrency 50/100/200/500/1000, mixed workload, N runs each
    users     single-user hotspot vs 100 vs 1000 users, x consumer concurrency
    backlog   pre-built PENDING backlog, broker outage and recovery
    soak      continuous load for a fixed duration, sampling throughout
    reserve   pre-creates the activity id blocks the users/soak scenarios rely on
    explain   EXPLAIN ANALYZE of the four query families the user asked about

  options (defaults in brackets)
    LEVELS=50,100,200,500,1000   sweep levels
    RUNS=3                       independent runs per cell
    WARMUP=60                    seconds discarded before measuring
    MEASURE=180                  seconds measured
    USERS_POOL=1000              payment users in sweep/soak
    CONSUMERS=1                  app consumer concurrency
    SECKILL=10                   seckill share of the mixed workload, percent
    PAY_RATE=40                  payment rate cap, events/s (0 = unlimited)
    POOLS=1,100,1000,-1          users scenario: 1 account, 100, 1000, and -1 = mix
    USERS_LEVEL=200              users scenario concurrency
    BACKLOG=1000,10000,50000     backlog sizes
    BACKLOG_MODE=drain|outage    backlog with the broker up, or stopped then restored
    OUTAGE_SECONDS=30            how long the broker stays down in outage mode
    SOAK_MINUTES=40              soak duration
    SOAK_LEVEL=100               soak concurrency
    SOAK_POOL=1000               soak payment accounts
    SOAK_WINDOW=60               soak aggregation window, seconds
    JVM_MEM=1g                   -Xms/-Xmx for the application under test

  Both counters (order id and per-block pair index) are persisted in bench_alloc and only
  ever increase, so a scenario can be repeated on one fixture. A fresh fixture is still
  required before a *comparable* round: scripts/bench-seed.sh resets both counters and the
  1e6-row history, then `reserve` creates the activity blocks, then the scenarios.
"""
import http.client
import json
import os
import queue
import random
import re
import subprocess
import sys
import threading
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime

import tokenhub_v03_integration as t

# ---------------------------------------------------------------------------
# Environment. The schema name is the one guard that matters: everything below writes to
# it, and a typo would put a million fixture rows into the acceptance database.
# ---------------------------------------------------------------------------
BENCH_DB = os.environ.get('BENCH_DB', 'tokenhub_v08_bench_test')
PORT = int(os.environ.get('BENCH_PORT', '18088'))
REDIS = 'tokenhub-v06-test-redis'
MQ_CONTAINER = os.environ.get('TOKENHUB_TEST_MQ_CONTAINER', 'tokenhub-v06-test-rabbit')
MQ_MGMT = os.environ.get('TOKENHUB_MQ_MGMT', 'http://127.0.0.1:15673')
MQ_VHOST = 'tokenhub'
QUEUE_GRANT = 'tokenhub.quota.grant'
JSTAT = os.environ.get('TOKENHUB_JSTAT', r'C:\Program Files\Java\jdk1.8.0_144\bin\jstat.exe')

t.DB = BENCH_DB
t.REDIS = REDIS
t.STREAM = 'stream.token.orders.v2'
# tokenhub_v03_integration.sql() authenticates as this account using the app password.
# It defaults to root, which would fail with the app password - the same trap the V0.7
# benchmark hit. Privileges are per-schema, so scripts/bench-seed.sh re-grants this
# account on the benchmark schema when it recreates it.
os.environ.setdefault('TOKENHUB_TEST_DB_USER', 'tokenhub_test')

LEVELS = [int(x) for x in os.environ.get('LEVELS', '50,100,200,500,1000').split(',') if x.strip()]
RUNS = int(os.environ.get('RUNS', '3'))
WARMUP = int(os.environ.get('WARMUP', '60'))
MEASURE = int(os.environ.get('MEASURE', '180'))
USERS_POOL = int(os.environ.get('USERS_POOL', '1000'))
CONSUMERS = int(os.environ.get('CONSUMERS', '1'))
SECKILL_SHARE = int(os.environ.get('SECKILL', '10'))
# Bumped whenever a change alters what a run measures, and written into every payload. The
# sweep evidence and the multi-account evidence were produced by different revisions of this
# file; the report says which, instead of implying one script produced them all.
SCRIPT_REV = 'v08.3'
# Fixed so the GC and memory columns describe the same heap at every concurrency level,
# and so the JVM's startup commit stays inside what the host has left.
JVM_MEM = os.environ.get('JVM_MEM', '1g')
# Payments per second offered to the system, across all workers. 0 = uncapped.
#
# 40, not "whatever the mix produces", because one commit on this host costs ~17 ms
# (innodb_flush_log_at_trx_commit=1, sync_binlog=1, fsync on a Docker Desktop volume) and
# the grant consumer performs one transaction per event: its ceiling measured 58-117/s
# depending on how well concurrent commits coalesce. Offering more than that does not
# measure the payment endpoint - it measures queue growth, and arrival latency becomes
# "seconds since the request" (14.6s at 20 clients, evidence 20261209-160120). Capping
# keeps the async path in steady state so the number is a service time.
#
# The ceiling itself is measured where it belongs: scenario backlog (drain rate at 1
# consumer) and scenario users (1/2/4 consumers). PAY_RATE=0 restores the uncapped
# behaviour used for the saturation demonstration.
PAY_RATE = int(os.environ.get('PAY_RATE', '40'))
# Size of the id block reserved for supply activities. Fixed and large so that the admin
# API's auto-increment ids (which start after the block) can never land inside it.
SUPPLY_ACT_RESERVE = int(os.environ.get('SUPPLY_ACT_RESERVE', '20000'))
# Id block handed to each supply-activity group. Groups must not overlap: two groups that
# share an activity id also share (user, activity) pairs, and uq_user_activity would then
# reject one of them without saying which. Blocks are created whole, before any
# API-created activity can claim an id inside them.
SUPPLY_ACT_BLOCK = int(os.environ.get('SUPPLY_ACT_BLOCK', '40000'))
# Where the multi-account scenario's blocks start, and how big they are.
#
# The block has to be sized per *pool*, not per page of orders. With pool=1 the bijection
# degenerates: user=(x MOD 1)+1 is always 1, so act=base+(x DIV 1) means every single order
# consumes a fresh activity id. A 40000 block therefore lasts exactly 40000 payments and
# then spills into the next pool's block - and the next write is rejected by
# uq_user_activity, which is a constraint doing its job on a fixture that lied about its
# capacity. 120000 covers a 240-second level at the pacing this machine sustains with a
# wide margin, and 7 blocks of it still fit far below the live id space.
USERS_ACT_BASE = int(os.environ.get('USERS_ACT_BASE', '2000000'))
USERS_ACT_BLOCK = int(os.environ.get('USERS_ACT_BLOCK', '120000'))
SAMPLE_MS = int(os.environ.get('SAMPLE_MS', '3000'))

# Pre-generated history occupies order ids 1..1e6 (see scripts/bench-seed.sh). Unpaid
# orders minted for the load test live at 1e7+; real traffic lands near 6.6e17. Three
# disjoint ranges, so any row can be classified by id alone.
HISTORY_MAX = 1_000_000
SUPPLY_BASE = 10_000_000
SUPPLY_ACT_BASE = 1000       # seeded activities are 1001..1010 history, 1011.. supply
SUPPLY_LIMIT = 1_000_000_000  # top of the minted-order id range (< 1e9, far below live ids)

LOG_STAMP = re.compile(r'^(\d{4}-\d\d-\d\d \d\d:\d\d:\d\d\.\d{3})')
SENT_LINE = re.compile(r'OUTBOX_SENT event=([0-9a-f-]{36})')
GRANT_LINE = re.compile(r'GRANT_APPLIED event=([0-9a-f-]{36})')
LEASE_LOST = re.compile(r'OUTBOX_LEASE_RECOVERED|OUTBOX_SENT_STAMP_LOST|CONFIRM_TIMEOUT')


# ---------------------------------------------------------------------------
# Guards and small helpers
# ---------------------------------------------------------------------------
def assert_isolated():
    assert BENCH_DB.endswith('_test') and BENCH_DB != 'tokenhub_v06_test', \
        f'refusing: BENCH_DB={BENCH_DB} is not a dedicated benchmark schema'
    port = subprocess.check_output(['docker', 'port', REDIS, '6379/tcp']).decode().strip()
    assert port.endswith(':6388'), f'refusing: redis maps to {port}'
    mapped = subprocess.check_output(['docker', 'port', MQ_CONTAINER, '5672/tcp']).decode().strip()
    assert mapped.endswith(':5673'), f'refusing: rabbit maps to {mapped}'
    print(f'isolation ok: {BENCH_DB} redis={REDIS} mq={MQ_CONTAINER} port={PORT}', flush=True)


def sql(stmt):
    return t.sql(stmt)


def sql_root(stmt):
    return t.sql_root(stmt)


def sql_slow(stmt, timeout=180):
    """Read-only probe with its own timeout, for queries that scan a million rows.

    ``t.sql`` hard-codes 15s, which is right for a fixture assertion and wrong for a
    reconciliation count: at 500 concurrent writers the outbox range scan took longer than
    that and killed a 31-minute sweep cell with subprocess.TimeoutExpired rather than a
    number. The statement is unchanged; only the patience is.
    """
    argv = [t.MYSQL, '--default-character-set=utf8mb4', '-h127.0.0.1', '-P' + t.DB_PORT,
            '-u' + os.environ.get('TOKENHUB_TEST_DB_USER', 'root'), '-NB', BENCH_DB, '-e', stmt]
    done = subprocess.run(argv, capture_output=True, text=True, timeout=timeout,
                          env=dict(os.environ, MYSQL_PWD=t.PASSWORD))
    if done.returncode != 0:
        raise RuntimeError('MYSQL_FAILED: ' + done.stderr.strip()[:400])
    return done.stdout.strip()


def mysql(stmt, root=True):
    """Runs one statement and raises with the server's own message on failure.

    t.sql_root/check_output raises CalledProcessError with the message on the captured
    stream, which is invisible from the traceback - the first fixture insert failed with
    nothing but "returned non-zero exit status 1" and cost an hour. Every write in this
    module goes through here so a failure names its cause.
    """
    user = 'root' if root else os.environ.get('TOKENHUB_TEST_DB_USER', 'tokenhub_test')
    password = os.environ['TOKENHUB_DB_ROOT_PASSWORD'] if root else t.PASSWORD
    argv = [t.MYSQL, '--default-character-set=utf8mb4', '-h127.0.0.1', '-P' + t.DB_PORT,
            '-u' + user, '-NB', BENCH_DB, '-e', stmt]
    done = subprocess.run(argv, capture_output=True, text=True,
                          env=dict(os.environ, MYSQL_PWD=password), timeout=1800)
    if done.returncode != 0:
        raise RuntimeError('MYSQL_FAILED: ' + done.stderr.strip()[:600])
    return done.stdout.strip()


def percentile(values, fraction):
    """Nearest-rank, matching the V0.7 definitions so the tables stay comparable."""
    if not values:
        return 0.0
    ordered = sorted(values)
    index = min(len(ordered) - 1, max(0, int(round(fraction * len(ordered))) - 1))
    return round(ordered[index], 2)


def bar(values, width=48):
    """Tiny sparkline for the console log - the JSON keeps the raw series."""
    if not values:
        return ''
    top = max(values) or 1
    return ''.join('#:-=.'[min(3, int(v / top * 3.99))] for v in values)


# ---------------------------------------------------------------------------
# Application lifecycle
# ---------------------------------------------------------------------------
def log_path():
    return t.OUT / 'app.log'


def gc_log_path():
    return t.OUT / 'gc.log'


def start_app(extra_env=None, jvm_extra=None, wait_consumers=True):
    """Starts the backend against the benchmark schema.

    ``spring.datasource.url`` is overridden on the command line rather than by adding a
    profile: the profile URLs name a schema each, and adding one for the benchmark would
    mean the V0.6/V0.7/V0.8 runs could be pointed at different databases by an
    environment variable nobody re-reads. Overriding one property makes the database this
    process used a property of its argv, which the report records.

    The GC log is requested because this JVM has no metrics endpoint: ``jstat`` gives
    heap and pause totals while it runs, and the log gives the pause distribution after
    it stops. Both are needed to say anything true about memory pressure.
    """
    env = dict(os.environ,
               TOKENHUB_DB_USER=os.environ.get('TOKENHUB_TEST_DB_USER', 'tokenhub_test'),
               TOKENHUB_DB_PASSWORD=t.PASSWORD,
               TOKENHUB_ADMIN_USER_IDS='900001',
               TOKENHUB_ENABLE_MOCK='true',
               TOKENHUB_SETTLEMENT_MODE='async',
               TOKENHUB_MQ_CONSUMER_CONCURRENCY=str(CONSUMERS),
               TOKENHUB_MQ_PREFETCH=os.environ.get('PREFETCH', '8'))
    env.update(extra_env or {})
    gc = gc_log_path()
    # socketTimeout is a harness knob, and 3000 was too tight for one specific experiment.
    #
    # In the hot-account scenario every worker reads and writes the SAME user, so the order
    # list stops being a 10-row index lookup and becomes a sort over that user's whole
    # history - legitimately slower than 3 s. The driver then kills the socket, the pool
    # churns, and the app answers 200-with-error while Hikari reports createTimeout: the
    # run records a connection catastrophe where the interesting number was a slow query.
    # A measured slow query is data; a killed socket is a harness defect disguised as one.
    socket_timeout = os.environ.get('JDBC_SOCKET_TIMEOUT', '3000')
    url = (f'jdbc:mysql://127.0.0.1:13306/{BENCH_DB}?useSSL=false'
           f'&serverTimezone=Asia/Shanghai&connectTimeout=1500'
           f'&socketTimeout={socket_timeout}')
    argv = [t.JAVA, '-Dfile.encoding=UTF-8',
            # A fixed heap, for two reasons that happen to agree. Experimentally: a
            # default (1/4 of RAM) heap lets the JVM resize between levels, so the GC
            # numbers at 50 and at 1000 concurrency would not be comparable - they would
            # describe different heap geometries as well as different load. Operationally:
            # on Windows the JVM reserves the whole -Xmx as commit charge at startup, and
            # this host had ~3 GB of commit free with the IDE and Docker running, so the
            # default 4 GB heap died with WinError 1455 ("page file too small") before
            # serving a single request. 1 GiB is stated in the report alongside the
            # numbers it produced.
            f'-Xms{JVM_MEM}', f'-Xmx{JVM_MEM}',
            f'-Xloggc:{gc}', '-XX:+PrintGCDetails', '-XX:+PrintGCDateStamps',
            '-jar', t.JAR,
            '--spring.config.name=tokenhub-env', '--spring.profiles.active=v06-test',
            '--spring.redis.timeout=2s', f'--server.port={PORT}',
            '--spring.datasource.url=' + url] + list(jvm_extra or [])
    log = log_path()
    with log.open('wb') as handle:
        process = subprocess.Popen(argv, env=env, stdout=handle, stderr=subprocess.STDOUT)
    t.workers[0] = (process, log)
    print('app argv:', ' '.join(argv[argv.index('-jar') + 2:]), flush=True)

    def ready():
        text = log.read_text(encoding='utf-8', errors='replace')
        if process.poll() is not None:
            raise RuntimeError(text[-4000:])
        return 'Tomcat started' in text and ('group created from 0-0' in text
                                             or 'Using existing order stream group' in text)
    t.wait(ready, timeout=120)
    text = log.read_text(encoding='utf-8', errors='replace')
    assert 'PRECONDITION_FAILED' not in text, \
        'the broker refused a queue declaration - reset the topology first'
    if wait_consumers:
        t.wait(lambda: queue_stat(QUEUE_GRANT)[0] >= 1, True, 30)
    pid = jvm_pid()
    print(f'app up: pid={pid} consumers={CONSUMERS} prefetch={env.get("TOKENHUB_MQ_PREFETCH")}',
          flush=True)
    return pid


def stop_app():
    for slot in list(t.workers):
        try:
            t.halt(slot)
        except Exception:
            pass


def jvm_pid():
    """Finds the backend's pid so jstat can be pointed at it.

    ``jps`` lists JVMs owned by the invoking user; the benchmark jar is the only one
    whose command line contains it, which is enough to disambiguate on this host.
    """
    jps = os.path.join(os.path.dirname(JSTAT), 'jps.exe')
    try:
        out = subprocess.run([jps, '-l'], capture_output=True, text=True, timeout=20).stdout
    except Exception:
        return None
    jar = os.path.basename(t.JAR)
    for line in out.splitlines():
        if jar in line:
            return line.split()[0]
    return None


# ---------------------------------------------------------------------------
# Broker helpers (management HTTP API, same port the acceptance suite uses)
# ---------------------------------------------------------------------------
def mq(method, path, body=None):
    req = urllib.request.Request(MQ_MGMT + path, method=method,
                                 data=None if body is None else json.dumps(body).encode(),
                                 headers={'Content-Type': 'application/json'})
    password_mgr = urllib.request.HTTPPasswordMgrWithDefaultRealm()
    password_mgr.add_password(None, MQ_MGMT, os.environ.get('TOKENHUB_MQ_USER', 'tokenhub'),
                              os.environ.get('TOKENHUB_TEST_MQ_PASSWORD', ''))
    opener = urllib.request.build_opener(urllib.request.HTTPBasicAuthHandler(password_mgr))
    with opener.open(req, timeout=10) as response:
        raw = response.read()
        return json.loads(raw) if raw else None


def queue_stat(name):
    """(consumers, ready, unacked) for a queue, or (0, -1, -1) if it does not exist."""
    try:
        data = mq('GET', f'/api/queues/{MQ_VHOST}/{name}')
        return (data.get('consumers') or 0, data.get('messages_ready') or 0,
                data.get('messages_unacknowledged') or 0)
    except Exception:
        return (0, -1, -1)


def reset_topology():
    """Deletes the grant/retry/DLQ queues and the exchanges.

    Queues outlive the process that declared them and an earlier suite may have created
    them with a different retry TTL, which the broker treats as a conflict. Starting from
    nothing is what makes each scenario independent of what ran before it.
    """
    for name in (QUEUE_GRANT, QUEUE_GRANT + '.retry', QUEUE_GRANT + '.dlq'):
        try:
            mq('DELETE', f'/api/queues/{MQ_VHOST}/{name}')
        except Exception:
            pass
    for name in ('tokenhub.events', 'tokenhub.dlx'):
        try:
            mq('DELETE', f'/api/exchanges/{MQ_VHOST}/{name}')
        except Exception:
            pass


def broker(action):
    subprocess.run(['docker', action, MQ_CONTAINER], check=True,
                   stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    if action == 'start':
        for _ in range(120):
            try:
                mq('GET', '/api/overview')
                return
            except Exception:
                time.sleep(1)
        raise RuntimeError('broker did not come back within 120s')


def redis_cli(*args):
    return subprocess.run(['docker', 'exec', REDIS, 'redis-cli'] + list(args),
                          capture_output=True, text=True).stdout.strip()


def flush_redis():
    redis_cli('FLUSHALL')


# ---------------------------------------------------------------------------
# Authentication for the synthetic users
# ---------------------------------------------------------------------------
PHONE = '188{:08d}'          # matches the phones scripts/bench-seed.sh inserted


def login(user_index):
    """Logs in as seeded user (user_index+1) and returns (token, user_id).

    Uses the seeded users on purpose. They already own an account row and ten settled
    orders, so ``/account/transactions`` and ``/order/list`` are paginating over a
    realistic history instead of an empty one, and the first payment of a run does not
    pay for an upsert that later payments do not.
    """
    phone = PHONE.format(user_index + 1)
    code = t.request(PORT, '/user/code?phone=' + phone, post=True)
    assert code['success'], code
    value = t.redis('GET', 'login:code:' + phone)
    token = t.request(PORT, '/user/login', {'phone': phone, 'code': value})['data']
    uid = int(t.request(PORT, '/user/me', token=token)['data']['id'])
    assert uid == user_index + 1, f'phone {phone} resolved to user {uid}, expected {user_index+1}'
    return token, uid


def login_many(count):
    """Logs in `count` seeded users: (token, uid) pairs in index order.

    Three phases instead of one call per user. The single-phase version shelled out to
    `docker exec redis-cli GET login:code:<phone>` once per user, which is fine for a
    hundred and fatal for a thousand: Docker Desktop serialises those execs and one of
    them hit the 15s timeout, killing the run before the first cell had started
    (20261209-162006). Requesting every code first, reading them all with one MGET and
    only then logging in turns 1000 execs into 1.
    """
    phones = [PHONE.format(i + 1) for i in range(count)]

    def request_code(phone):
        body = t.request(PORT, '/user/code?phone=' + phone, post=True)
        if not body.get('success'):
            raise RuntimeError(f'CODE_FAILED {phone} {str(body)[:120]}')
        return True

    with ThreadPoolExecutor(max_workers=32) as pool:
        list(pool.map(request_code, phones))

    codes = json.loads(redis_cli('--json', 'MGET', *['login:code:' + p for p in phones]))
    if len(codes) != count:
        raise RuntimeError(f'CODE_COUNT wanted={count} got={len(codes)}')

    def resolve(pair):
        index, (phone, code) = pair
        if not code:
            raise RuntimeError(f'CODE_MISSING {phone}')
        token = t.request(PORT, '/user/login', {'phone': phone, 'code': code})['data']
        uid = int(t.request(PORT, '/user/me', token=token)['data']['id'])
        if uid != index + 1:
            raise RuntimeError(f'USER_MISMATCH phone={phone} got={uid} expected={index + 1}')
        return token, uid

    with ThreadPoolExecutor(max_workers=32) as pool:
        return list(pool.map(resolve, enumerate(zip(phones, codes))))


# ---------------------------------------------------------------------------
# Order supply
# ---------------------------------------------------------------------------
ALLOC_LOCK = threading.Lock()


def ensure_activity_block(act_base, need, block=None):
    """Creates the whole activity block [act_base, act_base+block) once.

    Two fixtures share `seckill_activity`. Supply orders need one activity per pool-sized
    batch, taken from a block; the seckill workload creates its own activities through the
    admin API, whose ids come from AUTO_INCREMENT and therefore continue right after the
    highest row in the table.

    Growing the block lazily is what broke this: after the API had already handed out
    id 1041, a later top-up allocated 1041 as a supply activity, so one
    (user, activity) pair belonged to a paid order and to a seckill order at the same time.
    uq_user_activity then silently dropped part of the next batch - 40000 wanted, 38258
    landed, and the shortfall only became visible once the allocator started asserting on
    it. Reserving the whole block before any API-created activity exists keeps the two id
    spaces disjoint.
    """
    block = block or SUPPLY_ACT_BLOCK
    if need > block:
        raise RuntimeError(f'ACT_BLOCK_OVERFLOW act_base={act_base} need={need} '
                           f'block={block} - raise SUPPLY_ACT_BLOCK / USERS_ACT_BLOCK')
    last = act_base + block - 1
    have = int(sql(f"SELECT COUNT(*) FROM seckill_activity WHERE id BETWEEN {act_base} "
                   f"AND {last}"))
    if have >= block:
        return
    mysql(
        "INSERT INTO seckill_activity(id,package_id,title,price_cents,initial_stock,stock,"
        "begin_epoch,end_epoch,version,status,snapshot_package_name,snapshot_token_count,"
        "snapshot_model_key,snapshot_provider_code,snapshot_model_id) "
        f"SELECT {act_base - 1}+n,1,CONCAT('压测供给活动 #',{act_base - 1}+n),1250,"
        "500000,500000,"
        "UNIX_TIMESTAMP()-86400,UNIX_TIMESTAMP()+86400*180,1,'PUBLISHED',"
        "'文本推理 10 万 Token（演示）',100000,'demo-text-v1','demo-labs',1 "
        f"FROM bench_seq WHERE n BETWEEN 1 AND {block} "
        "ON DUPLICATE KEY UPDATE id=id")


def ensure_alloc_counter():
    """Creates the allocation counter and drags it up to the current high-water id.

    The counter is the fix for a real, silent data bug. The first version derived the
    allocation block from MAX(id) of the supply range, which moves *backwards* whenever
    rows are cleaned up: after a failed run's residue was deleted the next allocation
    re-used ids that an earlier allocation had already mapped to (user, activity) pairs,
    ON DUPLICATE KEY swallowed 200 of 2000 rows without a word, and the level quietly
    issued 10% fewer payments than asked for. A counter that only ever increases cannot
    do that.
    """
    mysql("CREATE TABLE IF NOT EXISTS bench_alloc("
          "name VARCHAR(32) NOT NULL PRIMARY KEY, seq BIGINT NOT NULL) ENGINE=InnoDB")
    mysql(f"INSERT INTO bench_alloc(name,seq) SELECT 'order', "
          f"COALESCE(MAX(id),{SUPPLY_BASE - 1}) FROM token_order "
          f"WHERE id BETWEEN {SUPPLY_BASE} AND {SUPPLY_LIMIT} "
          f"ON DUPLICATE KEY UPDATE seq=seq")
    # Belt and braces: rows minted by the old allocator may sit above the counter.
    mysql(f"UPDATE bench_alloc SET seq = GREATEST(seq, (SELECT COALESCE(MAX(id),0) "
          f"FROM token_order WHERE id BETWEEN {SUPPLY_BASE} AND {SUPPLY_LIMIT})) "
          f"WHERE name='order'")


def pair_cursor(act_base, count):
    """Claims `count` consecutive (user, activity) pair indices inside one activity block.

    The pair index is a *separate* counter from the order id, and it is persisted in the
    same ledger table rather than held in the process. Both properties are the result of a
    failure:

    *Separate*, because a scenario that writes to one account must be able to give each of
    its orders its own activity (pool=1 -> one activity per order) without dragging the
    activity ids up to wherever the global id counter has travelled.

    *Persisted*, because a process-local counter restarts at zero. Running the same level
    twice on one fixture then replays the same (user, activity) pairs, `ON DUPLICATE KEY`
    reports success, and every row is silently dropped - the third sweep round died as
    `ALLOC_SHORT wanted=40000 got=0` on an id range that had never been touched, because
    the loss had happened on the pair dimension one step earlier. The users matrix
    (3 consumer counts x 4 pools) and the backlog sizes hit the same wall immediately, so
    the cursor is per block and monotonic, exactly like the id counter.

    A fresh fixture resets both counters to zero, which is why a round can still be
    compared with an earlier round.
    """
    key = f'pair:{act_base}'
    claimed = mysql(f"INSERT INTO bench_alloc(name,seq) VALUES('{key}',{count}) "
                    f"ON DUPLICATE KEY UPDATE seq = seq + {count};\n"
                    f"SELECT seq FROM bench_alloc WHERE name='{key}';")
    end = int(claimed.splitlines()[-1])
    return end - count


def alloc_orders(count, pool_users=None, act_base=None, act_block=None):
    """Mints `count` UNPAID orders and returns [(id, owner_user_id)] pairs.

    Order ids come from a strictly increasing block claimed from `bench_alloc`; the
    (user, activity) pair is a *bijection* of a separate, also monotonic pair index:

        x    = pair index for this activity block
        user = (x MOD pool) + 1
        act  = act_base + (x DIV pool)

    The owner is returned rather than re-derived by the caller. Re-deriving it from the
    order id is how a run once authenticated every payment as the wrong user: the client
    and the allocator disagreed about the modulus, the server answered 404, and 98.9% of
    the payment column was a client bug wearing a performance number's clothes.
    """
    pool = pool_users or USERS_POOL
    act_base = SUPPLY_ACT_BASE + 11 if act_base is None else act_base
    with ALLOC_LOCK:
        ensure_alloc_counter()
        # The pair index is claimed first: if the activity block cannot hold it, the run
        # stops before it has spent ids on rows that cannot be inserted.
        base_x = pair_cursor(act_base, count)
        last_x = base_x + count - 1
        ensure_activity_block(act_base, last_x // pool + 1, act_block)
        claimed = mysql(f"UPDATE bench_alloc SET seq = seq + {count} WHERE name='order';\n"
                        f"SELECT seq FROM bench_alloc WHERE name='order';")
        end = int(claimed.splitlines()[-1])
        first = end - count + 1
        if first - SUPPLY_BASE < 0:
            raise RuntimeError(f'ALLOC_UNDERFLOW end={end} count={count}')
        mysql(
            "INSERT INTO token_order(id,user_id,activity_id,package_id,package_name,"
            "amount_cents,token_count,model_key,provider_code,activity_title,"
            "activity_version,status,create_time,model_id) "
            # The id comes from the ORDER counter (first..end), the owner and the activity
            # come from the PAIR counter (base_x..). They are deliberately not the same
            # number. Writing the id as SUPPLY_BASE+base_x+n-1 is the bug this line used to
            # have: it was correct only while one block existed and both counters started
            # at zero together, and it silently re-minted ids 10000000.. the moment a second
            # block handed out its own pairs from index 0. The rows collided, ON DUPLICATE
            # KEY swallowed them, and the level under-delivered payments with no error until
            # the assertion below fired with got=0.
            f"SELECT {first}+n-1, "
            f"(({base_x}+n-1) MOD {pool})+1, "
            f"{act_base} + (({base_x}+n-1) DIV {pool}), 1, "
            "'文本推理 10 万 Token（演示）',1250,100000,'demo-text-v1','demo-labs',"
            f"CONCAT('压测供给活动 #',{act_base} + (({base_x}+n-1) DIV {pool})),"
            "1,'UNPAID',NOW(),1 "
            f"FROM bench_seq WHERE n BETWEEN 1 AND {count} "
            "ON DUPLICATE KEY UPDATE id=id")
        rows = sql_root(f"SELECT id,user_id FROM token_order WHERE id BETWEEN {first} AND "
                        f"{end} AND status='UNPAID'")
        pairs = []
        for line in rows.splitlines():
            if line.strip():
                oid, owner = line.split('\t')
                pairs.append((int(oid), int(owner)))
        # Under-delivery used to be silent. It is not: a short block means the level will
        # issue fewer payments than its mix implies, and every derived rate would then be
        # computed over a smaller denominator than the report claims.
        if len(pairs) != count:
            raise RuntimeError(f'ALLOC_SHORT wanted={count} got={len(pairs)} '
                               f'range={first}..{end} pool={pool} act_base={act_base}')
        return pairs


class OrderSupplier:
    """Keeps a queue of unpaid order ids topped up while the load runs.

    A fixed pre-allocation is the obvious alternative and it is wrong in one specific
    way: the number of payments a level performs is not knowable in advance (it depends
    on where throughput lands), so a fixed pool either runs dry - turning a benchmark
    into a 500-error generator - or is wildly oversized and its insert time pollutes the
    warmup. Topping up in the background keeps the queue shallow and the cost visible:
    every batch is logged with its duration.
    """

    def __init__(self, pool_users, initial, low_water=3000, batch=2000,
                 act_base=None, act_block=None):
        self.pool_users = pool_users
        self.act_base = act_base          # None -> the sweep's block
        self.act_block = act_block        # None -> SUPPLY_ACT_BLOCK
        self.low_water = low_water
        self.batch = batch
        self.q = queue.Queue()
        self.stop = threading.Event()
        self.batches = 0
        self.insert_seconds = 0.0
        # No pair index is kept here: it belongs to the activity block and lives in the
        # ledger table (see pair_cursor), so two suppliers that share a block cannot hand
        # out the same (user, activity) pair and a second run on the same fixture resumes
        # where the first one stopped.
        for pair in self._mint(initial):
            self.q.put(pair)
        self.thread = threading.Thread(target=self._run, daemon=True)

    def _mint(self, count):
        return alloc_orders(count, self.pool_users, self.act_base, self.act_block)

    def start(self):
        self.thread.start()

    def _run(self):
        while not self.stop.is_set():
            if self.q.qsize() < self.low_water:
                started = time.perf_counter()
                try:
                    pairs = self._mint(self.batch)
                except Exception as error:      # surfaced, never swallowed
                    print(f'ORDER_SUPPLY_FAILED {error}', flush=True)
                    self.stop.wait(5)
                    continue
                self.insert_seconds += time.perf_counter() - started
                self.batches += 1
                for pair in pairs:
                    self.q.put(pair)
            else:
                self.stop.wait(0.5)

    def take(self):
        try:
            return self.q.get(timeout=10)
        except queue.Empty:
            return None

    def halt(self):
        self.stop.set()


class MixedOrderSupplier:
    """One queue fed by two allocation streams: a hot one and a cold one.

    The mixed scenario asks what happens when most of the payment traffic lands on a
    handful of accounts while the rest is spread over a thousand. That cannot be expressed
    by one bijection - a bijection spreads users evenly by construction - so the orders are
    minted by two suppliers over two disjoint activity blocks and interleaved 4:1 on the
    way into the queue. Hot owners are users 1..hot_users, which are a subset of the pool,
    so the client's token map covers both streams.

    Four hot orders to one cold, not random: a random draw over a 5-element cycle produces
    long runs of the same kind, and a 2000-order run of pure hotspot at the wrong moment
    would look like a throughput collapse that is really just the mix.
    """

    def __init__(self, pool_users, hot_users, initial, hot_act_base, cold_act_base,
                 hot_every=5, act_block=None):
        self.pool_users = pool_users
        self.hot_users = hot_users
        self.hot_every = hot_every
        hot_initial = initial * (hot_every - 1) // hot_every
        self.hot = OrderSupplier(hot_users, hot_initial, act_base=hot_act_base,
                                 act_block=act_block)
        self.cold = OrderSupplier(pool_users, initial - hot_initial, act_base=cold_act_base,
                                  act_block=act_block)
        self.q = queue.Queue()
        self.stop = threading.Event()
        self.n = 0
        self.batches = 0
        self.insert_seconds = 0.0
        self.thread = threading.Thread(target=self._run, daemon=True)

    def start(self):
        self.hot.start()
        self.cold.start()
        self.thread.start()

    def _run(self):
        while not self.stop.is_set():
            while self.q.qsize() < 3000:
                source = self.hot if self.n % self.hot_every != self.hot_every - 1 else self.cold
                pair = source.take()
                if pair is None:
                    break
                self.q.put(pair)
                self.n += 1
            self.batches = self.hot.batches + self.cold.batches
            self.insert_seconds = self.hot.insert_seconds + self.cold.insert_seconds
            self.stop.wait(0.2)

    def take(self):
        try:
            return self.q.get(timeout=10)
        except queue.Empty:
            return None

    def halt(self):
        self.stop.set()
        self.hot.halt()
        self.cold.halt()


# ---------------------------------------------------------------------------
# Seckill activity supply
# ---------------------------------------------------------------------------
class SeckillSupply:
    """Hands out (activity, token) pairs for seckill, each pair exactly once.

    The first version handed out only an activity id and let each worker keep its own
    token. That is wrong in a way that is invisible until you look: the buyer set in the
    reservation script is keyed by (activity, user), so worker w could succeed at most
    once per activity and every later attempt came back "cannot order twice" - 1749
    requests, zero of them a measurement of the seckill path. The counter below is global
    so that consecutive requests walk users first and activities second, which uses every
    (activity, user) pair once and only creates a new activity when the current one is
    exhausted by the whole user pool.

    Activities are created through the admin API rather than inserted into MySQL: the
    publish step is what seeds the Redis stock key, and an activity that exists only in
    the database fails the reservation script with "stock not initialised" - a fixture
    mistake that would have been recorded as a 100% error rate on the endpoint.
    """

    def __init__(self, admin_token, users, initial_activities=4):
        self.admin_token = admin_token
        self.users = users
        self.pool = len(users)
        self.ids = []
        self.n = 0
        self.lock = threading.Lock()
        self.created = 0
        self.create_seconds = 0.0
        self._grow(initial_activities)

    def _grow(self, target):
        while len(self.ids) < target:
            started = time.perf_counter()
            body = t.request(PORT, '/activities', dict(
                packageId=1, title=f'压测秒杀 #{len(self.ids)}', priceCents=1250,
                stock=self.pool, beginEpoch=int(time.time()) - 60,
                endEpoch=int(time.time()) + 7200), token=self.admin_token, post=True)
            if not body.get('success'):
                raise RuntimeError(f'ACTIVITY_CREATE_FAILED {str(body)[:160]}')
            created = int(body['data'])
            # Publish is what writes the Redis stock key. Its result used to be discarded,
            # so an activity whose publish failed was still handed to the load and every
            # request against it came back "秒杀库存未初始化" (reservation code 3) - 1027
            # identical failures that looked like a defect in the seckill endpoint.
            published = t.request(PORT, f'/activities/{created}/publish',
                                  token=self.admin_token, post=True)
            if not published.get('success'):
                raise RuntimeError(f'ACTIVITY_PUBLISH_FAILED id={created} '
                                   f'{str(published)[:160]}')
            # The key is token:stock:v1:<id>, written by publish-token-activity.lua and
            # read by TokenTradeService. The first version of this check looked for
            # seckill:stock:<id> - the *legacy voucher* key from VoucherOrderServiceImpl -
            # and therefore refused to run against a perfectly healthy activity 540011.
            # Two reserve paths with two key families is exactly the kind of mistake the
            # check exists to catch, so the key is spelled out rather than assembled.
            stock_key = redis_cli('EXISTS', f'token:stock:v1:{created}').strip()
            if stock_key in ('', '0'):
                raise RuntimeError(f'ACTIVITY_STOCK_MISSING id={created} '
                                   f'key=token:stock:v1:{created}')
            self.ids.append(created)
            self.created += 1
            self.create_seconds += time.perf_counter() - started
        print(f'seckill activities: {len(self.ids)} available '
              f'({self.created} created, {self.create_seconds:.1f}s total)', flush=True)

    def next(self):
        with self.lock:
            n = self.n
            self.n += 1
            activity_index, user_index = divmod(n, self.pool)
            if activity_index >= len(self.ids):
                # Three at a time rather than one: every growth happens under this lock,
                # and growing one activity per exhaustion put a ~50ms stall on the seckill
                # path every time the pool ran dry - visible in P99 and attributable to
                # the fixture rather than the endpoint.
                self._grow(max(activity_index + 1, len(self.ids) + 3))
            return self.ids[activity_index], self.users[user_index][0]


# ---------------------------------------------------------------------------
# HTTP client
# ---------------------------------------------------------------------------
def http_call(conn, method, path, token=None, body=None, timeout=30):
    headers = {'Content-Type': 'application/json'}
    if token:
        headers['authorization'] = token
    payload = json.dumps(body) if body is not None else (b'' if method == 'POST' else None)
    conn.request(method, path, body=payload, headers=headers)
    response = conn.getresponse()
    raw = response.read()
    try:
        parsed = json.loads(raw) if raw else None
    except ValueError:
        parsed = None
    return response.status, parsed


def success_of(status, body):
    return status == 200 and bool(body and body.get('success'))


# ---------------------------------------------------------------------------
# Sampler: MySQL / Redis / RabbitMQ / JVM, one sample per SAMPLE_MS
# ---------------------------------------------------------------------------
MYSQL_STATUS = ('THREADS_RUNNING', 'THREADS_CONNECTED', 'INNODB_ROW_LOCK_WAITS',
                'INNODB_ROW_LOCK_TIME', 'QUESTIONS', 'ABORTED_CONNECTS')


class Sampler(threading.Thread):
    """Collects one sample per interval into ``self.samples``.

    Sampling is deliberately coarse (3s by default) and every probe is a single round
    trip. The previous round of this project learned that a measurement tool competing
    with the system under test reports its own contention: a 25ms polling loop once
    reported an 11-second latency for a cohort that had finished in 0.6s. Three seconds
    is long enough that the probes disappear into the noise and short enough to see a
    backlog build and drain.

    ``jstat -gc`` on Java 8 does not pause the JVM, so the JVM-side probe is free apart
    from process creation.
    """

    def __init__(self, pid):
        super().__init__(daemon=True)
        self.pid = pid
        self.stop_flag = threading.Event()
        self.samples = []
        self.started = None

    def run(self):
        self.started = time.time()
        base = None
        tick = 0
        while not self.stop_flag.is_set():
            sample = {'t': round(time.time() - self.started, 2)}
            try:
                # performance_schema, not information_schema.GLOBAL_STATUS: the latter is
                # removed in MySQL 8.0 and the probe fails silently, which is how the first
                # run produced a sampler with every MySQL field missing.
                rows = sql_root('SELECT VARIABLE_NAME,VARIABLE_VALUE FROM '
                                'performance_schema.global_status WHERE VARIABLE_NAME IN ('
                                + ','.join(f"'{n}'" for n in MYSQL_STATUS) + ')')
                # Upper-cased on both sides. performance_schema.global_status returns
                # VARIABLE_NAME as "Threads_running", the tuple above holds "THREADS_RUNNING",
                # and dict.get is case-sensitive: every MySQL column in this sweep came back
                # as a hard 0 while the query itself was fine. int(values.get(name, 0))
                # defaulting to 0 is what made the failure invisible instead of loud.
                values = {k.upper(): v for k, v in
                          (line.split('\t') for line in rows.splitlines() if line.strip())}
                for name in MYSQL_STATUS:
                    sample[name.lower()] = int(values.get(name.upper(), 0))
                if base is None:
                    base = dict(sample)
                # Row-lock waits are cumulative, so the interesting figure is the delta
                # accumulated during this interval, not the total since server start.
                sample['row_lock_waits_delta'] = sample['innodb_row_lock_waits'] - base['innodb_row_lock_waits']
                base['innodb_row_lock_waits'] = sample['innodb_row_lock_waits']
                sample['qps'] = round((sample['questions'] - base.get('questions_seen', 0))
                                      / (SAMPLE_MS / 1000.0), 1) if base.get('questions_seen') else None
                base['questions_seen'] = sample['questions']
            except Exception as error:
                sample['mysql_error'] = str(error)[:80]

            try:
                info = redis_cli('INFO', 'stats')
                clients = redis_cli('INFO', 'clients')
                sample['redis_ops'] = int(re.search(r'instantaneous_ops_per_sec:(-?\d+)', info).group(1))
                sample['redis_clients'] = int(re.search(r'connected_clients:(\d+)', clients).group(1))
                sample['redis_blocked'] = int(re.search(r'blocked_clients:(\d+)', clients).group(1))
            except Exception as error:
                sample['redis_error'] = str(error)[:80]

            consumers, ready, unacked = queue_stat(QUEUE_GRANT)
            sample['queue_consumers'] = consumers
            sample['queue_ready'] = ready
            sample['queue_unacked'] = unacked

            if self.pid:
                try:
                    out = subprocess.run([JSTAT, '-gc', self.pid], capture_output=True,
                                         text=True, timeout=15).stdout
                    parts = out.split('\n')[1].split()
                    # jstat -gc columns: S0C S1C S0U S1U EC EU OC OU MC MU CCSC CCSU
                    #                     YGC YGCT FGC FGCT GCT   (all KB / counts / s)
                    if len(parts) >= 16:
                        eu, ou = float(parts[5]), float(parts[7])          # EU, OU
                        ec, oc = float(parts[4]), float(parts[6])          # EC, OC
                        sample['heap_used_mb'] = round((eu + ou) / 1024, 1)
                        sample['heap_capacity_mb'] = round((ec + oc) / 1024, 1)
                        sample['young_gc'] = int(float(parts[12]))
                        sample['full_gc'] = int(float(parts[14]))
                        sample['gc_seconds'] = round((float(parts[13]) + float(parts[15])) / 1000, 2)
                except Exception as error:
                    sample['jstat_error'] = str(error)[:80]

            if tick % 5 == 0:
                try:
                    out = subprocess.run(['docker', 'stats', '--no-stream', '--format',
                                          '{{.Name}} {{.CPUPerc}} {{.MemUsage}}'],
                                         capture_output=True, text=True, timeout=60).stdout
                    sample['containers'] = out.strip().splitlines()
                except Exception:
                    pass
            tick += 1
            self.samples.append(sample)
            self.stop_flag.wait(SAMPLE_MS / 1000.0)

    def halt(self):
        self.stop_flag.set()

    def summary(self):
        def series(key):
            return [s[key] for s in self.samples if isinstance(s.get(key), (int, float))]
        out = {}
        for key in ('threads_running', 'threads_connected', 'row_lock_waits_delta', 'qps',
                    'redis_ops', 'redis_clients', 'redis_blocked', 'queue_ready',
                    'queue_unacked', 'heap_used_mb', 'gc_seconds', 'young_gc', 'full_gc'):
            values = series(key)
            if values:
                out[key] = {'max': max(values), 'avg': round(sum(values) / len(values), 1),
                            'last': values[-1], 'series': values}
        return out


# ---------------------------------------------------------------------------
# Mixed workload
# ---------------------------------------------------------------------------
class PaymentMeter:
    """Caps payment requests per second across all workers.

    Why a cap is not fudging the numbers. The payment endpoint merely appends an outbox
    row and answers; the quota arrives later, through a publisher and one consumer whose
    measured ceiling is ~117 grants/s. Without a cap, a level that offers 450 payments/s
    does not test the payment endpoint - it tests how fast a queue can grow, and
    "quota arrival latency" degenerates into "time since the request", climbing to
    14 seconds at a mere 20 clients (evidence 20261209-160120-bench-sweep). The percentile
    is then a function of the measurement window, not of the system.

    So the write rate becomes an independent variable held at PAY_RATE. The consumer's own
    ceiling is measured where it belongs: the backlog scenario (throughput) and the
    consumer-concurrency scenario (does adding consumers help). PAY_RATE=0 restores the
    uncapped behaviour, which is what the saturation demonstration uses.

    A worker that draws an empty budget substitutes another endpoint rather than sleeping:
    sleeping would idle a worker and quietly lower the concurrency under test, which is a
    worse distortion than the mix shifting slightly.
    """

    def __init__(self, rate):
        self.rate = max(0, int(rate))
        self.capacity = max(1.0, self.rate * 0.5)
        self.tokens = self.capacity
        self.last = time.time()
        self.lock = threading.Lock()
        self.granted = 0
        self.denied = 0

    def take(self):
        if not self.rate:
            self.granted += 1
            return True
        with self.lock:
            now = time.time()
            self.tokens = min(self.capacity, self.tokens + (now - self.last) * self.rate)
            self.last = now
            if self.tokens >= 1.0:
                self.tokens -= 1.0
                self.granted += 1
                return True
            self.denied += 1
            return False


class Load:
    """One measured run: N worker threads, a weighted mix, per-endpoint accounting.

    Each worker keeps one keep-alive connection and loops until the deadline. The mix is
    a list of (weight, name) and each worker walks its own rotated copy, so the aggregate
    share converges on the weights without every worker sending the same request at the
    same moment - which would have produced a lockstep that no real client exhibits.

    Requests are recorded as tuples, not dicts: a 100k-request run would spend noticeable
    memory and GC time on dicts, and this process has to stay out of the way of the one
    being measured.
    """

    MIX = [
        (20, 'mock-pay'),
        (20, 'order-list'),
        (18, 'account-list'),
        (15, 'account-transactions'),
        (12, 'order-detail'),
        (15, 'packages'),
    ]

    def __init__(self, users, supplier, seckill_supply, seckill_share):
        self.users = users
        self.supplier = supplier
        self.activities = seckill_supply
        # The supplier mints orders for users 1..pool_users and hands back the owner with
        # each id, so the client never re-derives it. What still has to hold is that every
        # one of those owners has a token: a short login leaves the queue full of orders
        # nobody can pay, and the first symptom is a wall of 404s rather than a login error.
        if len(users) != supplier.pool_users:
            raise RuntimeError(f'USER_POOL_SHORT wanted={supplier.pool_users} '
                               f'got={len(users)}')
        missing = [uid for _token, uid in users if uid > supplier.pool_users]
        if missing:
            raise RuntimeError(f'USER_ID_OUT_OF_RANGE {missing[:5]}')
        # uid -> token. Payments are issued with the *owner's* token, because the
        # settlement path locks the order by (id, user_id): a request authenticated as a
        # different user gets 404 "no such order", which the first run duly recorded as a
        # 98.9% error rate on the payment endpoint instead of as a client bug.
        self.tokens = {uid: token for token, uid in users}
        self.meter = PaymentMeter(PAY_RATE)
        self.mix = list(self.MIX)
        if seckill_share and seckill_supply:
            self.mix.append((seckill_share, 'seckill'))
        # A payment slot that the meter refuses is spent on a read instead, drawn with the
        # same weights as the reads themselves. Dropping it (idling) would move the
        # concurrency that the run claims to impose.
        self.alt_names = [n for _w, n in self.mix if n != 'mock-pay']
        self.alt_weights = [w for w, n in self.mix if n != 'mock-pay']
        self.records = []
        self.lock = threading.Lock()
        self.stop_at = None
        self.inflight = 0
        self.max_inflight = 0

    def _plan(self, worker):
        flat = []
        for weight, name in self.mix:
            flat.extend([name] * weight)
        offset = (worker * 7) % len(flat)
        return flat[offset:] + flat[:offset]

    def _one(self, conn, name, token, uid, seq):
        """Returns (status, body, ref); ref identifies the order for mock-pay, else None."""
        if name == 'packages':
            return http_call(conn, 'GET', '/packages?modelId=1', token) + (None,)
        if name == 'account-list':
            return http_call(conn, 'GET', '/account/list', token) + (None,)
        if name == 'account-transactions':
            return http_call(conn, 'GET', '/account/transactions?modelId=1&page=1&size=20',
                             token) + (None,)
        if name == 'order-list':
            return http_call(conn, 'GET', '/order/list?page=1&size=20', token) + (None,)
        if name == 'order-detail':
            # A seeded user owns orders uid, uid+1e5, ..., uid+9e5 - the ten history
            # orders spread over the whole fixture. Asking for someone else's id would
            # return 404 and be counted as an error of the endpoint under test.
            return http_call(conn, 'GET', f'/order/{uid + 100000 * (seq % 10)}', token) + (None,)
        if name == 'mock-pay':
            pair = self.supplier.take()
            if pair is None:
                return 0, {'success': False, 'error': 'ORDER_SUPPLY_EXHAUSTED'}, None
            order_id, owner = pair
            return http_call(conn, 'POST', f'/order/{order_id}/mock-pay',
                             self.tokens[owner]) + (order_id,)
        if name == 'seckill':
            activity, seckill_token = self.activities.next()
            return http_call(conn, 'POST', f'/activities/{activity}/seckill',
                             seckill_token) + (activity,)
        raise AssertionError(name)

    def _worker(self, worker):
        conn = http.client.HTTPConnection('127.0.0.1', PORT, timeout=60)
        plan = self._plan(worker)
        token, uid = self.users[worker % len(self.users)]
        # `step` advances by ONE per request. The first version advanced it by
        # len(plan) and indexed with step % len(plan), which is invariant - every worker
        # asked for the same endpoint forever. The smoke run looked like a mix only
        # because 20 workers happened to land on 20 different fixed indexes; the label
        # counts (packages 5363 vs order-detail 2638) were the tell.
        step = worker
        while time.time() < self.stop_at:
            name = plan[step % len(plan)]
            step += 1
            seq = step
            if name == 'mock-pay' and not self.meter.take():
                name = random.choices(self.alt_names, self.alt_weights, k=1)[0]
            ref = None
            started = time.perf_counter()
            try:
                status, body, ref = self._one(conn, name, token, uid, seq)
                if status == 0:
                    raise RuntimeError(body.get('error'))
                ok = success_of(status, body)
                detail = None if ok else str(body)[:100]
                event = (body.get('data') or {}).get('eventId') if (ok and name == 'mock-pay') else None
            except Exception as error:
                status, ok, event = None, False, None
                detail = error.__class__.__name__
                try:
                    conn.close()
                except Exception:
                    pass
                conn = http.client.HTTPConnection('127.0.0.1', PORT, timeout=60)
            finished = time.perf_counter()
            with self.lock:
                # (label, ms, wall, ok, status, eventId, detail, ref) - ref is the order id
                # for mock-pay, so correctness can be checked over an id range instead of a
                # 60000-element IN() list.
                self.records.append((name, (finished - started) * 1000.0, time.time(),
                                     ok, status, event, detail, ref))
        conn.close()

    def run(self, concurrency, seconds):
        """Runs for `seconds` and returns this run's records.

        Records are returned rather than kept on the instance: the sweep, the soak and the
        multi-user scenario all slice by timestamp, and a shared list made it too easy to
        count a previous run's requests in the current one.
        """
        self.records = []
        self.stop_at = time.time() + seconds
        threads = [threading.Thread(target=self._worker, args=(i,), daemon=True)
                   for i in range(concurrency)]
        # The load generator can be its own bottleneck: 1000 Python threads behind one GIL
        # can saturate the client before the server notices. Recording the client's own CPU
        # time makes that visible - if it approaches 100% of a core the level measured the
        # client, and the report has to say so rather than attribute a plateau to the server.
        self.cpu_seconds = None
        cpu_before = time.process_time()
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        self.cpu_seconds = round(time.process_time() - cpu_before, 2)
        return self.records


# ---------------------------------------------------------------------------
# Result assembly
# ---------------------------------------------------------------------------
def endpoint_stats(records):
    out = {}
    for name, ms, _wall, ok, status, _event, _detail, _ref in records:
        cell = out.setdefault(name, {'count': 0, 'ok': 0, 'ms': [], 'errors': {}})
        cell['count'] += 1
        if ok:
            cell['ok'] += 1
            cell['ms'].append(ms)
        else:
            key = str(status) if status else 'client'
            cell['errors'][key] = cell['errors'].get(key, 0) + 1
    result = {}
    for name, cell in out.items():
        result[name] = {
            'count': cell['count'],
            'success': cell['ok'],
            'errorRate': round((cell['count'] - cell['ok']) / max(1, cell['count']), 4),
            'errors': cell['errors'],
            'p50': percentile(cell['ms'], .50),
            'p95': percentile(cell['ms'], .95),
            'p99': percentile(cell['ms'], .99),
            'max': round(max(cell['ms']), 2) if cell['ms'] else 0.0,
        }
    return result


def log_offset():
    """Byte offset of the end of the app log, taken before a run starts.

    Byte offset rather than character offset because the log runs to hundreds of
    megabytes over a sweep and re-reading it per cell would put more I/O in the
    measurement window than the fixture generated. Seeking to a byte boundary can split a
    multi-byte character; the first fragment then simply fails the anchored timestamp
    regex and is discarded.
    """
    try:
        return log_path().stat().st_size
    except FileNotFoundError:
        return 0


def parse_log(offset=0):
    path = log_path()
    with path.open('rb') as handle:
        handle.seek(offset)
        text = handle.read().decode('utf-8', errors='replace')
    sent, granted, anomalies = {}, {}, 0
    for line in text.splitlines():
        if LEASE_LOST.search(line):
            anomalies += 1
        stamp = LOG_STAMP.match(line)
        if not stamp:
            continue
        when = datetime.strptime(stamp.group(1), '%Y-%m-%d %H:%M:%S.%f').timestamp()
        match = SENT_LINE.search(line)
        if match:
            sent.setdefault(match.group(1), when)
            continue
        match = GRANT_LINE.search(line)
        if match:
            granted.setdefault(match.group(1), when)
    return sent, granted, anomalies


def arrivals(records, granted):
    values, missing = [], 0
    for name, _ms, wall, ok, _status, event, _detail, _ref in records:
        if name != 'mock-pay' or not ok:
            continue
        when = granted.get(event)
        if when is None:
            missing += 1
            continue
        values.append(max(0.0, (when - wall) * 1000.0))
    return values, missing


def refresh_arrival(cell, records, offset):
    """Recomputes quota-arrival percentiles after the drain barrier has finished.

    `summarise` reads the log the moment the load stops, and that censors exactly the tail
    the arrival distribution exists to describe. A payment still queued at that instant is
    filed as "missing", not as a 30-second arrival, so a cell whose dispatch lagged reports
    count=0, missing=<all>, p50=0 - a total measurement failure that looks like clean data.

    That is not hypothetical: with 2358 leftover events from an aborted run ahead of it in
    the queue, the single-account cell drained for 41 s and arrived at p50=0 / missing=1901
    while its ledger, balance and grant counts were all exactly right. The latency was real
    and simply had not been written yet when the snapshot was taken.

    The barrier already waits for durability, so re-reading afterwards costs one file read
    and turns a censored sample into a complete one.
    """
    _sent, granted, _anomalies = parse_log(offset)
    values, missing = arrivals(records, granted)
    cell['arrival'] = {
        'count': len(values), 'missing': missing,
        'p50': percentile(values, .50), 'p95': percentile(values, .95),
        'p99': percentile(values, .99),
        'max': round(max(values), 2) if values else 0.0,
        'censoredBeforeBarrier': True,
    }
    return cell


def wait_drained(lo, hi, expected, timeout=240):
    """Waits until every order paid in [lo,hi] is durable, then reports how long it took.

    This is a barrier, not a measurement: the arrival numbers already describe the
    distribution, and this only ensures the correctness read-back is not run while the
    tail is still in flight. Without it a cell could report "3 orders never granted"
    that were simply still in the queue, which is the kind of finding that destroys trust
    in every other number in the same table.
    """
    started = time.time()
    while time.time() - started < timeout:
        granted = int(sql(f"SELECT COUNT(*) FROM token_grant WHERE order_id BETWEEN {lo} "
                          f"AND {hi} AND state='GRANTED'"))
        if granted >= expected:
            return round(time.time() - started, 2), granted
        time.sleep(1)
    return None, granted


def correctness_range(lo, hi, expected):
    """Reads the outcome back out of MySQL: the only place double-granting is visible.

    A latency table produced by a run that granted twice or lost an order looks exactly
    as plausible as a correct one, so this runs after every cell and its result is
    written next to the numbers rather than in a separate section.

    Ranges rather than an IN() list: unpaid orders are minted sequentially, so one cell's
    payments occupy a contiguous id interval, and a BETWEEN is a primary-key range read
    while a 60000-element IN() is a 700KB statement the parser has to chew through.
    """
    if expected == 0:
        return {}
    ledger = int(sql(f"SELECT COUNT(*) FROM token_transaction WHERE business_type="
                     f"'MOCK_ORDER_GRANT' AND business_id BETWEEN {lo} AND {hi}"))
    duplicates = int(sql(f"SELECT COUNT(*) FROM (SELECT business_id FROM token_transaction "
                         f"WHERE business_type='MOCK_ORDER_GRANT' AND business_id BETWEEN "
                         f"{lo} AND {hi} GROUP BY business_id HAVING COUNT(*)>1) x"))
    settled = int(sql(f"SELECT COUNT(*) FROM token_order WHERE id BETWEEN {lo} AND {hi} "
                      f"AND status='MOCK_SETTLED'"))
    grants = int(sql(f"SELECT COUNT(*) FROM token_grant WHERE order_id BETWEEN {lo} AND "
                     f"{hi} AND state='GRANTED'"))
    # FORCE INDEX is deliberate. Without it MySQL sees `state<>'SENT'` and picks a full
    # scan of 1e6 rows (EXPLAIN: type=ALL, rows=981535) instead of the range on
    # uq_aggregate_event, and under 500 concurrent writers that scan exceeded the probe
    # timeout and aborted the cell. The predicate that makes the range usable is the
    # constant aggregate_type, which is exactly what the unique key leads with.
    outbox_bad = int(sql_slow(
        f"SELECT COUNT(*) FROM token_outbox FORCE INDEX(uq_aggregate_event) "
        f"WHERE aggregate_type='TOKEN_ORDER' "
        f"AND aggregate_id BETWEEN {lo} AND {hi} AND state<>'SENT'"))
    return {'idRange': [lo, hi], 'attempted': expected, 'settled': settled,
            'ledgerRows': ledger, 'grantRows': grants, 'duplicateGrants': duplicates,
            'outboxNotSent': outbox_bad}


def reconcile():
    """Whole-database reconciliation, run once at the end of every scenario.

    Three independent statements, not one: account vs ledger, ledger vs grant, and
    orders that are paid but not delivered. The third is the only one that can be
    non-zero while a run is still draining, so it is reported rather than asserted.
    """
    gap = int(sql("SELECT COUNT(*) FROM token_account a JOIN (SELECT user_id,model_id,"
                  "SUM(delta) g FROM token_transaction GROUP BY user_id,model_id) t "
                  "ON t.user_id=a.user_id AND t.model_id=a.model_id WHERE a.balance<>t.g"))
    dup = int(sql("SELECT COUNT(*) FROM (SELECT business_type,business_id FROM "
                  "token_transaction GROUP BY business_type,business_id "
                  "HAVING COUNT(*)>1) x"))
    granted_without_ledger = int(sql(
        "SELECT COUNT(*) FROM token_grant g LEFT JOIN token_transaction t "
        "ON t.business_type='MOCK_ORDER_GRANT' AND t.business_id=g.order_id "
        "WHERE g.state='GRANTED' AND t.business_id IS NULL"))
    paid_not_granted = int(sql(
        "SELECT COUNT(*) FROM token_order o LEFT JOIN token_grant g ON g.order_id=o.id "
        "WHERE o.status IN ('PAID','MOCK_SETTLED') AND (g.order_id IS NULL OR g.state<>'GRANTED')"))
    pending = int(sql("SELECT COUNT(*) FROM token_outbox WHERE state<>'SENT'"))
    return {'balanceVsLedgerGap': gap, 'duplicateLedgerRows': dup,
            'grantedWithoutLedger': granted_without_ledger,
            'paidNotGranted': paid_not_granted, 'outboxNotSent': pending}


def write(name, payload):
    path = t.OUT / name
    path.write_text(json.dumps(payload, indent=2, ensure_ascii=False), encoding='utf-8')
    print(f'   wrote {path}', flush=True)
    return path


# ---------------------------------------------------------------------------
# Scenario: graded concurrency sweep
# ---------------------------------------------------------------------------
def scenario_sweep():
    users = login_many(USERS_POOL)
    admin_token, _ = t.login(999, PORT)
    supplier = OrderSupplier(pool_users=USERS_POOL, initial=max(5000, min(60000, 40000)))
    supplier.start()
    activities = SeckillSupply(admin_token, users,
                               initial_activities=max(4, 20000 // USERS_POOL)) \
        if SECKILL_SHARE else None
    load = Load(users, supplier, activities, SECKILL_SHARE)

    cells = []
    # One discarded pass before the first measured cell. Without it the lowest level is
    # measured against a cold JVM and an unopened connection pool: in the first formal run
    # 50 concurrency returned 1419 QPS on run 1 and 2066 on run 2, a 45% spread that has
    # nothing to do with concurrency and everything to do with JIT compilation. The prime
    # costs one warmup window and is never recorded in a cell.
    prime_concurrency = int(os.environ.get('PRIME', str(min(LEVELS) if LEVELS else 0)))
    if prime_concurrency:
        print(f'\n== priming at {prime_concurrency} concurrency ({WARMUP}s, discarded)',
              flush=True)
        load.run(prime_concurrency, WARMUP)
    for level in LEVELS:
        for run in range(1, RUNS + 1):
            print(f'\n== sweep concurrency={level} run={run}/{RUNS} '
                  f'(warmup {WARMUP}s, measure {MEASURE}s)', flush=True)
            sampler = Sampler(jvm_pid())
            sampler.start()
            offset = log_offset()
            # Warmup and measurement are one continuous stream; the window boundary is a
            # timestamp, not a restart. Restarting would throw away the JIT and pool
            # state that the measured window is supposed to include, and would make the
            # first seconds of "measure" look nothing like a long-running deployment.
            records = load.run(level, WARMUP + MEASURE)
            cutoff = load.stop_at - MEASURE
            measured = [r for r in records if r[2] >= cutoff]
            sampler.halt()
            sampler.join(timeout=30)
            paid_ids = [r[7] for r in measured if r[0] == 'mock-pay' and r[3] and r[7]]
            # Drain BEFORE summarise, not after. parse_log is what pairs a payment with its
            # GRANT_APPLIED line, and the first version summarised first: at 20 concurrency
            # the grant pipeline was ~13s behind, so 1816 of 2520 payments were reported as
            # "no arrival found" - which reads as data loss when it is only tail latency
            # still sitting in the queue. Correctness was never affected (the ledger read
            # back is separate), but the arrival percentiles were computed over a censored
            # sample, i.e. biased low.
            drain_seconds, correctness = None, {}
            if paid_ids:
                lo, hi = min(paid_ids), max(paid_ids)
                drain_seconds, _ = wait_drained(lo, hi, len(paid_ids))
                correctness = correctness_range(lo, hi, len(paid_ids))
            cell = summarise(level, run, measured, sampler, supplier, offset, correctness,
                             load.meter,
                             round(100.0 * (load.cpu_seconds or 0) / (WARMUP + MEASURE), 1))
            cell['drainBarrierSeconds'] = drain_seconds
            cells.append(cell)
            write(f'sweep-{level}-{run}.json', cell)
            print(f"   qps={cell['qps']} err={cell['errorRate']*100:.2f}% "
                  f"payP50={cell['endpoints'].get('mock-pay',{}).get('p50')}ms "
                  f"arrP50={cell['arrival']['p50']}ms -> "
                  f"{cell['correctness'].get('duplicateGrants')} dup, "
                  f"{cell['correctness'].get('outboxNotSent')} unpublished", flush=True)
    supplier.halt()
    payload = {'scenario': 'sweep', 'scriptRev': SCRIPT_REV, 'schema': BENCH_DB, 'levels': LEVELS, 'runs': RUNS,
               'warmupSeconds': WARMUP, 'measureSeconds': MEASURE,
               'usersPool': USERS_POOL, 'consumers': CONSUMERS,
               'seckillShare': SECKILL_SHARE, 'mix': Load.MIX,
               'cells': cells, 'reconcile': reconcile()}
    write('sweep-all.json', payload)
    console_sweep(cells)
    return payload


def summarise(level, run, records, sampler, supplier, offset=0, correctness=None, meter=None,
              client_cpu=None):
    stats = endpoint_stats(records)
    total = len(records)
    ok = sum(1 for r in records if r[3])
    span = MEASURE
    sent, granted, anomalies = parse_log(offset)
    arrival_values, missing = arrivals(records, granted)
    paid_ok = sum(1 for r in records if r[0] == 'mock-pay' and r[3])
    return {
        'concurrency': level, 'run': run,
        'warmupSeconds': WARMUP, 'measureSeconds': MEASURE,
        'requests': total, 'success': ok, 'errors': total - ok,
        'errorRate': round((total - ok) / max(1, total), 4),
        'errorSamples': sorted({r[6] for r in records if not r[3] and r[6]})[:8],
        'qps': round(total / span, 1), 'successQps': round(ok / span, 1),
        'endpoints': stats,
        'arrival': {'count': len(arrival_values), 'missing': missing,
                    'p50': percentile(arrival_values, .50),
                    'p95': percentile(arrival_values, .95),
                    'p99': percentile(arrival_values, .99),
                    'max': round(max(arrival_values), 2) if arrival_values else 0.0},
        'payments': paid_ok, 'jvmMem': JVM_MEM,
        'paymentMeter': ({'ratePerSecond': PAY_RATE, 'granted': meter.granted,
                          'denied': meter.denied} if meter else {'ratePerSecond': PAY_RATE}),
        'clientCpuPercent': client_cpu,
        'outboxSent': len(sent), 'outboxAnomalies': anomalies,
        'supplyBatches': supplier.batches,
        'supplyInsertSeconds': round(supplier.insert_seconds, 2),
        'correctness': correctness or {},
        'sampler': {k: {kk: vv for kk, vv in v.items() if kk != 'series'}
                    for k, v in sampler.summary().items()},
        'samplerSeries': {k: v['series'] for k, v in sampler.summary().items()},
    }


def console_sweep(cells):
    print('\n=== sweep summary ' + '=' * 60)
    head = ('conc run    qps  err%  arrP50 arrP95 arrP99  '
            'payP50 payP95 payP99  listP50 acctP50  cliCPU  pays  queue')
    print(head)
    for c in cells:
        e = c['endpoints']
        def g(name, key):
            return e.get(name, {}).get(key, 0)
        queue = (c.get('sampler', {}).get('queue_ready') or {}).get('max', 0)
        print(f"{c['concurrency']:>4} {c['run']:>3} {c['qps']:>6} "
              f"{c['errorRate']*100:>5.2f} {c['arrival']['p50']:>7} {c['arrival']['p95']:>7} "
              f"{c['arrival']['p99']:>7}  {g('mock-pay','p50'):>6} {g('mock-pay','p95'):>6} "
              f"{g('mock-pay','p99'):>6}  {g('order-list','p50'):>7} {g('account-list','p50'):>7} "
              f"{c.get('clientCpuPercent'):>7} {c.get('payments'):>5} {queue:>6}")


# ---------------------------------------------------------------------------
# Scenario: multi-user vs hotspot
# ---------------------------------------------------------------------------
def scenario_users():
    """Same client, same mix, one variable: how many distinct accounts are written to.

    This is the experiment the V0.7.2 report could not run honestly. There, four
    consumers made a single-user cohort *slower* because every grant transaction ended
    up waiting on one row of token_account. Here the pool size and the consumer count are
    varied independently against the same 1e6-row history, so the answer to "does
    consumer concurrency help" is a measurement rather than an inference from lock
    theory.
    """
    cells = []
    pools = [int(x) for x in os.environ.get('POOLS', '1,100,1000').split(',')]
    # The activity block is keyed by pool size, NOT by position in the list.
    #
    # Position looked equivalent and is not: the pair index is only meaningful together
    # with the pool it was computed for, because user=(x MOD pool)+1 and act=base+(x DIV
    # pool). Block 100011 used by pool=1 means (user 1, 100011+k); the same block used by
    # pool=100 means (user 1..100, 100011+k). Running the matrix once as POOLS=1,100,...
    # and then again as a single-pool debugging run therefore collided on
    # uq_user_activity and lost every row - the second run asking a block for pairs that
    # the first had already given to a different owner set. Keying by size makes a block
    # and its bijection inseparable, so any invocation order is safe.
    POOL_SLOT = {1: 0, 100: 1, 1000: 2, -1: 3}
    for index, pool in enumerate(pools):
        mix = pool < 0                      # POOLS=-1 means "1000 accounts, 10 of them hot"
        slot = POOL_SLOT.get(pool, 4 + index)
        accounts = 1000 if mix else pool
        users = login_many(accounts)
        # One activity block per pool, and every pool counts its pairs from zero. Sharing a
        # block or a sequence would collide: with pool=1 every order takes its own activity
        # 1011+k for user 1, and the pool=1000 cell would then want (user 1, 1011+12) again
        # as soon as its pair index reached 12000.
        if mix:
            supplier = MixedOrderSupplier(
                accounts, int(os.environ.get('HOT_USERS', '10')),
                max(10000, min(60000, accounts * 20)),
                hot_act_base=USERS_ACT_BASE + slot * USERS_ACT_BLOCK,
                cold_act_base=USERS_ACT_BASE + (slot + 1) * USERS_ACT_BLOCK,
                act_block=USERS_ACT_BLOCK)
        else:
            # pool, not pool_users: this is the one scenario where the number of
            # accounts being written to IS the independent variable, so the supplier must
            # mint orders for exactly that many owners.
            supplier = OrderSupplier(pool, max(10000, min(60000, pool * 200)),
                                     act_base=USERS_ACT_BASE + slot * USERS_ACT_BLOCK,
                                     act_block=USERS_ACT_BLOCK)
        supplier.start()
        load = Load(users, supplier, None, 0)
        level = int(os.environ.get('USERS_LEVEL', '200'))
        print(f'\n== users pool={pool} concurrency={level} consumers={CONSUMERS}', flush=True)
        sampler = Sampler(jvm_pid())
        sampler.start()
        offset = log_offset()
        records = load.run(level, WARMUP + MEASURE)
        measured = [r for r in records if r[2] >= load.stop_at - MEASURE]
        sampler.halt()
        sampler.join(timeout=30)
        cell = summarise(level, 1, measured, sampler, supplier, offset, None, load.meter,
                         round(100.0 * (load.cpu_seconds or 0) / (WARMUP + MEASURE), 1))
        paid_ids = [r[7] for r in measured if r[0] == 'mock-pay' and r[3] and r[7]]
        if paid_ids:
            lo, hi = min(paid_ids), max(paid_ids)
            cell['drainBarrierSeconds'], _ = wait_drained(lo, hi, len(paid_ids))
            cell['correctness'] = correctness_range(lo, hi, len(paid_ids))
            refresh_arrival(cell, measured, offset)
        cell['poolSize'] = 'mix' if mix else pool
        cell['consumers'] = CONSUMERS
        # Lock waits are the point of this scenario, so they are lifted out of the
        # sampler summary where they would otherwise be one field among fifteen.
        series = [s['row_lock_waits_delta'] for s in sampler.samples
                  if isinstance(s.get('row_lock_waits_delta'), int)]
        cell['rowLockWaits'] = {'total': sum(series), 'maxPerSample': max(series) if series else 0}
        cells.append(cell)
        write(f"users-pool{'mix' if mix else pool}-c{CONSUMERS}.json", cell)
        supplier.halt()
    payload = {'scenario': 'users', 'scriptRev': SCRIPT_REV, 'schema': BENCH_DB, 'consumers': CONSUMERS,
               'concurrency': int(os.environ.get('USERS_LEVEL', '200')),
               'warmupSeconds': WARMUP, 'measureSeconds': MEASURE,
               'cells': cells, 'reconcile': reconcile()}
    write(f'users-c{CONSUMERS}.json', payload)
    print('\n=== users summary ' + '=' * 60)
    print('pool  qps  err%  payP50 payP95 payP99  arrP50 arrP95  lockWaits  grants/s')
    for c in cells:
        e = c['endpoints']
        grants = c['arrival']['count'] / max(1, MEASURE)
        print(f"{c['poolSize']:>4} {c['qps']:>5} {c['errorRate']*100:>5.2f} "
              f"{e.get('mock-pay',{}).get('p50',0):>6} {e.get('mock-pay',{}).get('p95',0):>6} "
              f"{e.get('mock-pay',{}).get('p99',0):>6}  {c['arrival']['p50']:>6} "
              f"{c['arrival']['p95']:>6}  {c['rowLockWaits']['total']:>9}  {grants:>7.1f}")
    return payload


# ---------------------------------------------------------------------------
# Scenario: backlog and broker outage
# ---------------------------------------------------------------------------
def scenario_backlog():
    """Builds a backlog of events that are PAID but not yet published, then drains it.

    How the backlog is built, and why not by paying N orders
    --------------------------------------------------------
    Paying 50000 orders with the broker down would take ~6 minutes of HTTP traffic before
    the experiment even starts, and with max-attempts=10 the dispatcher would archive the
    oldest rows as FAILED while the newest were still arriving - so the "backlog" would
    silently become a mixture of PENDING and FAILED and the drain time would describe
    neither. The backlog is therefore constructed directly in the state the outbox exists
    to recover from: order PAID, outbox row PENDING with attempts=0. Everything the
    experiment then measures - publish, confirm, consume, grant, ledger, balance - is
    real work done by the running system.

    The backlog is inserted *before the process starts*, so "the system came up with N
    events waiting" is literally what happened rather than an approximation of it. That
    makes the measurement independent of insert speed, which for 50000 rows is several
    seconds during which a running dispatcher would already have drained part of it.

    Two modes:
      drain   broker up, backlog inserted, process started, drain measured
      outage  broker stopped, backlog inserted, process started, broker restored after
              OUTAGE_SECONDS, drain measured. The dispatcher's retry backoff runs for
              real here, so this is the recovery path and not the happy path.
    """
    sizes = [int(x) for x in os.environ.get('BACKLOG', '1000,10000,50000').split(',')]
    mode = os.environ.get('BACKLOG_MODE', 'drain')
    pool = int(os.environ.get('BACKLOG_USERS', '1000'))
    outage_seconds = int(os.environ.get('OUTAGE_SECONDS', '30'))
    cells = []
    for size in sizes:
        print(f'\n== backlog size={size} mode={mode} users={pool}', flush=True)
        stop_app()
        ids = [oid for oid, _owner in alloc_orders(size, pool)]
        mysql(f"UPDATE token_order SET status='PAID', paid_at=NOW() WHERE id BETWEEN "
              f"{ids[0]} AND {ids[-1]}")
        # The consumer refuses a grant request it cannot tie to a payment: QuotaGrantService
        # reads token_mock_payment to prove the request is not forged, and answers
        # PAYMENT_NOT_RECORDED (dead-lettered, never retried) when the row is absent. The
        # first version of this function skipped the row and the whole backlog died that
        # way - 1800 GRANT_UNRECOVERABLE lines, zero ledger rows. That was a fixture
        # defect, not a product one, so the fixture now writes what the real pay path
        # writes: order PAID, payment recorded, then the outbox event.
        mysql(f"INSERT INTO token_mock_payment(order_id,amount_cents) "
              f"SELECT id,amount_cents FROM token_order WHERE id BETWEEN {ids[0]} AND {ids[-1]} "
              f"ON DUPLICATE KEY UPDATE order_id=order_id")
        if mode == 'outage':
            broker('stop')
        started = time.time()
        # The payload reproduces QuotaGrantEvent exactly, because the consumer parses it:
        # a placeholder body would make the backlog drain fail for the wrong reason and
        # the failure would be reported as a product defect.
        payload_sql = (
            "INSERT INTO token_outbox(event_id,aggregate_type,aggregate_id,event_type,"
            "payload,state,attempts,next_attempt_at) "
            "SELECT CONCAT(LPAD(HEX(o.id),8,'0'),'-0000-4000-8000-000000000000'),"
            "'TOKEN_ORDER',o.id,'QUOTA_GRANT_REQUESTED',"
            "CONCAT('{\"eventId\":\"',LPAD(HEX(o.id),8,'0'),"
            "'-0000-4000-8000-000000000000\",\"orderId\":',o.id,"
            "',\"userId\":',o.user_id,',\"modelId\":1,\"tokenCount\":',o.token_count,"
            "',\"amountCents\":',o.amount_cents,',\"occurredAt\":',"
            "UNIX_TIMESTAMP()*1000,'}'),"
            "'PENDING',0,NOW() FROM token_order o WHERE o.id BETWEEN %d AND %d"
        ) % (ids[0], ids[-1])
        mysql(payload_sql)
        inserted = time.time()
        print(f"   backlog inserted in {inserted - started:.1f}s; starting the app", flush=True)
        start_app(wait_consumers=(mode != 'outage'))
        app_up = time.time()
        if mode == 'outage':
            time.sleep(outage_seconds)
            broker('start')
            print(f"   broker restored after {time.time() - app_up:.0f}s", flush=True)
        drained, curve = drain_watch(ids, timeout=int(os.environ.get('DRAIN_TIMEOUT', '900')))
        cell = {
            'size': size, 'mode': mode, 'usersPool': pool,
            'insertSeconds': round(inserted - started, 2),
            'appStartSeconds': round(app_up - inserted, 2),
            'outageSeconds': outage_seconds if mode == 'outage' else 0,
            'drainSeconds': curve['grantedSeconds'],
            'publishSeconds': curve['publishedSeconds'],
            'ratePerSecond': round(size / curve['grantedSeconds'], 1)
                             if curve['grantedSeconds'] else None,
            'publishRatePerSecond': round(size / curve['publishedSeconds'], 1)
                                    if curve['publishedSeconds'] else None,
            'curve': curve,
            'correctness': correctness_range(ids[0], ids[-1], size),
            'reconcile': reconcile(),
            'consumerConcurrency': CONSUMERS, 'jvmMem': JVM_MEM,
            'prefetch': os.environ.get('PREFETCH', '8'),
            'pollMs': 1000,
        }
        cells.append(cell)
        write(f'backlog-{size}-{mode}.json', cell)
        print(f"   published in {cell['publishSeconds']}s, granted in "
              f"{cell['drainSeconds']}s ({cell['ratePerSecond']} events/s)", flush=True)
    payload = {'scenario': 'backlog', 'scriptRev': SCRIPT_REV, 'schema': BENCH_DB, 'mode': mode,
               'sizes': sizes, 'usersPool': pool, 'cells': cells}
    write(f'backlog-{mode}-all.json', payload)
    return payload


def drain_watch(ids, timeout=900):
    """Waits until every order in the range is granted, sampling the two halves separately.

    "The outbox is empty" and "the quota was delivered" are different claims: a row is
    moved to SENT by the publisher, but the balance only changes once the consumer's
    transaction commits. Measuring only the first would report a drain time for work the
    customer has not received. Both are sampled here, at 1s intervals, so the gap between
    them is visible rather than inferred.
    """
    lo, hi = ids[0], ids[-1]
    total = len(ids)
    curve = []
    started = time.time()
    published = None
    granted = None
    while time.time() - started < timeout:
        pending = int(sql_slow(
            f"SELECT COUNT(*) FROM token_outbox FORCE INDEX(uq_aggregate_event) "
            f"WHERE aggregate_type='TOKEN_ORDER' "
            f"AND aggregate_id BETWEEN {lo} AND {hi} AND state<>'SENT'"))
        # total - COUNT(GRANTED), NOT COUNT(state<>'GRANTED'). The consumer inserts the
        # token_grant row as PENDING before it does the work, but for the first moments of
        # a drain no row exists at all - and COUNT() never counts absent rows, so the
        # second form reported "0 outstanding" for work nobody had touched. The published
        # curve then ran ahead of the granted curve in the wrong direction (1355 granted
        # against 1150 published, which is impossible) and the run never terminated.
        done = int(sql(f"SELECT COUNT(*) FROM token_grant WHERE order_id BETWEEN {lo} "
                       f"AND {hi} AND state='GRANTED'"))
        not_granted = max(0, total - done)
        elapsed = round(time.time() - started, 2)
        curve.append({'t': elapsed, 'unpublished': pending, 'ungranted': not_granted,
                      'granted': done})
        if published is None and pending == 0:
            published = elapsed
        if not_granted == 0:
            granted = elapsed
            break
        time.sleep(1)
    if curve:
        # Thinned to ~60 points so the JSON stays readable; the shape is what matters and
        # the true milestones (published / granted) are kept exactly.
        step = max(1, len(curve) // 60)
        curve = curve[::step] + ([curve[-1]] if len(curve) % step else [])
    published = published if published is not None else None
    return granted, {'publishedSeconds': published, 'grantedSeconds': granted,
                     'samples': curve}


# ---------------------------------------------------------------------------
# Scenario: soak
# ---------------------------------------------------------------------------
SOAK_ACT_BASE = int(os.environ.get('SOAK_ACT_BASE',
                                   str(USERS_ACT_BASE + 6 * USERS_ACT_BLOCK)))
POOL_SATURATION = re.compile(
    r'Connection is not available|Unable to acquire JDBC Connection|'
    r'HikariPool-\d+ - Connection is not available')


def pool_saturation_count(offset):
    """Counts HikariCP acquisition failures in the log written since `offset`.

    There is no ``/actuator/metrics`` on this JVM (the GC log exists for the same
    reason), so the pool cannot be sampled directly. Hikari logs one WARN per failed
    acquisition after its 30s timeout, which is exactly the event the soak has to be able
    to report: silence here is evidence the pool never ran dry, and a count is evidence it
    did. An empty pool is not inferable from latency alone - a request waiting 30s on a
    connection and a request waiting 30s on a lock look identical from the client side.
    """
    try:
        with log_path().open('rb') as handle:
            handle.seek(offset)
            text = handle.read().decode('utf-8', errors='replace')
    except FileNotFoundError:
        return 0
    return sum(1 for line in text.splitlines() if POOL_SATURATION.search(line))


def log_marker_lines():
    """All CACHE_DEGRADE / CACHE_FETCH_TIMEOUT lines currently in the app log.

    Counted by difference (call before and after a burst) rather than by timestamp or byte
    offset. Both of those failed on this host: the offset went stale on log rollover, and
    timestamp matching silently returned nothing. A difference of two full-file scans
    cannot be wrong about "how many appeared during this cell", which is the only question
    being asked. The file is a few hundred KB for these scenarios, so the cost is noise.
    """
    try:
        lines = log_path().read_text(errors='replace').splitlines()
    except FileNotFoundError:
        return [], []
    return ([line for line in lines if 'CACHE_DEGRADE ' in line],
            [line for line in lines if 'CACHE_FETCH_TIMEOUT' in line])


def log_hits_in_window(start_ts, end_ts, pattern):
    """Lines matching `pattern` whose log timestamp falls inside [start_ts, end_ts].

    Time-window filtering instead of a byte offset. The offset approach silently returned
    nothing twice - once because the log rolled over under a burst of Hikari warnings, and
    once because the file had not been flushed at the moment of the read. Both failures
    look identical from the caller's side: "no events", when the events are right there.
    The window costs a full file read (a few MB), which is inside the measurement's noise.
    """
    try:
        text = log_path().read_text(errors='replace')
    except FileNotFoundError:
        return 0, []
    # [0-9] instead of \d: this exact regex has failed to match twice in this project
    # after passing through layers that eat backslash escapes, and a silent "no match"
    # here means "no events in the window", which is indistinguishable from a real zero.
    stamp_re = re.compile(r'^([0-9]{4}-[0-9]{2}-[0-9]{2} [0-9]{2}:[0-9]{2}:[0-9]{2})')
    hits = []
    for line in text.splitlines():
        stamp = stamp_re.match(line)
        if not stamp:
            continue
        try:
            ts = datetime.strptime(stamp.group(1), '%Y-%m-%d %H:%M:%S').timestamp()
        except ValueError:
            continue
        if start_ts - 2 <= ts <= end_ts + 3 and re.search(pattern, line):
            hits.append(line)
    return len(hits), hits


def read_log_since(offset):
    """Returns (text, new_offset) for one incremental read of the app log.

    The soak consumes the log once per window and advances the cursor, unlike the sweep
    which re-reads from a fixed offset for a single 240s cell. Re-reading from the start
    every window would be quadratic: 40 windows against a 50MB log is 2GB of I/O spent
    inside the measurement window, which is the same measurement-tool-contaminates-the-
    result failure this file has already been bitten by twice.
    """
    try:
        size = log_path().stat().st_size
        # Rollover guard: a fault burst can push the log past its size limit and start a
        # new file, which makes the saved offset point past the end. Seeking there returns
        # an empty string, and the caller reads that as "no CACHE_FETCH_TIMEOUT lines" -
        # a silent zero in exactly the cell that needed the evidence. Reading from the
        # start is the honest fallback: it may re-read lines, but it never reports none.
        if size < offset:
            offset = 0
        with log_path().open('rb') as handle:
            handle.seek(offset)
            text = handle.read().decode('utf-8', errors='replace')
    except FileNotFoundError:
        return '', offset
    return text, size


def parse_granted(text):
    """Extracts event -> grant timestamp plus lease anomalies from a log fragment."""
    granted, anomalies = {}, 0
    for line in text.splitlines():
        if LEASE_LOST.search(line):
            anomalies += 1
        stamp = LOG_STAMP.match(line)
        if not stamp:
            continue
        match = GRANT_LINE.search(line)
        if match:
            granted.setdefault(
                match.group(1),
                datetime.strptime(stamp.group(1), '%Y-%m-%d %H:%M:%S.%f').timestamp())
    return granted, anomalies


def scenario_soak():
    """Holds one load level for 30-60 minutes and asks whether the plateau holds.

    A sweep answers "what is the ceiling" with three-minute snapshots. It cannot answer
    "does the ceiling move", and the interesting failure modes of this system are all
    slow ones: a queue that grows by 0.3% per minute is invisible in a 180s window and
    fatal after forty, GC that promotes one more tenured generation per hour looks like a
    flat heap at first, and a JDBC pool leaks one connection per timeout only until it
    does not. So this scenario runs one level for a long time and reports every window
    rather than one aggregate, because the aggregate is precisely what hides the trend.

    Two design choices worth naming:

    *Per-window drain barrier.* Each window ends with the same barrier the sweep uses, so
    the arrival percentiles describe committed work instead of "still queued". Without it
    window N would report a tail that window N+1 eventually resolves, and the P99 would
    drift with the window boundary rather than with the system.

    *Incremental log cursor.* The grant timestamps are read once per window and the read
    position advances; see read_log_since().
    """
    minutes = int(os.environ.get('SOAK_MINUTES', '40'))
    level = int(os.environ.get('SOAK_LEVEL', '100'))
    pool = int(os.environ.get('SOAK_POOL', str(USERS_POOL)))
    window = int(os.environ.get('SOAK_WINDOW', '60'))

    users = login_many(pool)
    # Own activity block: a soak mints far more (user, activity) pairs than a 3-minute
    # cell, and sharing a block with the users scenario would make the second run collide
    # on uq_user_activity and quietly receive fewer orders than it asked for.
    supplier = OrderSupplier(pool, max(20000, min(60000, pool * 60)), act_base=SOAK_ACT_BASE)
    supplier.start()
    activities = SeckillSupply(t.login(999, PORT)[0], users,
                               initial_activities=max(4, 20000 // max(1, pool))) \
        if SECKILL_SHARE else None
    load = Load(users, supplier, activities, SECKILL_SHARE)
    sampler = Sampler(jvm_pid())
    sampler.start()
    cursor = log_offset()
    print(f'\n== soak {minutes} min at concurrency={level} pool={pool} '
          f'window={window}s consumers={CONSUMERS}', flush=True)

    phases, all_paid = [], []
    started = time.time()
    while time.time() - started < minutes * 60:
        index = len(phases)
        phase_start = time.time()
        records = load.run(level, window)
        # Timed here and not later: the drain barrier below can take a few seconds, and
        # charging that to the window would understate QPS by 5-10% on exactly the windows
        # whose throughput the soak is supposed to compare.
        phase_end = time.time()
        measured = [r for r in records if r[2] >= load.stop_at - window]
        elapsed = max(1.0, phase_end - phase_start)
        stats = endpoint_stats(measured)
        ok = sum(1 for r in measured if r[3])
        paid = [r[7] for r in measured if r[0] == 'mock-pay' and r[3] and r[7]]
        all_paid.extend(paid)

        barrier, correctness = None, {}
        if paid:
            lo, hi = min(paid), max(paid)
            barrier, _rows = wait_drained(lo, hi, len(paid), timeout=300)
            correctness = correctness_range(lo, hi, len(paid))

        text, cursor = read_log_since(cursor)
        granted, anomalies = parse_granted(text)
        arrival_values, missing = arrivals(measured, granted)
        pool_failures = sum(1 for line in text.splitlines() if POOL_SATURATION.search(line))

        # Sampler samples carry their own clock (seconds since the sampler started), so
        # the window is sliced in sampler time rather than wall time.
        base_t = sampler.started or phase_start
        t0, t1 = phase_start - base_t, phase_end - base_t
        chunk = [s for s in sampler.samples if t0 <= s['t'] <= t1]

        def col(name):
            return [s[name] for s in chunk if isinstance(s.get(name), (int, float))]

        heap, gc, queue = col('heap_used_mb'), col('full_gc'), col('queue_ready')
        locks, conns = col('row_lock_waits_delta'), col('threads_connected')
        phase = {
            'window': f'{index * window // 60:02d}-{(index + 1) * window // 60:02d} min',
            'secondOfRun': round(phase_start - started, 1),
            'seconds': round(elapsed, 1),
            'requests': len(measured),
            'qps': round(len(measured) / elapsed, 1),
            'errorRate': round((len(measured) - ok) / max(1, len(measured)), 4),
            'errorSamples': sorted({r[6] for r in measured if not r[3] and r[6]})[:5],
            'p99': stats.get('order-list', {}).get('p99', 0),
            'payP99': stats.get('mock-pay', {}).get('p99', 0),
            'p50': stats.get('order-list', {}).get('p50', 0),
            'arrivalP50': percentile(arrival_values, .50),
            'arrivalP99': percentile(arrival_values, .99),
            'arrivalMissing': missing,
            'heapMaxMb': max(heap) if heap else None,
            'heapEndMb': heap[-1] if heap else None,
            'fullGc': (max(gc) - min(gc)) if gc else 0,
            'igniteGcSeconds': round((col('gc_seconds')[-1] - col('gc_seconds')[0]), 2)
                               if len(col('gc_seconds')) > 1 else 0,
            'queueMax': max(queue) if queue else 0,
            'rowLockWaits': sum(locks),
            'threadsConnectedMax': max(conns) if conns else None,
            'poolAcquireFailures': pool_failures,
            'leaseAnomalies': anomalies,
            'payments': len(paid),
            'barrierSeconds': barrier,
            'correctness': correctness,
        }
        phases.append(phase)
        print(f"   {phase['window']}: qps={phase['qps']:>6} err={phase['errorRate'] * 100:.2f}% "
              f"p99={phase['p99']}ms arrP99={phase['arrivalP99']}ms "
              f"heap={phase['heapMaxMb']}MB fgc={phase['fullGc']} q={phase['queueMax']} "
              f"pool={phase['poolAcquireFailures']} drain={barrier}s", flush=True)

    sampler.halt()
    sampler.join(timeout=30)
    supplier.halt()

    total_requests = sum(p['requests'] for p in phases)
    total_ok = sum(int(round(p['requests'] * (1 - p['errorRate']))) for p in phases)
    total_seconds = sum(p['seconds'] for p in phases) or 1
    qps_series = [p['qps'] for p in phases]
    mean_qps = round(sum(qps_series) / len(qps_series), 1) if qps_series else 0
    final = {'concurrency': level, 'minutes': minutes, 'consumerConcurrency': CONSUMERS,
             'requests': total_requests, 'payments': len(all_paid),
             'qps': round(total_requests / total_seconds, 1),
             'errorRate': round((total_requests - total_ok) / max(1, total_requests), 4)}
    if all_paid:
        lo, hi = min(all_paid), max(all_paid)
        total_drain, _ = wait_drained(lo, hi, len(all_paid), timeout=600)
        final['drainBarrierSeconds'] = total_drain
        final['correctness'] = correctness_range(lo, hi, len(all_paid))
    payload = {
        'scenario': 'soak', 'scriptRev': SCRIPT_REV, 'schema': BENCH_DB,
        'minutes': minutes, 'concurrency': level, 'poolSize': pool,
        'windowSeconds': window, 'phases': phases,
        'cells': [dict(final, reconcile=None)],
        'jvmMem': JVM_MEM, 'prefetch': os.environ.get('PREFETCH', '8'),
        'paymentMeter': {'ratePerSecond': PAY_RATE,
                         'granted': load.meter.granted, 'denied': load.meter.denied},
        'clientCpuPercent': round(100.0 * (load.cpu_seconds or 0) / total_seconds, 1),
        'stability': {
            'meanQps': mean_qps,
            'minQps': min(qps_series) if qps_series else 0,
            'maxQps': max(qps_series) if qps_series else 0,
            'spreadPercent': round(100.0 * (max(qps_series) - min(qps_series)) / mean_qps, 2)
                             if mean_qps else 0,
            'firstWindowQps': qps_series[0] if qps_series else 0,
            'lastWindowQps': qps_series[-1] if qps_series else 0,
            'maxP99': max((p['p99'] for p in phases), default=0),
            'maxArrivalP99': max((p['arrivalP99'] for p in phases), default=0),
            'totalFullGc': sum(p['fullGc'] for p in phases),
            'maxHeapMb': max((p['heapMaxMb'] or 0 for p in phases), default=0),
            'maxQueue': max((p['queueMax'] for p in phases), default=0),
            'poolAcquireFailures': sum(p['poolAcquireFailures'] for p in phases),
            'leaseAnomalies': sum(p['leaseAnomalies'] for p in phases),
        },
        'sampler': {k: {kk: vv for kk, vv in v.items() if kk != 'series'}
                    for k, v in sampler.summary().items()},
        'reconcile': reconcile(),
    }
    write('soak.json', payload)
    print('\n=== soak summary ' + '=' * 60, flush=True)
    for key, value in payload['stability'].items():
        print(f'   {key}: {value}', flush=True)
    print(f"   errorRate: {payload['cells'][0]['errorRate']}  "
          f"reconcile: {payload['reconcile']}", flush=True)
    return payload


def scenario_reserve():
    """Pre-creates every activity block the multi-account and soak scenarios will use.

    This has to happen before the first seckill activity is created through the admin API,
    and that ordering is not cosmetic. `seckill_activity.id` for API-created activities is
    AUTO_INCREMENT, so it continues at (highest existing id + 1). Create block [100011,
    140010) first and the API starts handing out 140011 - which is the *second* reserved
    block. Shipped that way, the first seckill request against activity 140011 writes
    token_order rows for (user 1..1000, 140011), the pool-100 supplier wants (user 1..100,
    140011) for its cold start, uq_user_activity rejects them, and the cell under-delivers.

    Creating all blocks up front puts the AUTO_INCREMENT high-water mark above every
    reserved range, so API ids land past the last block and the two id spaces stay
    disjoint for the rest of the fixture's life without any runtime coordination.

    Idempotent: ensure_activity_block returns immediately when the block is full.
    """
    blocks = [USERS_ACT_BASE + i * USERS_ACT_BLOCK for i in range(6)] + [SOAK_ACT_BASE]
    started = time.time()
    for base in blocks:
        ensure_activity_block(base, USERS_ACT_BLOCK, USERS_ACT_BLOCK)
        print(f'   block {base}..{base + USERS_ACT_BLOCK - 1} reserved '
              f'({time.time() - started:.1f}s)', flush=True)
    high = int(sql('SELECT COALESCE(MAX(id),0) FROM seckill_activity'))
    auto = sql_root(f"SELECT AUTO_INCREMENT FROM information_schema.tables WHERE "
                    f"table_schema='{BENCH_DB}' AND table_name='seckill_activity'")
    rows = int(sql('SELECT COUNT(*) FROM seckill_activity'))
    print(f'   max id={high} auto_increment={auto.strip()} rows={rows} '
          f'({time.time() - started:.1f}s total)', flush=True)
    payload = {'scenario': 'reserve', 'schema': BENCH_DB, 'scriptRev': SCRIPT_REV,
               'blocks': [[b, b + USERS_ACT_BLOCK - 1] for b in blocks],
               'maxActivityId': high, 'rows': rows,
               'seconds': round(time.time() - started, 2)}
    write('reserve.json', payload)
    return payload


# ---------------------------------------------------------------------------
# Scenario: EXPLAIN ANALYZE evidence
# ---------------------------------------------------------------------------
EXPLAIN_QUERIES = [
    ('order-page-1', '订单分页 第1页',
     "SELECT * FROM (SELECT id,convert(package_name using utf8mb4) collate utf8mb4_unicode_ci "
     "as package_name,amount_cents,token_count,model_key,provider_code,activity_title,"
     "activity_id,activity_version,create_time,status,'TOKEN' as source,model_id,settled_at "
     "FROM token_order WHERE user_id=1 UNION ALL SELECT id,convert(package_name using utf8mb4) "
     "collate utf8mb4_unicode_ci,amount_cents,null,null,null,null,null,null,create_time,"
     "case when status=1 then 'UNPAID' else 'UNKNOWN' end,'LEGACY_VOUCHER',null,null "
     "FROM tb_voucher_order WHERE user_id=1) orders ORDER BY create_time DESC,id DESC "
     "LIMIT 20 OFFSET 0"),
    ('order-page-deep', '订单分页 offset 深翻页',
     "SELECT * FROM (SELECT id,package_name,amount_cents,token_count,create_time,status,"
     "model_id FROM token_order WHERE user_id=1) orders "
     "ORDER BY create_time DESC,id DESC LIMIT 20 OFFSET 900"),
    ('outbox-due-scan', 'Outbox 到期扫描',
     "SELECT id,event_id,payload,aggregate_id FROM token_outbox WHERE state='PENDING' "
     "AND next_attempt_at<=NOW() AND attempts<10 AND (lease_until IS NULL OR lease_until<NOW()) "
     "ORDER BY id LIMIT 50"),
    ('outbox-lease-recovery', 'Outbox 租约恢复',
     "SELECT id FROM token_outbox WHERE state='SENDING' "
     "AND (lease_until IS NULL OR lease_until<NOW())"),
    ('outbox-summary', 'Outbox 状态汇总',
     "SELECT state,COUNT(*) FROM token_outbox GROUP BY state"),
    ('ledger-page', '额度流水分页',
     "SELECT id,business_type,business_id,delta,before_balance,after_balance,created_at "
     "FROM token_transaction WHERE user_id=1 AND model_id=1 ORDER BY id DESC LIMIT 20 OFFSET 0"),
    ('reconcile-gap', '对账：账户余额 vs 流水合计',
     "SELECT COUNT(*) FROM token_account a JOIN (SELECT user_id,model_id,SUM(delta) g "
     "FROM token_transaction GROUP BY user_id,model_id) t ON t.user_id=a.user_id "
     "AND t.model_id=a.model_id WHERE a.balance<>t.g"),
    ('reconcile-paid-not-granted', '对账：已付未发放',
     "SELECT COUNT(*) FROM token_order o LEFT JOIN token_grant g ON g.order_id=o.id "
     "WHERE o.status IN ('PAID','MOCK_SETTLED') AND (g.order_id IS NULL OR g.state<>'GRANTED')"),
]


# ---------------------------------------------------------------------------
# Scenario: read-path cache baseline
#
# One target per cell, never mixed. The whole point is "how many database reads does one
# request cost", and a mixed workload makes that number an average over endpoints with
# different answers - which is exactly the kind of number that cannot be defended.
# ---------------------------------------------------------------------------
CACHE_TARGETS = {
    'packages': '/packages?modelId=1',
    'model': '/models/1',
    'providers': '/providers',
    'activities': '/activities?modelId=1',
    # Control point, not a candidate for caching: a static endpoint with no database and
    # no Redis. If it plateaus at the same QPS as the cached endpoint, the ceiling belongs
    # to the client or the servlet container and every "cache made it faster" number
    # measured above that ceiling is really "cache did not make it slower".
    'health': '/actuator/info',
}
MODEL_CACHE_KEY = 'cache:token:model:v1:1'


def status_counters():
    """Cumulative server-side counters, read once before and once after a cell.

    Kept as a cross-check, not as the primary figure. Com_select is a *server-wide*
    counter: the outbox scheduler polls once a second, the login interceptor may touch
    the database, and any background task is included. Dividing it by the request count
    produces a number that is partly the endpoint and partly the idle system - which is
    exactly the kind of number that looks precise and is not.
    """
    # SHOW GLOBAL STATUS, not performance_schema.global_status: on this server the latter
    # exposes Questions but not Com_select, and a missing key used to raise KeyError in the
    # middle of a cell (the first smoke run died exactly there). The Com_* counters are
    # only a cross-check here - the digest table is the primary measurement - so their
    # absence must degrade, not abort.
    rows = sql_root("SHOW GLOBAL STATUS WHERE Variable_name IN "
                    "('Com_select','Questions','Com_insert','Com_update')")
    out = {}
    for line in rows.splitlines():
        parts = line.split('\t')
        if len(parts) >= 2 and parts[1].strip().isdigit():
            out[parts[0].upper()] = int(parts[1])
    return out


def digest_snapshot():
    """Per-SQL-fingerprint execution counts for the benchmark schema.

    This is the primary measurement, for one reason: it answers "which statement ran, how
    many times" instead of "how many statements ran on this server". The difference
    matters here - the outbox scheduler's due-scan is a SELECT, and it runs whether or not
    anybody is calling the endpoint. With this snapshot the scheduler's statements carry a
    different digest and can be subtracted by fingerprint, rather than guessed at as a
    lump sum.

    Digest rows are keyed by DIGEST (a hash of the normalised statement), so literal
    values do not split one query into many. performance_schema_digests_size defaults to
    10000 rows; this schema issues a handful of distinct statements, so eviction is not a
    concern for the duration of a cell.
    """
    rows = sql_root(
        "SELECT DIGEST,COUNT_STAR,LEFT(REPLACE(REPLACE(DIGEST_TEXT,CHAR(10),' '),CHAR(9),' '),500) "
        "FROM performance_schema.events_statements_summary_by_digest "
        f"WHERE SCHEMA_NAME='{BENCH_DB}'")
    out = {}
    for line in rows.splitlines():
        if not line.strip():
            continue
        parts = line.split('\t', 2)
        if len(parts) < 3:
            continue
        out[parts[0]] = (int(parts[1]), parts[2])
    return out


def digest_rates(before, after, seconds):
    """Per-fingerprint executions per second observed during a quiet window."""
    rates = {}
    for digest, (count, _text) in after.items():
        prev = before.get(digest, (0, ''))[0]
        if count > prev:
            rates[digest] = (count - prev) / max(0.001, seconds)
    return rates


INSTRUMENT_MARKERS = ('SELECT @@', 'FROM `performance_schema`')


def is_instrument(text):
    """True for statements the measurement itself issues.

    Every digest snapshot runs `SELECT ... FROM performance_schema...`, and every mysql
    client connection starts with `SELECT @@version_comment`. Both are counted by the very
    table they read, so a cell reports them as if the endpoint had issued them.

    This was not a rounding detail. With 50 requests the probe added 4 statements, so
    /packages measured 1.1 SQL per request for a query that runs exactly once - and a
    cold-start cell measured 0.14 for a request that never touched the database. The
    correction is to name the instrument and exclude it, not to tune a constant until the
    number matches the expectation.
    """
    return any(marker in text for marker in INSTRUMENT_MARKERS)


def digest_delta(before, after, background_rates, seconds):
    """Splits observed statement growth into endpoint work, background, and instrument.

    Three buckets, because they have three different meanings and only one of them is the
    answer:

      * endpoint  - the fingerprint never runs while the endpoint is idle, so every
                    execution belongs to the request under test
      * background- runs while idle (outbox due-scan, stock-task sweep); excluded wholesale
                    rather than subtracted by rate, because the idle rate is not the rate
                    under load
      * instrument- the probe's own SELECTs, counted by the table they read

    All three are returned. "We subtracted the overhead" is an assertion unless the reader
    can see what was subtracted.
    """
    statements, background, instrument = [], [], []
    total = 0.0
    for digest, (count, text) in after.items():
        prev = before.get(digest, (0, ''))[0]
        delta = count - prev
        if delta <= 0:
            continue
        if is_instrument(text):
            instrument.append({'digest': digest, 'count': delta, 'sql': text})
            continue
        if background_rates.get(digest, 0.0) > 0:
            background.append({'digest': digest, 'count': delta, 'sql': text})
            continue
        total += delta
        statements.append({'digest': digest, 'count': delta, 'sql': text})
    statements.sort(key=lambda item: item['count'], reverse=True)
    background.sort(key=lambda item: item['count'], reverse=True)
    instrument.sort(key=lambda item: item['count'], reverse=True)
    return {'attributed': total, 'statements': statements[:5],
            'background': background[:5], 'instrument': instrument[:5],
            'instrumentCount': sum(item['count'] for item in instrument)}


def redis_commandstats():
    """Per-command call counts, so "redis calls per request" names the commands.

    total_commands_processed answers "how busy is Redis"; cmdstat_get answers "did this
    endpoint do one GET or a hundred HGETs". The second is the question here, and it is
    also the only way to tell a pipeline (one round trip, many commands) from a loop
    (many round trips) without reading the source.
    """
    info = redis_cli('INFO', 'commandstats')
    out = {}
    for line in info.splitlines():
        match = re.match(r'cmdstat_(\w+):calls=(\d+)', line.strip())
        if match:
            out[match.group(1)] = int(match.group(2))
    return out


def cache_get(path, timeout=30):
    """One GET on a fresh connection. Used for warm-up and for the cold-start probe."""
    conn = http.client.HTTPConnection('127.0.0.1', PORT, timeout=timeout)
    started = time.perf_counter()
    try:
        conn.request('GET', path)
        resp = conn.getresponse()
        body = resp.read()
        try:
            parsed = json.loads(body.decode('utf-8'))
        except Exception:
            parsed = None
        return success_of(resp.status, parsed), resp.status, (time.perf_counter() - started) * 1000.0
    finally:
        conn.close()


def cache_worker(stop_at, path, records, lock):
    conn = http.client.HTTPConnection('127.0.0.1', PORT, timeout=30)
    while time.time() < stop_at:
        started = time.perf_counter()
        ok, status = False, None
        try:
            conn.request('GET', path)
            resp = conn.getresponse()
            body = resp.read()
            status = resp.status
            try:
                parsed = json.loads(body.decode('utf-8'))
            except Exception:
                parsed = None
            ok = success_of(status, parsed)
        except Exception:
            try:
                conn.close()
            except Exception:
                pass
            conn = http.client.HTTPConnection('127.0.0.1', PORT, timeout=30)
        finished = time.perf_counter()
        with lock:
            records.append(((finished - started) * 1000.0, ok, status))
    try:
        conn.close()
    except Exception:
        pass


def hammer(concurrency, seconds, path):
    """Runs `concurrency` threads for `seconds`, returns the per-request records."""
    records, lock = [], threading.Lock()
    stop_at = time.time() + seconds
    threads = [threading.Thread(target=cache_worker, args=(stop_at, path, records, lock),
                                daemon=True) for _ in range(concurrency)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    return records


def heap_now(pid):
    if not pid:
        return None
    try:
        out = subprocess.run([JSTAT, '-gc', pid], capture_output=True, text=True, timeout=15).stdout
        parts = out.split('\n')[1].split()
        if len(parts) >= 16:
            return round((float(parts[5]) + float(parts[7])) / 1024, 1)
    except Exception:
        pass
    return None


def prepare_activity_cache(count=100):
    """Fills version+stock for the activities /activities will return.

    main() flushes Redis before every scenario, which is right for the seckill fixtures but
    wrong for this endpoint: with the activity hash missing, `activityStock` returns null
    for every row *without* issuing the second Redis call (the stock GET is conditional on
    a version match). The endpoint would then look four times cheaper than it is, and the
    pipeline comparison would measure a path that never runs.
    """
    rows = sql_root(
        "SELECT a.id,a.version FROM seckill_activity a "
        "JOIN token_package k ON k.id=a.package_id "
        "WHERE a.status='PUBLISHED' ORDER BY a.begin_epoch DESC,a.id DESC LIMIT " + str(count))
    filled = 0
    for line in rows.splitlines():
        if not line.strip():
            continue
        parts = line.split('\t')
        if len(parts) < 2:
            continue
        activity_id, version = parts[0], parts[1]
        redis_cli('HSET', 'token:activity:v1:' + activity_id, 'version', version)
        redis_cli('SET', 'token:stock:v1:' + activity_id, '500000')
        filled += 1
    return filled


def scenario_cache():
    """Baseline for A (MySQL only) and B (Redis logical expire) before any local cache.

    Cold start is measured as its own cell rather than folded into the warm run. The
    interesting number there is not QPS - five seconds is far too short for a throughput
    figure - it is whether the first wave of concurrent misses is absorbed by the rebuild
    lock or turns into a stampede of database reads.
    """
    targets = [x.strip() for x in os.environ.get('CACHE_TARGETS', 'packages,model').split(',')
               if x.strip()]
    levels = [int(x) for x in os.environ.get('CACHE_LEVELS', '8,20,50,100,200,500').split(',')]
    runs = int(os.environ.get('CACHE_RUNS', '3'))
    seconds = int(os.environ.get('CACHE_SECONDS', '60'))
    cold_seconds = int(os.environ.get('CACHE_COLD_SECONDS', '5'))
    pid = jvm_pid()
    # The digest table is the primary measurement; if the consumer is disabled the table
    # stays empty and every sqlPerRequest would be 0, which reads as "no database access"
    # rather than "no instrumentation". Refuse loudly instead of reporting a zero.
    probe = digest_snapshot()
    digest_ok = len(probe) > 0
    if not digest_ok:
        print('WARN: performance_schema digest is empty - sqlPerRequest falls back to '
              'Com_select and is NOT per-fingerprint', flush=True)
    cells = []
    for target in targets:
        path = CACHE_TARGETS[target]
        if target == 'activities':
            filled = prepare_activity_cache()
            print(f'   prepared {filled} activity cache entries', flush=True)
        print(f'\n== cache target={target} path={path}', flush=True)
        for phase in ('warm', 'cold'):
            if phase == 'cold' and target != 'model':
                continue                      # only the cached endpoint has a cold state
            span = seconds if phase == 'warm' else cold_seconds
            for level in levels:
                for run in range(1, runs + 1):
                    if phase == 'cold':
                        redis_cli('DEL', MODEL_CACHE_KEY)
                    else:
                        cache_get(path)       # warm one entry, then measure the steady state

                    # Idle baseline, measured per SQL fingerprint and per Redis command.
                    # The outbox scheduler runs one due-scan per second whether or not
                    # anybody is calling the endpoint; at 8 concurrency that is a real
                    # share of the total, and leaving it in would make a cheap endpoint
                    # look like it reads the database.
                    bg_digest_start = digest_snapshot()
                    bg_redis_start = redis_commandstats()
                    bg_status_start = status_counters()
                    time.sleep(3)
                    bg_digest_rates = digest_rates(bg_digest_start, digest_snapshot(), 3)
                    bg_redis_rates = {}
                    for name, calls in redis_commandstats().items():
                        previous = bg_redis_start.get(name, 0)
                        if calls > previous:
                            bg_redis_rates[name] = (calls - previous) / 3.0
                    bg_sql_rate = (status_counters().get('COM_SELECT', 0)
                                   - bg_status_start.get('COM_SELECT', 0)) / 3.0

                    before_digest, before_redis = digest_snapshot(), redis_commandstats()
                    before_status = status_counters()
                    records = hammer(level, span, path)
                    after_digest, after_redis = digest_snapshot(), redis_commandstats()
                    after_status = status_counters()

                    latencies = [r[0] for r in records]
                    ok_count = sum(1 for r in records if r[1])
                    count = len(records)
                    # Primary: statements attributed by fingerprint.
                    digest_stats = digest_delta(before_digest, after_digest,
                                                bg_digest_rates, span)
                    sql_total = digest_stats['attributed']
                    # Cross-check: the server-wide counter, same background subtraction.
                    com_available = 'COM_SELECT' in before_status and 'COM_SELECT' in after_status
                    com_delta = (after_status.get('COM_SELECT', 0)
                                 - before_status.get('COM_SELECT', 0))
                    com_attributed = max(0.0, com_delta - bg_sql_rate * span)

                    redis_total, redis_detail = 0.0, {}
                    for name, calls in after_redis.items():
                        previous = before_redis.get(name, 0)
                        if calls <= previous:
                            continue
                        background = bg_redis_rates.get(name, 0.0) * span
                        attributed = max(0.0, (calls - previous) - background)
                        if attributed > 0:
                            redis_detail[name] = round(attributed, 1)
                            redis_total += attributed

                    cell = {
                        'target': target, 'path': path, 'phase': phase,
                        'concurrency': level, 'run': run, 'seconds': span,
                        'requests': count, 'qps': round(count / span, 1),
                        'errorRate': round((count - ok_count) / max(1, count), 4),
                        'p50': percentile(latencies, .50),
                        'p95': percentile(latencies, .95),
                        'p99': percentile(latencies, .99),
                        'max': round(max(latencies), 2) if latencies else 0.0,
                        'sqlPerRequest': round((sql_total if digest_ok else com_attributed)
                                               / max(1, count), 3),
                        'sqlPerRequestRaw': round((sql_total + digest_stats['instrumentCount'])
                                                  / max(1, count), 3),
                        'sqlSource': 'digest' if digest_ok else 'com_select',
                        'sqlPerRequestComSelect': (round(com_attributed / max(1, count), 3)
                                                   if com_available else None),
                        'sqlStatements': digest_stats['statements'],
                        'sqlBackground': digest_stats['background'],
                        'sqlInstrument': digest_stats['instrument'],
                        'backgroundSqlPerSecond': round(bg_sql_rate, 2),
                        'redisPerRequest': round(redis_total / max(1, count), 3),
                        'redisCommands': redis_detail,
                        'backgroundRedisPerSecond': round(sum(bg_redis_rates.values()), 2),
                        'heapMb': heap_now(pid),
                    }
                    cells.append(cell)
                    top = (digest_stats['statements'][0]['sql'][:70]
                           if digest_stats['statements'] else '-')
                    print(f"   {target:10s} {phase:4s} conc={level:>4} run={run} "
                          f"qps={cell['qps']:>7} p50={cell['p50']:>7} p99={cell['p99']:>8} "
                          f"sql/req={cell['sqlPerRequest']:>6} (com={cell['sqlPerRequestComSelect']:>6}) "
                          f"redis/req={cell['redisPerRequest']:>7} top={top}", flush=True)
                    write(f"cache-{target}-{phase}-{level}-{run}.json", cell)
    payload = {'scenario': 'cache', 'scriptRev': SCRIPT_REV, 'schema': BENCH_DB,
               'targets': targets, 'levels': levels, 'runs': runs,
               'warmSeconds': seconds, 'coldSeconds': cold_seconds,
               'sqlSource': 'digest' if digest_ok else 'com_select',
               'cells': cells}
    write('cache-all.json', payload)
    return payload


def scenario_cacheprobe():
    """Proves that the digest measurement isolates the endpoint under test.

    A digest counter is only trustworthy if three things hold, and each one is checked
    here rather than assumed:

      1. The consumer is enabled and the table is not silently empty. An empty table
         makes every sqlPerRequest zero, which reads as "this endpoint never touches the
         database" - a perfect result and a total instrumentation failure.
      2. No statement has fallen into the overflow bucket (DIGEST=''). Once
         performance_schema_digests_size is exceeded, new statements share one anonymous
         digest and per-fingerprint attribution stops meaning anything.
      3. The endpoint's fingerprint does not overlap the idle background's fingerprint. If
         they collided, excluding "background" would delete the endpoint's own statements.

    The check is behavioural, not by reading DIGEST_TEXT and guessing: it takes three
    snapshots (idle, after /packages, after /models/1) and reports the set difference.
    """
    def statements_since(before, after):
        out = []
        for digest, (count, text) in after.items():
            previous = before.get(digest, (0, ''))[0]
            if count > previous:
                out.append({'digest': digest, 'count': count - previous, 'sql': text})
        out.sort(key=lambda item: item['count'], reverse=True)
        return out

    consumers = sql_root("SELECT ENABLED FROM performance_schema.setup_consumers "
                         "WHERE NAME='statements_digest'").strip()
    totals = sql_root("SELECT COUNT(*),SUM(DIGEST='') "
                      "FROM performance_schema.events_statements_summary_by_digest")
    total_rows, overflow_rows = [int(x) for x in totals.split('\t')]
    print(f'   digest consumer={consumers} rows={total_rows} overflow={overflow_rows}', flush=True)

    idle_seconds = 5
    idle_start = digest_snapshot()
    time.sleep(idle_seconds)
    idle = statements_since(idle_start, digest_snapshot())
    print(f'   idle {idle_seconds}s -> {len(idle)} fingerprint(s):', flush=True)
    for item in idle[:6]:
        print(f"      {item['count']:>5} × {item['sql'][:90]}", flush=True)

    packages_start = digest_snapshot()
    for _ in range(50):
        cache_get('/packages?modelId=1')
    packages = statements_since(packages_start, digest_snapshot())
    print(f'   50 × /packages -> {len(packages)} fingerprint(s):', flush=True)
    for item in packages[:6]:
        print(f"      {item['count']:>5} × {item['sql'][:90]}", flush=True)

    redis_cli('DEL', MODEL_CACHE_KEY)
    model_start = digest_snapshot()
    for _ in range(50):
        cache_get('/models/1')
    model = statements_since(model_start, digest_snapshot())
    print(f'   50 × /models/1 (cold) -> {len(model)} fingerprint(s):', flush=True)
    for item in model[:6]:
        print(f"      {item['count']:>5} × {item['sql'][:90]}", flush=True)

    idle_digests = {item['digest'] for item in idle}

    def endpoint_only(items):
        """Fingerprints the endpoint introduced: not seen while idle, not the probe."""
        return [item for item in items
                if not is_instrument(item['sql']) and item['digest'] not in idle_digests]

    packages_only = endpoint_only(packages)
    model_only = endpoint_only(model)
    # Isolation is not "the two sets are disjoint" - the background keeps running during
    # the endpoint calls, so the sets always overlap. What has to be true is narrower:
    # each endpoint introduces exactly one fingerprint of its own, that fingerprint is the
    # expected query, and the two endpoints do not share it.
    # Judged by execution counts, not by searching the SQL text: DIGEST_TEXT is truncated
    # for readability and the table name sits in the FROM clause, which is exactly what
    # gets cut. 50 requests must produce exactly 50 package statements and exactly 1 model
    # statement (the other 49 hit the cache), from two different fingerprints.
    isolated = (consumers == 'YES' and overflow_rows == 0
                and len(packages_only) == 1 and packages_only[0]['count'] == 50
                and len(model_only) == 1 and model_only[0]['count'] == 1
                and packages_only[0]['digest'] != model_only[0]['digest'])
    payload = {
        'scenario': 'cacheprobe', 'schema': BENCH_DB, 'scriptRev': SCRIPT_REV,
        'digestConsumer': consumers,
        'digestRows': total_rows,
        'overflowRows': overflow_rows,
        'idleSeconds': idle_seconds,
        'idleStatements': idle,
        'packagesStatements': packages,
        'packagesEndpointStatements': packages_only,
        'packagesPerRequest': round(sum(i['count'] for i in packages_only) / 50.0, 3),
        'modelColdStatements': model,
        'modelEndpointStatements': model_only,
        'modelPerRequest': round(sum(i['count'] for i in model_only) / 50.0, 3),
        'isolated': isolated,
    }
    print(f"   packages 独有指纹={len(packages_only)} model 独有指纹={len(model_only)} "
          f"isolated={isolated}", flush=True)
    print(f"   packages/req={payload['packagesPerRequest']} "
          f"model(cold)/req={payload['modelPerRequest']}", flush=True)
    write('cacheprobe.json', payload)
    return payload


def scenario_cachelock():
    """Cold-start and fault behaviour of the cache rebuild path.

    The failure this exists to catch: cache empty, rebuild lock held by someone else.
    Before the fix, the request waited out the lock timeout and then failed - HTTP 200 with
    `success:false`, which is invisible to a status-code-only monitor. The fix re-reads,
    accepts a stale value, and finally degrades to a bounded database read.

    Every cell reports business success (parsed from the response body, not the status
    code), latency, the number of database reads attributed by SQL fingerprint, and the
    peak number of concurrent degraded reads (parsed from CACHE_DEGRADE lines).

    The lock is held by writing the same key Redisson uses. RedissonLock is a hash
    (field "<uuid>:<threadId>", value = hold count), so a plain SET is invisible to
    tryLock and the test would pass without testing anything.
    """
    lock_key = 'lock:cache:' + MODEL_CACHE_KEY
    levels = [int(x) for x in os.environ.get('LOCK_LEVELS', '8,20,50,100,500').split(',')]
    cases = [x.strip() for x in os.environ.get('LOCK_CASES',
             'cold-no-lock,cold-lock-held,warm-hit,missing-id').split(',') if x.strip()]
    hold_ms = int(os.environ.get('LOCK_HOLD_MS', '60000'))
    results_lock = threading.Lock()

    def probe(path, results):
        started = time.perf_counter()
        status, body_text = None, None
        try:
            conn = http.client.HTTPConnection('127.0.0.1', PORT, timeout=40)
            try:
                conn.request('GET', path)
                response = conn.getresponse()
                raw = response.read().decode('utf-8', errors='replace')
                status = response.status
                body_text = raw[:200]
                try:
                    ok = success_of(status, json.loads(raw))
                except Exception:
                    ok = False
            finally:
                conn.close()
        except Exception as error:
            ok, status, body_text = False, 'EXC:' + error.__class__.__name__, None
        with results_lock:
            results.append({'ok': ok, 'status': status, 'body': body_text,
                            'ms': round((time.perf_counter() - started) * 1000.0, 1)})

    def measure(label, concurrency, path, expect='success'):
        results = []
        threads = [threading.Thread(target=probe, args=(path, results), daemon=True)
                   for _ in range(concurrency)]
        digest_before = digest_snapshot()
        degrade_before = len(log_marker_lines()[0])
        timeout_before = len(log_marker_lines()[1])
        started_at = time.time()
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        elapsed = max(0.001, time.time() - started_at)
        digest_after = digest_snapshot()
        # Logback writes through an async appender; reading immediately after the burst
        # sees a file that does not yet contain the lines this cell just produced. Poll
        # briefly instead of sleeping a fixed amount: hit cells return as soon as a marker
        # appears, and cells that genuinely produce nothing still cost only the timeout.
        deadline = time.time() + 2.0
        while time.time() < deadline:
            current = log_marker_lines()
            if len(current[0]) > degrade_before or len(current[1]) > timeout_before:
                break
            time.sleep(0.1)

        statuses = {}
        for item in results:
            statuses[str(item['status'])] = statuses.get(str(item['status']), 0) + 1
        latencies = sorted(item['ms'] for item in results)
        failures = [item for item in results if not item['ok']]
        # Per-fingerprint delta with the idle baseline subtracted, exactly as the baseline
        # scenario does it. The previous version passed an empty dict and summed only
        # `statements` (top 5) - so a burst that touched more than five fingerprints, or
        # overlapped the outbox sweep, produced a number that was neither complete nor
        # background-free. `attributed` is the full total after exclusion.
        stats = digest_delta(digest_before, digest_after, background_rates, elapsed)
        reads = stats['attributed']

        # Peak concurrent degraded reads, from the application's own log line. This is the
        # *degrade* channel only; normal rebuilds are serialised by the Redisson lock, so
        # their concurrency is 1 by construction. Both are reported separately rather than
        # folded into one "max concurrent queries" that would be neither.
        degrade_lines_all, timeout_lines_all = log_marker_lines()
        degrade_lines = degrade_lines_all[degrade_before:]
        timeout_lines = timeout_lines_all[timeout_before:]
        degrades = len(degrade_lines)
        fetch_timeouts = len(timeout_lines)
        inflight = [int(m.group(1)) for m in
                    (re.search(r'inflight=(\d+)', line) for line in degrade_lines) if m]
        active = [int(m.group(1)) for m in
                  (re.search(r'activeFetches=(\d+)', line) for line in timeout_lines) if m]

        cell = {'case': label, 'concurrency': concurrency, 'path': path,
                'requests': len(results), 'statuses': statuses,
                'seconds': round(elapsed, 2),
                'failures': len(failures), 'successRate': round(
                    1.0 - len(failures) / max(1, len(results)), 4),
                'p50': percentile(latencies, .50), 'p95': percentile(latencies, .95),
                'p99': percentile(latencies, .99),
                'max': round(max(latencies), 1) if latencies else 0.0,
                'dbReads': round(reads, 1),
                'dbReadsPerRequest': round(reads / max(1, len(results)), 3),
                'sqlDetail': stats['statements'],
                'sqlExcluded': stats['background'],
                'degradeEvents': degrades, 'fetchTimeouts': fetch_timeouts,
                'maxActiveFetches': max(active) if active else 0,
                'maxConcurrentDegrade': max(inflight) if inflight else 0,
                'expect': expect,
                'passesExpectation': (all(i['ok'] for i in results) if expect == 'success'
                                      else all(i['status'] == 404 for i in results)),
                'failureSamples': [{'status': f['status'], 'body': f['body']}
                                   for f in failures[:2]]}
        print(f"   {label:24s} conc={concurrency:>4} ok={cell['successRate']*100:>6.1f}% "
              f"p50={cell['p50']:>7} p99={cell['p99']:>8} dbReads={cell['dbReads']:>5} "
              f"degrade={degrades:>4} maxInflight={cell['maxConcurrentDegrade']:>3}", flush=True)
        if failures:
            print(f"      first failure: {failures[0]['status']} {failures[0]['body']}", flush=True)
        return cell

    # Idle baseline, sampled once for the whole scenario: identifies which SQL fingerprints
    # belong to background tasks so they can be excluded by fingerprint rather than guessed.
    bg_start = digest_snapshot()
    time.sleep(3)
    background_rates = digest_rates(bg_start, digest_snapshot(), 3)

    cells = []
    for concurrency in levels:
        for case in cases:
            if case == 'cold-no-lock':
                redis_cli('DEL', MODEL_CACHE_KEY, lock_key)
                cells.append(measure('cold-no-lock', concurrency, '/models/1'))
            elif case == 'cold-lock-held':
                redis_cli('DEL', MODEL_CACHE_KEY)
                redis_cli('HSET', lock_key, 'bench-holder:1', '1')
                redis_cli('PEXPIRE', lock_key, str(hold_ms))
                cells.append(measure('cold-lock-held', concurrency, '/models/1'))
                redis_cli('DEL', lock_key)
            elif case == 'warm-hit':
                redis_cli('DEL', lock_key)
                cache_get('/models/1')
                cells.append(measure('warm-hit', concurrency, '/models/1'))
            elif case == 'missing-id':
                redis_cli('DEL', lock_key)
                redis_cli('DEL', 'cache:token:model:v1:999999')
                cells.append(measure('missing-id', concurrency, '/models/999999', 'not-found'))

    redis_cli('DEL', lock_key)
    payload = {'scenario': 'cachelock', 'schema': BENCH_DB, 'scriptRev': SCRIPT_REV,
               'cacheKey': MODEL_CACHE_KEY, 'lockKey': lock_key,
               'lockHoldMs': hold_ms, 'levels': levels, 'cases': cases, 'cells': cells}
    write('cachelock.json', payload)
    return payload



def docker(*args):
    """Runs a docker command and refuses to continue if it failed.

    The fault tests depend on the dependency *actually* being down. Returning stdout and
    ignoring the exit code made a failed `docker stop` look like a successful injection -
    the burst would then hit a healthy database and report perfect success, which is the
    most misleading possible outcome for a fault test.
    """
    result = subprocess.run(['docker'] + list(args), capture_output=True, text=True)
    if result.returncode != 0:
        raise RuntimeError(f'DOCKER_FAILED {" ".join(args)} rc={result.returncode} '
                           f'{result.stderr.strip()[:200]}')
    return result.stdout.strip()


def jvm_pool_probe():
    """Counts the cache pool's threads and where they are parked.

    This is how "did the timing-out query actually stop?" gets answered with evidence
    instead of a claim. A JDBC query does not honour Thread.interrupt, so after a timeout
    the caller is free but the worker keeps holding its connection until the driver or the
    pool gives up. The count of live cache-fetch threads at the moment of the burst is
    therefore the real concurrency ceiling, and it must not grow across repeated bursts.
    """
    pid = jvm_pid()
    if not pid:
        return {}
    try:
        out = subprocess.run([JSTACK, pid], capture_output=True, text=True, timeout=30).stdout
    except Exception:
        return {}
    counts = {}
    for name in re.findall(r'^"(cache-fetch-\d+|cache-degrade-\d+|HikariPool-[^"]*)"', out, re.M):
        key = name.split('-')[0] if not name.startswith('Hikari') else 'hikari'
        counts[key] = counts.get(key, 0) + 1
    counts['totalThreads'] = len(re.findall(r'^"', out, re.M))
    return counts


def container_running(name):
    out = docker('inspect', '-f', '{{.State.Running}}', name)
    return out.strip().lower() == 'true'


def scenario_cachefault():
    """Stops one dependency and records what the endpoint actually answers.

    Two questions, and they have different answers:

      * database down, cache empty -> the degrade path runs, fails, and must report
        something a caller can act on (503 with a reason), not "200 服务器异常".
      * redis down -> the cache cannot be read at all. There is no sensible degradation
        here, because every read starts with Redis; what matters is that it fails fast
        rather than hanging, and that the answer is distinguishable.

    The container is restored in a finally block, and a post-recovery probe confirms the
    application actually came back - a fault test that leaves the system broken is worse
    than no test.
    """
    fault = os.environ.get('FAULT', 'db')
    concurrency = int(os.environ.get('FAULT_CONCURRENCY', '20'))
    container = {'db': 'tokenhub-v06-test-mysql',
                 'redis': 'tokenhub-v06-test-redis'}[fault]
    cells = []
    try:
        redis_cli('DEL', MODEL_CACHE_KEY)
    except Exception:
        pass

    def probe(path, results, lock):
        started = time.perf_counter()
        status, body_text = None, None
        try:
            conn = http.client.HTTPConnection('127.0.0.1', PORT, timeout=40)
            try:
                conn.request('GET', path)
                response = conn.getresponse()
                raw = response.read().decode('utf-8', errors='replace')
                status = response.status
                body_text = raw[:200]
                try:
                    ok = success_of(status, json.loads(raw))
                except Exception:
                    ok = False
            finally:
                conn.close()
        except Exception as error:
            ok, status, body_text = False, 'EXC:' + error.__class__.__name__, None
        with lock:
            results.append({'ok': ok, 'status': status, 'body': body_text,
                            'ms': round((time.perf_counter() - started) * 1000.0, 1)})

    def burst(label, path='/models/1'):
        results, lock = [], threading.Lock()
        threads = [threading.Thread(target=probe, args=(path, results, lock), daemon=True)
                   for _ in range(concurrency)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        latencies = sorted(item['ms'] for item in results)
        statuses = {}
        for item in results:
            statuses[str(item['status'])] = statuses.get(str(item['status']), 0) + 1
        bodies = {}
        for item in results:
            key = (item['body'] or '')[:90]
            bodies[key] = bodies.get(key, 0) + 1
        cell = {'case': label, 'fault': fault, 'concurrency': concurrency,
                'threadsAfterBurst': jvm_pool_probe(),
                'statuses': statuses,
                'successRate': round(sum(1 for i in results if i['ok']) / max(1, len(results)), 4),
                'p50': percentile(latencies, .50), 'p95': percentile(latencies, .95),
                'max': round(max(latencies), 1) if latencies else 0.0,
                'bodies': sorted(bodies.items(), key=lambda kv: kv[1], reverse=True)[:3]}
        print(f"   {label:26s} statuses={statuses} ok={cell['successRate']*100:.0f}% "
              f"p50={cell['p50']}ms max={cell['max']}ms", flush=True)
        for body, count in cell['bodies']:
            print(f"      ×{count} {body}", flush=True)
        return cell

    print(f'   [diag] log_path={log_path()} exists={log_path().exists()} '
          f'markers={tuple(len(x) for x in log_marker_lines())}', flush=True)
    cells.append(burst('baseline-before-fault'))
    try:
        docker('stop', container)
        time.sleep(5)
        if container_running(container):
            raise RuntimeError(f'fault injection failed: {container} is still running')
        if fault == 'db':
            # Empty the cache *after* the database is down, otherwise the burst is served
            # entirely from a warm entry and the degrade path is never reached. (That case
            # is worth knowing too - it is the first cell below, and it passed.)
            redis_cli('DEL', MODEL_CACHE_KEY)
        cells.append(burst(f'{fault}-down-cache-empty'))
        cells.append(burst(f'{fault}-down-second-wave'))
    finally:
        docker('start', container)
        time.sleep(20)
        if not container_running(container):
            raise RuntimeError(f'recovery failed: {container} did not start')
        try:
            redis_cli('DEL', MODEL_CACHE_KEY)
        except Exception:
            pass
        cells.append(burst('recovered'))

    payload = {'scenario': 'cachefault', 'schema': BENCH_DB, 'scriptRev': SCRIPT_REV,
               'fault': fault, 'container': container, 'concurrency': concurrency,
               'cells': cells}
    write(f'cachefault-{fault}.json', payload)
    return payload


def scenario_verify():
    """Runs the /activities row-mapping check against the live application.

    Kept as a separate scenario rather than folded into `cache` because it asserts
    correctness, not throughput: it must be runnable before and after a pipeline rewrite
    and produce the same verdict either way.
    """
    script = os.path.join(os.path.dirname(os.path.abspath(__file__)),
                          'tokenhub_v08_cache_verify.py')
    done = subprocess.run([sys.executable, script, str(PORT), REDIS],
                          capture_output=True, text=True, timeout=300)
    print(done.stdout, flush=True)
    if done.stderr.strip():
        print(done.stderr, flush=True)
    payload = {'scenario': 'verify', 'scriptRev': SCRIPT_REV, 'schema': BENCH_DB,
               'exitCode': done.returncode, 'output': done.stdout}
    write('verify.json', payload)
    return payload if done.returncode == 0 else None


def scenario_explain():
    out = []
    for key, label, query in EXPLAIN_QUERIES:
        started = time.perf_counter()
        plan = sql_root('EXPLAIN ANALYZE ' + query)
        elapsed = time.perf_counter() - started
        rows = sql(f"SELECT COUNT(*) FROM token_order")
        entry = {'key': key, 'label': label, 'sql': query,
                 'explainAnalyze': plan, 'wallMs': round(elapsed * 1000, 2),
                 'tableRows': {'token_order': rows}}
        out.append(entry)
        print(f'\n--- {key} ({label}) {entry["wallMs"]}ms', flush=True)
        print(plan, flush=True)
    counts = {}
    for table in ('token_order', 'token_transaction', 'token_outbox', 'token_grant',
                  'token_account', 'tb_user', 'seckill_activity', 'token_mock_payment'):
        counts[table] = int(sql(f'SELECT COUNT(*) FROM {table}'))
    size = sql_root(
        "SELECT table_name,ROUND((data_length+index_length)/1024/1024,1) FROM "
        f"information_schema.tables WHERE table_schema='{BENCH_DB}' ORDER BY 2 DESC")
    payload = {'scenario': 'explain', 'schema': BENCH_DB, 'rowCounts': counts,
               'sizesMB': size, 'queries': out}
    write('explain.json', payload)
    return payload


# ---------------------------------------------------------------------------
SCENARIOS = {'sweep': scenario_sweep, 'users': scenario_users,
             'backlog': scenario_backlog, 'soak': scenario_soak,
             'reserve': scenario_reserve, 'explain': scenario_explain,
             'cache': scenario_cache, 'cacheprobe': scenario_cacheprobe,
             'cachelock': scenario_cachelock, 'verify': scenario_verify,
             'cachefault': scenario_cachefault}


def main():
    if len(sys.argv) < 5:
        print(__doc__)
        return 2
    scenario = sys.argv[4]
    assert scenario in SCENARIOS, f'unknown scenario {scenario}'
    assert_isolated()
    print(f'scenario: {scenario} consumers={CONSUMERS} pool={USERS_POOL} '
          f'warmup={WARMUP}s measure={MEASURE}s', flush=True)

    pid = None
    if scenario == 'explain':
        pass
    elif scenario == 'reserve':
        # No app needed: this only writes rows the later scenarios will read.
        pass
    elif scenario == 'backlog':
        # The backlog scenario starts and stops the process itself, because the whole
        # point is that the process comes up with events already waiting.
        flush_redis()
        reset_topology()
    else:
        # A stale Redis would serve pre-seckill stock and old login tokens, i.e. the
        # scenario would start from a state the fixture did not define.
        flush_redis()
        reset_topology()
        # Pool sizes are the one thing worth overriding at startup rather than inferring
        # from latency: Hikari's default is 10 and Tomcat's is 200, and a plateau that
        # appears exactly at "200 in flight, 11 database connections" is better confirmed
        # by changing one of them than by argument. Unset = application defaults, so the
        # graded runs are unaffected.
        extra = []
        if os.environ.get('HIKARI_MAX'):
            extra.append('--spring.datasource.hikari.maximum-pool-size='
                         + os.environ['HIKARI_MAX'])
        if os.environ.get('TOMCAT_MAX'):
            extra.append('--server.tomcat.threads.max=' + os.environ['TOMCAT_MAX'])
        pid = start_app(jvm_extra=extra)
    try:
        return 0 if SCENARIOS[scenario]() is not None else 1
    finally:
        stop_app()


if __name__ == '__main__':
    try:
        sys.exit(main())
    finally:
        stop_app()
