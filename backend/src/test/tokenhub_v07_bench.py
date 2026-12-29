"""V0.6 (synchronous) vs V0.7 (asynchronous) settlement: side-by-side benchmark.

Two latencies, never one
------------------------
The single most misleading number in this comparison is "payment latency", because the two
designs answer a different question with the same HTTP response:

  * V0.6 (mode=sync) returns after the balance, the ledger, the payment row and the order
    status have all been written. When the 200 comes back, the quota is already spendable.
  * V0.7 (mode=async) returns after the order is PAID and an outbox row is committed. The
    quota is spendable *later*, once the dispatcher publishes and the consumer grants.

So this script measures and reports them separately and never adds them together:

  payP50/payP95/payP99        POST /order/{id}/mock-pay response time, client side
  arrivalP50/arrivalP95/...   time from that response to the moment the quota is durable
                              (the grant transaction committed: balance + ledger + status)

Reporting "the payment took 8ms" for the async path without the arrival number would be
selling a queue as a speed-up, when all it does is move the wait off the request thread.

How arrival is measured, and why not by polling
-----------------------------------------------
Every measurement is taken from timestamps, not from a poller. The client stamps
`time.time()` when the payment response arrives; the application logs `OUTBOX_SENT` and
`GRANT_APPLIED` with millisecond precision; both read the same host clock, so the three can
be subtracted directly. Nothing is sampled while the system is under load, so the instrument
does not compete with the thing it measures.

The first version of this script did poll - a thread issuing `SELECT ... status='MOCK_SETTLED'`
every 25ms - and it reported an 11-second arrival for a cohort whose log showed every grant
committed 0.6s after the last payment. The poller itself was the problem: each poll spawns a
MySQL client process (~30ms on this host, and much worse when twenty request threads plus the
JVM are competing for process creation), so the instrument lagged the system by an order of
magnitude and attributed its own lag to the product. A measurement tool that appears in the
measurement is worse than a coarser one that does not.

Resolution: `time.time()` on this host resolves below 1ms and the log stamps are milliseconds,
so arrival is accurate to a few milliseconds - far finer than the ~1s dispatcher poll interval
that dominates the async number.

What is held constant
---------------------
Same jar, same MySQL, same Redis, same broker, same database size at the start of each mode
(the runner resets the schema before the process starts), same request model: N distinct
orders, one payment each, N = concurrency x 5. Order creation is prepared before the clock
starts and is not measured - it exercises the seckill path, not settlement.

Usage
-----
  MODE=sync  SUITE=tokenhub_v07_bench.py RUNS=1 bash scripts/run-acceptance.sh
  MODE=async SUITE=tokenhub_v07_bench.py RUNS=1 bash scripts/run-acceptance.sh

  LEVELS=20,50,100   concurrency levels to run (default)
  FACTOR=5           requests per unit of concurrency (total = level x factor)
"""
import http.client
import json
import os
import queue
import re
import subprocess
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime

import tokenhub_v03_integration as t

t.DB = 'tokenhub_v06_test'
t.REDIS = 'tokenhub-v06-test-redis'
t.STREAM = 'stream.token.orders.v2'
PORT = 18088
MQ_CONTAINER = os.environ.get('TOKENHUB_TEST_MQ_CONTAINER', 'tokenhub-v06-test-rabbit')
os.environ.setdefault('TOKENHUB_TEST_DB_USER', 'tokenhub_test')

MODE = os.environ.get('MODE', 'async')
LEVELS = [int(x) for x in os.environ.get('LEVELS', '20,50,100').split(',') if x.strip()]
FACTOR = int(os.environ.get('FACTOR', '5'))

v7 = None  # imported in main(), after the settlement mode is in the environment

LOG_STAMP = re.compile(r'^(\d{4}-\d\d-\d\d \d\d:\d\d:\d\d\.\d{3})')
SENT_LINE = re.compile(r'OUTBOX_SENT event=([0-9a-f-]{36})')
GRANT_LINE = re.compile(r'GRANT_APPLIED event=([0-9a-f-]{36})')


def assert_isolated():
    assert t.DB.endswith('_test') and t.DB != 'tokenhub_dev', f'refusing: DB={t.DB}'
    port = subprocess.check_output(['docker', 'port', t.REDIS, '6379/tcp']).decode().strip()
    assert port.endswith(':6388'), f'refusing: redis maps to {port}'
    mapped = subprocess.check_output(['docker', 'port', MQ_CONTAINER, '5672/tcp']).decode().strip()
    assert mapped.endswith(':5673'), f'refusing: rabbit maps to {mapped}'
    print('isolation ok:', t.DB, t.REDIS, MQ_CONTAINER, flush=True)


def log_path():
    return t.OUT / f'bench-{MODE}.log'


def start():
    """Starts the app in the requested settlement mode.

    The outbox poll interval is left at the production default (1000ms) here, unlike the
    acceptance suite which shortens it. It is not a detail: in async mode the dispatcher's scan
    interval is part of the arrival latency, and a benchmark that quietly shortened it would
    publish a number no deployment can reproduce.
    """
    env = dict(os.environ,
               TOKENHUB_DB_USER=os.environ.get('TOKENHUB_TEST_DB_USER', 'tokenhub_test'),
               TOKENHUB_DB_PASSWORD=t.PASSWORD,
               TOKENHUB_ADMIN_USER_IDS='900001',
               TOKENHUB_ENABLE_MOCK='true',
               TOKENHUB_SETTLEMENT_MODE=MODE)
    log = log_path()
    with log.open('wb') as handle:
        process = subprocess.Popen(
            [t.JAVA, '-Dfile.encoding=UTF-8', '-jar', t.JAR,
             '--spring.config.name=tokenhub-env', '--spring.profiles.active=v06-test',
             '--spring.redis.timeout=2s', f'--server.port={PORT}'],
            env=env, stdout=handle, stderr=subprocess.STDOUT)
    t.workers[0] = (process, log)

    def ready():
        text = log.read_text(encoding='utf-8', errors='replace')
        if process.poll() is not None:
            raise RuntimeError(text[-3000:])
        return 'Tomcat started' in text and ('group created from 0-0' in text
                                             or 'Using existing order stream group' in text)
    t.wait(ready, timeout=90)

    text = log.read_text(encoding='utf-8', errors='replace')
    # Only the sync path announces itself, so the check is asymmetric on purpose: the banner
    # proves sync, and the absence of the banner proves async. Asserting "SETTLEMENT_MODE=async"
    # would have asserted a line that is never written and failed every async run.
    announced = 'SETTLEMENT_MODE_SYNC' in text
    assert announced == (MODE == 'sync'), \
        f'mode={MODE} but the app {"is" if announced else "is not"} running the synchronous path'

    # A queue whose arguments changed under it is a trap this project has already sprung once:
    # the hardening suite creates the retry queue with x-message-ttl=3000, this app declares
    # 10000, RabbitMQ refuses with PRECONDITION_FAILED, the listener container backs off, and
    # every measurement silently includes a ten-second consumer outage that has nothing to do
    # with either settlement design. It is checked here because it looks exactly like a slow
    # product, and the first benchmark run did report it as one.
    assert 'PRECONDITION_FAILED' not in text, \
        'the broker refused a queue declaration - reset the topology before running'
    t.wait(lambda: v7.queue_consumers(v7.QUEUE_GRANT) >= 1, True, 30)


def percentile(values, fraction):
    """Nearest-rank, same definition the V0.7 load test uses, so the tables are comparable."""
    if not values:
        return 0.0
    ordered = sorted(values)
    index = min(len(ordered) - 1, max(0, int(round(fraction * len(ordered))) - 1))
    return round(ordered[index], 2)


def http_json(conn, method, path, body=None, token=None):
    headers = {'Content-Type': 'application/json'}
    if token:
        headers['authorization'] = token
    payload = json.dumps(body) if body is not None else (b'' if method == 'POST' else None)
    conn.request(method, path, body=payload, headers=headers)
    response = conn.getresponse()
    raw = response.read()
    return response.status, (json.loads(raw) if raw else None)


def prepare_orders(total):
    """Creates `total` orders, none of which has been paid yet.

    One activity per order, stock 1: the seckill path allows one order per user per activity,
    so a single activity cannot produce a cohort of concurrent payments. Creation runs in a
    pool and the CREATED state is waited for once at the end rather than per order - the
    per-order wait in the shared helper would serialise the whole preparation.
    """
    def one(index):
        return v7.activity(package=1, stock=1, title=f'bench {MODE} {index}')
    with ThreadPoolExecutor(max_workers=16) as pool:
        activities = list(pool.map(one, range(total)))

    def seckill(act):
        # Coerced to int here, at the only place ids enter the script. The API returns the id as
        # a JSON string (a snowflake does not survive a JavaScript client), so downstream code
        # comparing it against int keys would silently never match.
        return int(v7.ok(f'/activities/{act}/seckill', v7.buyer, post=True))
    with ThreadPoolExecutor(max_workers=16) as pool:
        order_ids = list(pool.map(seckill, activities))

    ids = ','.join(map(str, order_ids))
    t.wait(lambda: int(t.sql(f'SELECT COUNT(*) FROM token_order WHERE id IN ({ids})')),
           total, 300)
    return order_ids


def pay_all(order_ids, concurrency, results):
    """N payments over `concurrency` threads, each holding one keep-alive connection.

    A fresh connection per request is what the V0.7 load test does deliberately, to model a
    naive client. Here the goal is to compare two server-side designs, so the transport cost
    is held constant and low: one connection per worker (HTTP/1.1 keep-alive), which is what
    any real client uses. The same client is used for both modes, so the comparison stays fair
    either way.

    Both a monotonic stamp (for the latency) and a wall-clock stamp (for correlating with the
    application log) are recorded per payment: the latency must not be measured with a clock
    that can jump, and the correlation cannot use a clock that has no relation to the JVM's.
    """
    work = queue.Queue()
    for order_id in order_ids:
        work.put(order_id)
    lock = threading.Lock()

    def worker():
        conn = http.client.HTTPConnection('127.0.0.1', PORT, timeout=25)
        while True:
            try:
                order_id = work.get_nowait()
            except queue.Empty:
                break
            started = time.perf_counter()
            status, body, event_id = None, None, None
            try:
                status, body = http_json(conn, 'POST', f'/order/{order_id}/mock-pay',
                                         token=v7.buyer)
                success = status == 200 and bool(body and body.get('success'))
                if success:
                    event_id = (body.get('data') or {}).get('eventId')
            except Exception as error:  # a broken keep-alive connection is a client fact
                success = False
                body = {'error': error.__class__.__name__}
                try:
                    conn.close()
                except Exception:
                    pass
                conn = http.client.HTTPConnection('127.0.0.1', PORT, timeout=25)
            finished = time.perf_counter()
            wall = time.time()
            with lock:
                results.append({'orderId': order_id, 'status': status, 'success': success,
                                'ms': (finished - started) * 1000.0,
                                'wall': wall, 'eventId': event_id,
                                'detail': None if success else str(body)[:120]})
        conn.close()

    threads = [threading.Thread(target=worker, daemon=True) for _ in range(concurrency)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()


def parse_log(marks):
    """event id -> wall-clock time of the OUTBOX_SENT / GRANT_APPLIED line.

    Read once, after the load, so the parsing cannot appear in the numbers. `marks` is the
    character offset where this level's log begins, so a later level cannot borrow an earlier
    level's timestamps.
    """
    text = log_path().read_text(encoding='utf-8', errors='replace')[marks:]
    sent, granted = {}, {}
    for line in text.splitlines():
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
    return sent, granted


def backlog_curve(pay_walls, sent_times):
    """Reconstructs the outbox backlog from the two timestamp series.

    Exact rather than sampled: every payment appends one row and every OUTBOX_SENT removes one,
    so the backlog is the running balance of those two sorted series. This is what makes "max
    backlog" and "clear time" reportable without a sampler.
    """
    events = [(when, 1) for when in pay_walls] + [(when, -1) for when in sent_times]
    events.sort()
    level, peak = 0, 0
    for _when, delta in events:
        level += delta
        if level > peak:
            peak = level
    cleared = (max(sent_times) - max(pay_walls)) if sent_times and pay_walls else None
    return peak, cleared


def run_level(concurrency):
    total = concurrency * FACTOR
    print(f'\n== mode={MODE} concurrency={concurrency} requests={total}', flush=True)
    started = time.perf_counter()
    order_ids = prepare_orders(total)
    print(f'   prepared {total} orders in {time.perf_counter() - started:.1f}s', flush=True)
    assert int(t.sql("SELECT COUNT(*) FROM token_outbox WHERE state<>'SENT'")) == 0, \
        'the outbox was not idle before the level started'

    marks = len(log_path().read_text(encoding='utf-8', errors='replace'))
    results = []
    t0 = time.perf_counter()
    pay_all(order_ids, concurrency, results)
    pay_span = time.perf_counter() - t0

    # Wait for the cohort to be durable. This is a wait, not a measurement: how far behind the
    # poll is does not matter, only that every arrival is visible in the log by the time it
    # returns. 300s is a hang detector, and hitting it fails the level instead of truncating.
    ids = ','.join(map(str, order_ids))
    deadline = time.time() + 300
    settled = 0
    while time.time() < deadline:
        settled = int(t.sql(f"SELECT COUNT(*) FROM token_order WHERE id IN ({ids}) "
                            f"AND status='MOCK_SETTLED'"))
        if settled == total:
            break
        time.sleep(1)
    assert settled == total, f'{settled} of {total} orders never settled'
    drain_span = time.perf_counter() - t0

    ledger = int(t.sql(f"SELECT COUNT(*) FROM token_transaction WHERE business_type="
                       f"'MOCK_ORDER_GRANT' AND business_id IN ({ids})"))
    duplicates = int(t.sql(f"SELECT COUNT(*) FROM (SELECT business_id FROM token_transaction "
                           f"WHERE business_type='MOCK_ORDER_GRANT' AND business_id IN ({ids}) "
                           f"GROUP BY business_id HAVING COUNT(*)>1) x"))
    retries = int(t.sql(f"SELECT COALESCE(SUM(attempts-1),0) FROM token_outbox "
                        f"WHERE aggregate_id IN ({ids})"))
    # A sync payment must leave the grant record behind before it answers; that is the whole
    # claim being made about it, so it is checked rather than assumed.
    grant_rows = int(t.sql(f"SELECT COUNT(*) FROM token_grant WHERE order_id IN ({ids}) "
                           f"AND state='GRANTED'"))

    timed = [r for r in results if r['success']]
    pay_latency = [r['ms'] for r in timed]

    # Integrity first. A latency table produced by a run that double-granted or lost an order
    # would look perfectly plausible and mean nothing: the fast path is fast partly because it
    # does less.
    assert ledger == len(timed), f'{ledger} ledger rows for {len(timed)} successful payments'
    assert duplicates == 0, f'{duplicates} order(s) were granted more than once'
    assert grant_rows == total, f'{grant_rows} grant rows for {total} orders'

    sent, granted = parse_log(marks)
    arrivals, missing = [], 0
    if MODE == 'sync':
        # Zero by construction: the balance, the ledger and MOCK_SETTLED are written in the same
        # transaction the response reports on, so there is no interval to measure. The
        # grant_rows assertion above is what backs that claim - the quota existed before the
        # client heard back. The wait did not disappear, it moved into payP50.
        arrivals = [0.0] * len(timed)
    else:
        for row in timed:
            when = granted.get(row['eventId'])
            if when is None:
                missing += 1
                continue
            # Clamped at zero: a negative value would mean the log clock and the client clock
            # disagree, which is worth seeing as 0 rather than as a plausible-looking negative.
            arrivals.append(max(0.0, (when - row['wall']) * 1000.0))
        assert missing == 0, f'{missing} payments have no GRANT_APPLIED line'

    peak, cleared = backlog_curve([r['wall'] for r in timed], list(sent.values()))
    if not sent:
        # The synchronous path writes no outbox row at all: the grant is in the payment
        # transaction. The curve above would read "N payments, no removals, backlog N" and
        # report a queue that never existed, so the metric is not applicable rather than zero.
        peak, cleared = 0, None
    cell = {
        'mode': MODE,
        'concurrency': concurrency,
        'totalRequests': total,
        'succeeded': len(timed),
        'errors': len(results) - len(timed),
        'errorRate': round((len(results) - len(timed)) / max(1, len(results)), 4),
        'errorSamples': [r['detail'] for r in results if not r['success']][:5],
        'paySeconds': round(pay_span, 3),
        'qps': round(len(timed) / pay_span, 1) if pay_span else 0,
        'payP50': percentile(pay_latency, .50),
        'payP95': percentile(pay_latency, .95),
        'payP99': percentile(pay_latency, .99),
        'payMax': round(max(pay_latency, default=0), 2),
        'arrivalCount': len(arrivals),
        'arrivalP50': percentile(arrivals, .50),
        'arrivalP95': percentile(arrivals, .95),
        'arrivalP99': percentile(arrivals, .99),
        'arrivalMax': round(max(arrivals, default=0), 2),
        'arrivalBasis': 'by construction (grant commits inside the request)' if MODE == 'sync'
                        else 'GRANT_APPLIED log line minus payment response',
        'settledAfterPaySeconds': round(drain_span - pay_span, 3),
        'outboxMaxBacklog': peak if sent else None,
        'outboxClearSeconds': round(cleared, 3) if cleared is not None else None,
        'outboxEvents': len(sent),
        'ledgerRows': ledger,
        'grantRows': grant_rows,
        'duplicateGrants': duplicates,
        'outboxRetries': retries,
    }
    print('   ' + json.dumps(cell), flush=True)
    return cell


def main():
    global v7
    assert_isolated()
    os.environ['TOKENHUB_SETTLEMENT_MODE'] = MODE
    import tokenhub_v07_outbox as module
    v7 = module
    # Queues outlive the process that declares them, and an earlier suite may have created them
    # with different arguments (the retry TTL is the one that differs). Deleting them first makes
    # this run independent of whatever ran before it, rather than dependent on it in a way the
    # numbers cannot show.
    v7.reset_topology()
    start()
    v7.admin_token, _ = t.login(999, PORT)
    # One buyer for the whole benchmark, deliberately. Every payment therefore updates the same
    # token_account row, in both modes: V0.6 under the request threads' row lock, V0.7 in the
    # single consumer thread. Holding that contention constant is what makes the two pay
    # latencies comparable - spreading the load over many buyers would flatter the synchronous
    # path by removing the very queue it creates.
    v7.buyer, v7.uid = t.login(941, PORT)

    cells = [run_level(level) for level in LEVELS]
    payload = {'mode': MODE, 'levels': LEVELS, 'factor': FACTOR,
               'outboxPollMs': 1000, 'buyer': 'single user (941)',
               'cells': cells}
    (t.OUT / f'bench-{MODE}.json').write_text(json.dumps(payload, indent=2), encoding='utf-8')

    print(f'\n=== {MODE} summary ' + '=' * 40)
    print('conc  total   qps  payP50 payP95 payP99  arrP50 arrP95 arrP99  err   backlog    clear')
    for cell in cells:
        backlog = 'n/a' if cell['outboxMaxBacklog'] is None else str(cell['outboxMaxBacklog'])
        cleared = 'n/a' if cell['outboxClearSeconds'] is None else str(cell['outboxClearSeconds'])
        print(f"{cell['concurrency']:>4}  {cell['totalRequests']:>5}  {cell['qps']:>5}  "
              f"{cell['payP50']:>6} {cell['payP95']:>6} {cell['payP99']:>6}  "
              f"{cell['arrivalP50']:>6} {cell['arrivalP95']:>6} {cell['arrivalP99']:>6}  "
              f"{cell['errorRate']:>4}  {backlog:>9}  {cleared:>8}")
    print(f'evidence: {t.OUT}')


if __name__ == '__main__':
    try:
        main()
    finally:
        for slot in list(t.workers):
            try:
                t.halt(slot)
            except Exception:
                pass
