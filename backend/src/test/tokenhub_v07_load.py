"""V0.7 load test: 1,000 mixed requests against the asynchronous settlement path.

What it measures and, more importantly, what it does not
--------------------------------------------------------
Throughput and latency are measured through the real HTTP stack with a fresh connection per
request - the same thing a naive client does. That inflates latency compared to a pooled
client, so the absolute numbers are pessimistic; they are comparable across runs on the same
machine, which is what a before/after comparison needs.

The correctness metrics are the point of the run, not the timing ones:

  grant success rate   orders that reached MOCK_SETTLED with exactly one ledger row
  duplicate grants     ledger rows per order > 1  (must be 0)
  reconciliation diff  /admin/settlement/consistency  (must be ok)
  outbox retries       sum(attempts - 1): how much the delivery layer had to work

Usage:
  MYSQL, java and the isolated environment are provided by scripts/run-acceptance.sh:
  SUITE=tokenhub_v07_load.py RUNS=1 bash scripts/run-acceptance.sh
  Override the size with TOKENHUB_LOAD_REQUESTS / TOKENHUB_LOAD_ORDERS / TOKENHUB_LOAD_CONCURRENCY.
"""
import json
import os
import statistics
import subprocess
import sys
import time
import urllib.error
from concurrent.futures import ThreadPoolExecutor

import tokenhub_v03_integration as t

t.DB = 'tokenhub_v06_test'
t.REDIS = 'tokenhub-v06-test-redis'
t.STREAM = 'stream.token.orders.v2'
PORT = 18088

REQUESTS = int(os.environ.get('TOKENHUB_LOAD_REQUESTS', '1000'))
ORDERS = int(os.environ.get('TOKENHUB_LOAD_ORDERS', '100'))
CONCURRENCY = int(os.environ.get('TOKENHUB_LOAD_CONCURRENCY', '20'))
MQ_CONTAINER = os.environ.get('TOKENHUB_TEST_MQ_CONTAINER', 'tokenhub-v06-test-rabbit')

os.environ.setdefault('TOKENHUB_TEST_DB_USER', 'tokenhub_test')

admin_token = None
buyer = None


def assert_isolated():
    assert t.DB.endswith('_test') and t.DB != 'tokenhub_dev', f'refusing: DB={t.DB}'
    port = subprocess.check_output(['docker', 'port', t.REDIS, '6379/tcp']).decode().strip()
    assert port.endswith(':6388'), f'refusing: redis maps to {port}'
    mapped = subprocess.check_output(['docker', 'port', MQ_CONTAINER, '5672/tcp']).decode().strip()
    assert mapped.endswith(':5673'), f'refusing: rabbit maps to {mapped}'
    print('isolation ok:', t.DB, t.REDIS, MQ_CONTAINER)


def start():
    env = dict(os.environ,
               TOKENHUB_DB_USER=os.environ.get('TOKENHUB_TEST_DB_USER', 'tokenhub_test'),
               TOKENHUB_DB_PASSWORD=t.PASSWORD,
               TOKENHUB_ADMIN_USER_IDS='900001',
               TOKENHUB_ENABLE_MOCK='true',
               TOKENHUB_OUTBOX_POLL_MS='300')
    log = t.OUT / 'load.log'
    with log.open('wb') as handle:
        process = subprocess.Popen(
            [t.JAVA, '-Dfile.encoding=UTF-8', '-jar', t.JAR,
             '--spring.config.name=tokenhub-env', '--spring.profiles.active=v06-test',
             '--spring.redis.timeout=2s'],
            env=env, stdout=handle, stderr=subprocess.STDOUT)
    t.workers[0] = (process, log)

    def ready():
        text = log.read_text(encoding='utf-8', errors='replace')
        if process.poll() is not None:
            raise RuntimeError(text[-3000:])
        return 'Tomcat started' in text and ('group created from 0-0' in text
                                             or 'Using existing order stream group' in text)
    t.wait(ready, timeout=60)


def req(path, token=None, body=None, post=False):
    try:
        return 200, t.request(PORT, path, body, token, post)
    except urllib.error.HTTPError as e:
        return e.code, None


def ok(path, token=None, body=None, post=False):
    status, result = req(path, token, body, post)
    assert status == 200 and result.get('success'), (path, status, result)
    return result.get('data')


def activity(index):
    now = int(time.time())
    created = ok('/activities', admin_token,
                 dict(packageId=1, title=f'V07 load {index}', priceCents=1250, stock=2,
                      beginEpoch=now - 60, endEpoch=now + 3600))
    ok(f'/activities/{created}/publish', admin_token, post=True)
    return created


def percentile(values, fraction):
    if not values:
        return 0.0
    ordered = sorted(values)
    index = min(len(ordered) - 1, max(0, int(round(fraction * len(ordered))) - 1))
    return ordered[index]


def main():
    global admin_token, buyer
    assert_isolated()
    start()
    admin_token, _ = t.login(999, PORT)
    buyer, uid = t.login(941, PORT)

    print(f'== preparing {ORDERS} orders (one activity each: one order per user per activity)')
    prepare_start = time.time()
    activities = [activity(i) for i in range(ORDERS)]
    order_ids = [ok(f'/activities/{a}/seckill', buyer, post=True) for a in activities]
    t.wait(lambda: int(t.sql(
        f"SELECT COUNT(*) FROM token_order WHERE id IN ({','.join(map(str, order_ids))})")),
        ORDERS, 180)
    print(f'   prepared in {time.time() - prepare_start:.1f}s; stock left per activity: '
          f"{t.redis('GET', 'token:stock:v1:' + str(activities[-1]))}")

    # Mixed traffic. Every order is paid at least once, then the surplus is spread over the
    # whole set, so no order can be starved by the shape of the mix. (The first version of
    # this script picked the order with `i % 100` and the request kind with `i % 20`; because
    # 100 is a multiple of 20, orders whose index mod 20 >= 9 were never paid at all, and the
    # run "failed" with a grant rate of 45/100 while the pipeline was perfectly healthy. The
    # guaranteed-pass prefix below removes that class of bug.)
    plan = [('pay', order_id) for order_id in order_ids]
    for i in range(max(0, REQUESTS - len(order_ids))):
        target = order_ids[i % ORDERS]
        bucket = i % 11
        if bucket < 5:
            plan.append(('pay', target))
        elif bucket < 9:
            plan.append(('order', target))
        else:
            plan.append(('account', target))
    __import__('random').Random(7).shuffle(plan)
    paid_orders = len({target for kind, target in plan if kind == 'pay'})
    assert paid_orders == ORDERS, f'the mix would leave {ORDERS - paid_orders} order(s) unpaid'

    latencies = []
    errors = []
    pay_responses = []
    lock = __import__('threading').Lock()

    def one(item):
        kind, order_id = item
        started = time.perf_counter()
        try:
            if kind == 'pay':
                status, body = req(f'/order/{order_id}/mock-pay', buyer, post=True)
                if status == 200 and body and body.get('success'):
                    with lock:
                        pay_responses.append(body['data'].get('status'))
                elif status != 200 or not (body or {}).get('success'):
                    with lock:
                        errors.append((kind, status, str(body)[:120]))
            elif kind == 'order':
                status, body = req(f'/order/{order_id}', buyer)
                if status != 200 or not (body or {}).get('success'):
                    with lock:
                        errors.append((kind, status, str(body)[:120]))
            else:
                status, body = req('/account/list', buyer)
                if status != 200 or not (body or {}).get('success'):
                    with lock:
                        errors.append((kind, status, str(body)[:120]))
        finally:
            with lock:
                latencies.append((time.perf_counter() - started) * 1000.0)

    print(f'== load: {REQUESTS} requests, concurrency {CONCURRENCY}, '
          f"mix 45% pay / 35% order / 20% account over {ORDERS} orders")
    wall_start = time.time()
    with ThreadPoolExecutor(max_workers=CONCURRENCY) as pool:
        list(pool.map(one, plan))
    wall = time.time() - wall_start

    # Delivery is asynchronous, so "success" is measured after the pipeline drains.
    drain_start = time.time()
    t.wait(lambda: int(t.sql(
        f"SELECT COUNT(*) FROM token_order WHERE id IN ({','.join(map(str, order_ids))}) "
        f"AND status='MOCK_SETTLED'")), ORDERS, 300)
    drain = time.time() - drain_start

    ids = ','.join(map(str, order_ids))
    ledger_dupes = int(t.sql(
        f"SELECT COUNT(*) FROM (SELECT business_id FROM token_transaction "
        f"WHERE business_type='MOCK_ORDER_GRANT' AND business_id IN ({ids}) "
        f"GROUP BY business_id HAVING COUNT(*)>1) x"))
    ledger_total = int(t.sql(
        f"SELECT COUNT(*) FROM token_transaction "
        f"WHERE business_type='MOCK_ORDER_GRANT' AND business_id IN ({ids})"))
    event_total = int(t.sql(f'SELECT COUNT(*) FROM token_outbox WHERE aggregate_id IN ({ids})'))
    retries = int(t.sql(f'SELECT COALESCE(SUM(attempts-1),0) FROM token_outbox WHERE aggregate_id IN ({ids})'))
    archived = int(t.sql(f"SELECT COUNT(*) FROM token_outbox WHERE aggregate_id IN ({ids}) AND state='FAILED'"))
    dead = int(t.sql(f'SELECT COUNT(*) FROM token_dead_letter WHERE order_id IN ({ids})'))
    consistency = ok('/admin/settlement/consistency', admin_token)
    drift = len(consistency['balanceVsLedgerDrift'])
    summary = ok('/admin/outbox/summary', admin_token)

    granted = int(t.sql(
        f"SELECT COUNT(*) FROM token_order WHERE id IN ({ids}) AND status='MOCK_SETTLED'"))
    report = {
        'requests': REQUESTS,
        'orders': ORDERS,
        'concurrency': CONCURRENCY,
        'durationSeconds': round(wall, 2),
        'drainSeconds': round(drain, 2),
        'throughputRps': round(REQUESTS / wall, 1),
        'latencyMs': {
            'p50': round(percentile(latencies, 0.50), 1),
            'p95': round(percentile(latencies, 0.95), 1),
            'p99': round(percentile(latencies, 0.99), 1),
            'max': round(max(latencies), 1),
            'mean': round(statistics.mean(latencies), 1),
        },
        'httpErrors': len(errors),
        'errorSamples': errors[:5],
        'payResponses': {
            'PAID': pay_responses.count('PAID'),
            'MOCK_SETTLED': pay_responses.count('MOCK_SETTLED'),
        },
        'grantSuccess': granted,
        'grantSuccessRate': round(granted / ORDERS, 4),
        'ledgerRows': ledger_total,
        'outboxEvents': event_total,
        'duplicateGrants': ledger_dupes,
        'outboxRetries': retries,
        'outboxArchived': archived,
        'deadLetters': dead,
        'reconciliationDrift': drift,
        'consistencyOk': consistency['ok'],
        'outboxStates': {k: v['count'] for k, v in summary.items() if isinstance(v, dict) and 'count' in v},
    }
    path = t.OUT / 'load-report.json'
    path.write_text(json.dumps(report, indent=2), encoding='utf-8')

    print('\n=== load report ===============================================')
    for key in ('requests', 'orders', 'concurrency', 'durationSeconds', 'drainSeconds',
                'throughputRps', 'latencyMs', 'httpErrors', 'grantSuccessRate',
                'ledgerRows', 'outboxEvents', 'duplicateGrants', 'outboxRetries',
                'outboxArchived', 'deadLetters', 'reconciliationDrift', 'consistencyOk'):
        print(f'  {key:22s} {report[key]}')
    print(f'  written to             {path}')

    assert report['httpErrors'] == 0, report['errorSamples']
    assert report['grantSuccessRate'] == 1.0, 'not every order was granted'
    assert report['duplicateGrants'] == 0, 'an order was granted more than once'
    assert report['ledgerRows'] == ORDERS, (report['ledgerRows'], ORDERS)
    assert report['outboxEvents'] == ORDERS, (report['outboxEvents'], ORDERS)
    assert report['deadLetters'] == 0
    assert report['consistencyOk'] is True and report['reconciliationDrift'] == 0
    print('LOAD OK: 100% granted, 0 duplicates, 0 drift')


if __name__ == '__main__':
    t.OUT.mkdir(exist_ok=True)
    try:
        main()
    finally:
        for slot in list(t.workers):
            try:
                t.halt(slot)
            except Exception:
                pass
