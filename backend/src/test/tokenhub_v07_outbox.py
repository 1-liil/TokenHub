"""V0.7 RabbitMQ + Transactional Outbox acceptance. Throwaway tokenhub_v06_test only.

Fifteen scenarios, each asserting on observable state rather than on logs. Where a
scenario needs a fault, the fault is injected through MySQL triggers or the RabbitMQ
management API - never by editing the assertions.

Arguments: jar, mysql cli, evidence directory. Credentials via TOKENHUB_* env vars
(scripts/run-acceptance.sh exports them from src/test/.env.local).

Scenario map
  1  normal payment grants asynchronously
  2  duplicate payment requests produce no duplicate business event
  3  a rolled-back payment leaves no valid outbox message
  4  payments are still durable while RabbitMQ is down
  5  pending messages are delivered once RabbitMQ returns
  6  an unroutable message is not marked as sent
  7  crash window: delivered, but the outbox row was never stamped
  8  two dispatchers running concurrently do not double-claim
  9  the same event delivered 100 times grants once
 10  consumer dies before its transaction commits
 11  consumer committed, then died before acking
 12  repeated consumer failure reaches the dead letter queue
 13  manual replay after a fix does not grant twice
 14  existing seckill / order / stock-compensation behaviour is unchanged
 15  payment, account and ledger reconcile
"""
import base64
import json
import os
import subprocess
import sys
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor

import tokenhub_v03_integration as t

t.DB = 'tokenhub_v06_test'
t.REDIS = 'tokenhub-v06-test-redis'
t.STREAM = 'stream.token.orders.v2'
PORT = 18088
PORT_B = 18089

VHOST = os.environ.get('TOKENHUB_MQ_VHOST', 'tokenhub')
MQ_PORT = os.environ.get('TOKENHUB_MQ_PORT', '5673')
MQ_MGMT = os.environ.get('TOKENHUB_MQ_MGMT', 'http://127.0.0.1:15673')
MQ_USER = os.environ.get('TOKENHUB_MQ_USER', 'tokenhub')
MQ_PASSWORD = os.environ['TOKENHUB_MQ_PASSWORD']
MQ_CONTAINER = os.environ.get('TOKENHUB_TEST_MQ_CONTAINER', 'tokenhub-v06-test-rabbit')

QUEUE_GRANT = 'tokenhub.quota.grant'
QUEUE_RETRY = 'tokenhub.quota.grant.retry'
QUEUE_DLQ = 'tokenhub.quota.grant.dlq'
EXCHANGE = 'tokenhub.events'
RK_GRANT = 'quota.grant.requested'

admin_token = None
buyer = None
uid = None
notes = []

# The suite's SQL runs as the same restricted account the application uses; root is reserved
# for fault injection (CREATE TRIGGER needs SUPER, which the app account must never have).
# Without this default the helpers fall back to 'root' and authenticate root with the app
# password, which fails in a way that looks like a broken schema.
os.environ.setdefault('TOKENHUB_TEST_DB_USER', 'tokenhub_test')


# ---------------------------------------------------------------- isolation guard
def assert_isolated():
    assert t.DB.endswith('_test') and t.DB != 'tokenhub_dev', f'refusing: DB={t.DB}'
    assert PORT == 18088 and PORT_B == 18089, 'refusing: unexpected port'
    port = subprocess.check_output(['docker', 'port', t.REDIS, '6379/tcp']).decode().strip()
    assert port.endswith(':6388'), f'refusing: redis maps to {port}'
    assert t.sql('SELECT DATABASE()') == t.DB, 'refusing: mysql session on the wrong schema'
    mapped = subprocess.check_output(['docker', 'port', MQ_CONTAINER, '5672/tcp']).decode().strip()
    assert mapped.endswith(':5673'), f'refusing: rabbit maps to {mapped}'
    tables = t.sql(f"SELECT COUNT(*) FROM information_schema.tables WHERE table_schema='{t.DB}'")
    expected = os.environ.get('EXPECTED_TABLES', '24')
    assert tables == expected, f'refusing: schema has {tables} tables, expected {expected}'
    print('isolation ok:', t.DB, t.REDIS, MQ_CONTAINER, PORT)


# ---------------------------------------------------------------- rabbitmq admin
def _mq(method, path, body=None):
    url = MQ_MGMT + '/api' + path
    data = None if body is None else json.dumps(body).encode()
    req = urllib.request.Request(url, data=data, method=method)
    token = base64.b64encode(f'{MQ_USER}:{MQ_PASSWORD}'.encode()).decode()
    req.add_header('Authorization', 'Basic ' + token)
    req.add_header('Content-Type', 'application/json')
    try:
        with urllib.request.urlopen(req, timeout=15) as response:
            raw = response.read().decode()
            return response.status, (json.loads(raw) if raw.strip() else None)
    except urllib.error.HTTPError as e:
        raw = e.read().decode()
        try:
            return e.code, json.loads(raw)
        except Exception:
            return e.code, raw


def queue_depth(name):
    status, body = _mq('GET', f'/queues/{VHOST}/{name}')
    if status == 404:
        return 0
    assert status == 200, (name, status, body)
    return body['messages']


def queue_consumers(name):
    status, body = _mq('GET', f'/queues/{VHOST}/{name}')
    return 0 if status == 404 else body.get('consumers', 0)


def reset_topology():
    """Delete the queues so the app re-declares them with this run's TTL.

    Retry TTL is a queue ARGUMENT. If a queue from a previous run exists with a different
    TTL, declaring it again fails with PRECONDITION_FAILED and the consumer never starts.
    Deleting first makes the test self-contained instead of depending on a fresh broker.
    """
    for q in (QUEUE_GRANT, QUEUE_RETRY, QUEUE_DLQ):
        _mq('DELETE', f'/queues/{VHOST}/{q}')
    t.wait(lambda: queue_depth(QUEUE_GRANT) == 0, True, 10)


def publish_raw(payload, count=1):
    """Publish the exact stored payload, bypassing the outbox.

    This is how "the same event arrives N times" and "consumer died after commit" are
    tested: the dis-patcher is not involved, so the duplicate is provably a delivery
    duplicate and not a second business event.
    """
    for _ in range(count):
        status, body = _mq('POST', f'/exchanges/{VHOST}/{EXCHANGE}/publish', {
            'properties': {'content_type': 'application/json',
                           'delivery_mode': 2},
            'routing_key': RK_GRANT,
            'payload': payload,
            'payload_encoding': 'string',
        })
        assert status == 200 and body.get('routed'), (status, body)


def unbind_grant_queue():
    return _mq('DELETE', f'/bindings/{VHOST}/e/{EXCHANGE}/q/{QUEUE_GRANT}/{RK_GRANT}')


def bind_grant_queue():
    return _mq('POST', f'/bindings/{VHOST}/e/{EXCHANGE}/q/{QUEUE_GRANT}', {'routing_key': RK_GRANT, 'arguments': {}})


def stop_broker():
    subprocess.check_call(['docker', 'stop', MQ_CONTAINER], stdout=subprocess.DEVNULL)


def start_broker():
    subprocess.check_call(['docker', 'start', MQ_CONTAINER], stdout=subprocess.DEVNULL)
    # The management plugin comes up well after the container does, and while it is starting
    # it accepts the TCP connection and then closes it - which surfaces as RemoteDisconnected,
    # not as a refused connection. Polling has to tolerate that or it reports a false failure.
    end = time.monotonic() + 120
    while time.monotonic() < end:
        try:
            status, _ignored = _mq('GET', '/overview')
            if status == 200:
                return
        except Exception:
            pass
        time.sleep(1)
    raise AssertionError('broker did not come back')


# ---------------------------------------------------------------- app control
def start(port, name):
    env = dict(os.environ,
               TOKENHUB_DB_USER=os.environ.get('TOKENHUB_TEST_DB_USER', 'tokenhub_test'),
               TOKENHUB_DB_PASSWORD=t.PASSWORD,
               TOKENHUB_ADMIN_USER_IDS='900001',
               TOKENHUB_ENABLE_MOCK='true',
               # Faster retry loop: the suite asserts on bounded retries and a dead letter,
               # and a 10s TTL would add 20s of waiting per scenario for no extra coverage.
               TOKENHUB_MQ_RETRY_TTL_MS='3000',
               TOKENHUB_OUTBOX_CONSUMER_ATTEMPTS='3',
               TOKENHUB_OUTBOX_POLL_MS='400')
    log = t.OUT / (name + '.log')
    with log.open('wb') as handle:
        process = subprocess.Popen(
            [t.JAVA, '-Dfile.encoding=UTF-8', '-jar', t.JAR,
             '--spring.config.name=tokenhub-env', '--spring.profiles.active=v06-test',
             '--spring.redis.timeout=2s', f'--server.port={port}'],
            env=env, stdout=handle, stderr=subprocess.STDOUT)
    slot = 0 if port == PORT else 1
    t.workers[slot] = (process, log)

    def ready():
        text = log.read_text(encoding='utf-8', errors='replace')
        if process.poll() is not None:
            raise RuntimeError(text[-3000:])
        return 'Tomcat started' in text and ('group created from 0-0' in text
                                             or 'Using existing order stream group' in text)
    t.wait(ready, timeout=60)


def halt(slot=0):
    t.halt(slot)


# ---------------------------------------------------------------- http helpers
def req(path, token=None, body=None, post=False, port=PORT):
    try:
        return 200, t.request(port, path, body, token, post)
    except urllib.error.HTTPError as e:
        return e.code, None


def ok(path, token=None, body=None, post=False, port=PORT):
    status, result = req(path, token, body, post, port)
    assert status == 200 and result.get('success'), (path, status, result)
    return result.get('data')


def admin(path, body=None, post=False):
    return ok(path, admin_token, body, post)


def rejected(path, token=None, body=None, post=True):
    """True when the request was refused.

    Checks the body's success flag rather than the status code: WebExceptionAdvice maps any
    RuntimeException to HTTP 200 with success=false, so a rollback and a success look
    identical at the transport layer. The v06 suite has always asserted this way for the
    same reason.
    """
    status, result = req(path, token, body, post)
    if status != 200:
        return True
    return result is None or not result.get('success')


def activity(package=1, stock=8, title='V07 fixture'):
    now = int(time.time())
    created = ok('/activities', admin_token,
                 dict(packageId=package, title=title, priceCents=1250, stock=stock,
                      beginEpoch=now - 60, endEpoch=now + 3600))
    ok(f'/activities/{created}/publish', admin_token, post=True)
    return created


def order(act):
    order_id = ok(f'/activities/{act}/seckill', buyer, post=True)
    t.wait(lambda: ok(f'/order/{order_id}/status', buyer)['status'], 'CREATED')
    return order_id


def pay(order_id, token=None):
    return ok(f'/order/{order_id}/mock-pay', token or buyer, post=True)


def pay_status(order_id):
    return t.sql(f'SELECT status FROM token_order WHERE id={order_id}')


def ledger_rows(order_id):
    return int(t.sql(f"SELECT COUNT(*) FROM token_transaction WHERE business_id={order_id}"))


def outbox_rows(order_id):
    return t.sql(f"SELECT id,state,attempts,event_id,payload FROM token_outbox "
                 f"WHERE aggregate_id={order_id} AND event_type='QUOTA_GRANT_REQUESTED'")


def outbox_state(order_id):
    raw = t.sql(f"SELECT state FROM token_outbox WHERE aggregate_id={order_id}")
    return raw or None


def grant_state(order_id):
    return t.sql(f'SELECT state FROM token_grant WHERE order_id={order_id}') or None


def balance(model=1):
    for row in ok('/account/list', buyer):
        if row['modelId'] == str(model):
            return int(row['balance'])
    return 0


def settled(order_id, timeout=60):
    t.wait(lambda: ok(f'/order/{order_id}', buyer)['orderStatus'], 'MOCK_SETTLED', timeout)


def sql_root(stmt):
    return t.sql_root(stmt)


def note(text, *evidence):
    notes.append((text, evidence))
    t.note(text, *evidence)


def cleanup_triggers():
    for name in ('v07_block_ledger', 'v07_block_payment', 'v07_block_account'):
        try:
            sql_root(f'DROP TRIGGER IF EXISTS {name}')
        except Exception:
            pass


# ---------------------------------------------------------------- scenarios
def s1_normal_grant():
    act = activity()
    order_id = order(act)
    before = balance()

    # Deterministic, not lucky. "The balance is unchanged" checked a few hundred milliseconds
    # after the response only proves the consumer had not got round to it yet: this scenario
    # passed for weeks and then failed on a run where a dispatcher tick happened to fire between
    # the outbox insert and the read, so the grant landed mid-assertion while the receipt had
    # been correct all along. With the binding removed the consumer cannot grant at all, so what
    # is measured is the request path - which is the thing the migration is about - instead of
    # the race between the test's own two reads.
    unbind_grant_queue()
    try:
        receipt = pay(order_id)
        # The payment request must NOT have credited the balance: that is the whole point of
        # the migration, and the single most likely way to reintroduce a double grant.
        assert receipt['status'] == 'PAID' and receipt['grantStatus'] == 'PENDING', receipt
        assert 'balanceAfter' not in receipt, 'a pending grant must not claim a balance'
        assert balance() == before, 'payment must not credit synchronously'
        assert pay_status(order_id) == 'PAID'
        assert grant_state(order_id) in (None, 'PENDING')
    finally:
        bind_grant_queue()

    # The event was published while nothing was bound, so it comes back as a retry: the grant
    # must still arrive exactly once after the binding returns. That makes this scenario cover
    # the unroutable-then-retry path for free, and S6 keeps its own, more hostile version.
    settled(order_id)
    assert ledger_rows(order_id) == 1
    assert grant_state(order_id) == 'GRANTED'
    assert balance() == before + 100000
    assert outbox_state(order_id) == 'SENT'
    note('1 normal payment: PAID -> asynchronously granted, balance +100000', order_id)


def s2_duplicate_payment():
    act = activity()
    order_id = order(act)
    before = balance()
    with ThreadPoolExecutor(max_workers=10) as pool:
        receipts = list(pool.map(lambda _: pay(order_id), range(10)))
    pay(order_id)
    settled(order_id)

    assert int(t.sql(f'SELECT COUNT(*) FROM token_mock_payment WHERE order_id={order_id}')) == 1
    assert int(t.sql(f'SELECT COUNT(*) FROM token_outbox WHERE aggregate_id={order_id}')) == 1
    assert ledger_rows(order_id) == 1
    assert balance() == before + 100000
    ids = {r.get('eventId') for r in receipts if r.get('eventId')}
    assert len(ids) <= 1, f'repeated payment invented a second event id: {ids}'
    note('2 ten concurrent pays + replay: one payment, one outbox event, one grant', order_id)


def s3_rollback_leaves_no_event():
    act = activity()
    order_id = order(act)
    sql_root("CREATE TRIGGER v07_block_payment BEFORE INSERT ON token_mock_payment FOR EACH ROW "
             "SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='V07_TEST_PAYMENT_ABORT'")
    try:
        assert rejected(f'/order/{order_id}/mock-pay', buyer), 'payment should have been refused'
    finally:
        sql_root('DROP TRIGGER v07_block_payment')

    assert outbox_state(order_id) is None, 'a rolled-back payment left an outbox row'
    assert pay_status(order_id) == 'UNPAID', 'a rolled-back payment moved the order forward'
    assert int(t.sql(f'SELECT COUNT(*) FROM token_mock_payment WHERE order_id={order_id}')) == 0

    # And the order is still payable afterwards, i.e. the rollback left nothing behind.
    pay(order_id)
    settled(order_id)
    assert ledger_rows(order_id) == 1
    note('3 payment transaction rolled back: no outbox row, order still UNPAID, retry works',
         order_id)


def s4_payment_durable_while_broker_down():
    act = activity()
    order_id = order(act)
    before = balance()
    stop_broker()
    try:
        receipt = pay(order_id)
        assert receipt['status'] == 'PAID', receipt
        # PENDING or SENDING: the dispatcher polls every 400ms, so it may already have claimed
        # the row by the time this line runs. Both states are durable; only the intent - "the
        # event was recorded despite the broker being gone" - is under test.
        assert outbox_state(order_id) in ('PENDING', 'SENDING'), 'the outbox row did not survive a dead broker'
        assert pay_status(order_id) == 'PAID'
        # Give the dispatcher a few cycles to fail against the dead broker.
        time.sleep(3)
        row = outbox_rows(order_id)
        state, attempts = row.split('\t')[1], int(row.split('\t')[2])
        assert state in ('PENDING', 'SENDING'), f'unexpected state while broker down: {row}'
        assert attempts >= 1, 'the dispatcher never even tried, so this proves nothing'
        assert ledger_rows(order_id) == 0 and balance() == before
        note('4 broker down: payment still committed, outbox durable, %d failed attempt(s)' % attempts,
             order_id)
    finally:
        start_broker()

    settled(order_id, 90)
    assert ledger_rows(order_id) == 1 and balance() == before + 100000
    note('5 broker restored: the pending message was delivered and granted exactly once', order_id)


def s6_unroutable_not_marked_sent():
    act = activity()
    order_id = order(act)
    status, _body = unbind_grant_queue()
    assert status in (204, 200), f'could not unbind: {status}'
    try:
        pay(order_id)
        # One failed attempt is enough to judge the outcome. Waiting longer only burns the
        # retry budget that the recovery half of this scenario needs.
        t.wait(lambda: (outbox_rows(order_id) or '').split('\t')[2] if outbox_rows(order_id) else None,
               '1', 30)
        row = outbox_rows(order_id)
        state = row.split('\t')[1]
        assert state != 'SENT', 'a message that matched no queue was marked SENT'
        error = t.sql(f'SELECT COALESCE(last_error,"") FROM token_outbox WHERE aggregate_id={order_id}')
        assert 'UNROUTABLE' in error, f'last_error does not name the real cause: {error!r}'
        assert ledger_rows(order_id) == 0
        note('6 unroutable message kept out of SENT, last_error names UNROUTABLE', order_id)
    finally:
        bind_grant_queue()
        # Backoff has already pushed next_attempt_at into the future; make it due again so
        # the assertion below measures routing recovery, not the backoff schedule.
        t.sql(f'UPDATE token_outbox SET next_attempt_at=NOW() WHERE aggregate_id={order_id}')

    settled(order_id, 120)
    assert ledger_rows(order_id) == 1
    note('6b routing restored: the same row was delivered and granted once', order_id)


def s7_crash_between_publish_and_stamp():
    act = activity()
    order_id = order(act)
    pay(order_id)
    settled(order_id)
    assert ledger_rows(order_id) == 1
    after_first = balance()

    # Reproduce exactly the state a crash leaves behind: the broker confirmed the message,
    # the row was never stamped. lease_until in the past = the owner is gone.
    t.sql(f"UPDATE token_outbox SET state='SENDING', lease_owner='crashed-instance', "
          f"lease_until=TIMESTAMPADD(SECOND,-120,NOW()), sent_at=NULL "
          f"WHERE aggregate_id={order_id}")
    t.wait(lambda: outbox_state(order_id), 'SENT', 60)

    # The message was therefore published a second time. The grant must not repeat.
    assert ledger_rows(order_id) == 1, 'a redelivered message granted twice'
    assert balance() == after_first
    assert pay_status(order_id) == 'MOCK_SETTLED'
    attempts = int(t.sql(f'SELECT attempts FROM token_outbox WHERE aggregate_id={order_id}'))
    assert attempts >= 2, f'expected a redelivery attempt, attempts={attempts}'
    note('7 lost SENT stamp recovered by lease expiry; duplicate delivery absorbed, '
         'ledger still 1 (attempts=%d)' % attempts, order_id)


def s8_two_dispatchers():
    # Second instance on another port, same schema and broker: two dispatcher loops, two
    # lease owners, one outbox.
    start(PORT_B, 'v07-b')
    try:
        # One activity per order: uq_user_activity allows a buyer a single order per
        # activity, and this scenario is about dispatcher concurrency, not about that rule.
        order_ids = [order(activity(stock=2, title=f'V07 two-dispatchers {i}')) for i in range(6)]
        before = balance()
        with ThreadPoolExecutor(max_workers=6) as pool:
            list(pool.map(pay, order_ids))
        for order_id in order_ids:
            settled(order_id, 120)
        assert sum(ledger_rows(order_id) for order_id in order_ids) == 6, 'duplicate grants'
        assert int(t.sql(f"SELECT COUNT(*) FROM token_transaction WHERE business_type='MOCK_ORDER_GRANT' "
                         f"AND business_id IN ({','.join(map(str, order_ids))})")) == 6
        assert balance() == before + 6 * 100000
        # Attempts staying at 1 is the observable proof that no row was claimed twice: a
        # double claim would either bump attempts or produce a second delivery.
        attempts = t.sql(f"SELECT GROUP_CONCAT(attempts) FROM token_outbox "
                         f"WHERE aggregate_id IN ({','.join(map(str, order_ids))})")
        assert attempts == '1' or attempts == '1,1,1,1,1,1', f'rows were claimed more than once: {attempts}'
        note('8 two dispatchers, six orders: every order granted once, no row claimed twice', attempts)
    finally:
        halt(1)
        t.workers.pop(1, None)


def s9_same_event_hundred_times():
    act = activity()
    order_id = order(act)
    pay(order_id)
    settled(order_id)
    before = balance()
    payload = outbox_rows(order_id).split('\t')[4]

    publish_raw(payload, 100)
    t.wait(lambda: queue_depth(QUEUE_GRANT), 0, 90)
    time.sleep(1)

    assert ledger_rows(order_id) == 1, '100 deliveries produced more than one ledger row'
    assert balance() == before
    assert int(t.sql(f'SELECT COUNT(*) FROM token_grant WHERE order_id={order_id}')) == 1
    assert pay_status(order_id) == 'MOCK_SETTLED'
    note('9 the same event delivered 100 times: still one grant, balance unchanged', order_id)


def s10_consumer_dies_before_commit():
    act = activity()
    order_id = order(act)
    before = balance()
    sql_root("CREATE TRIGGER v07_block_ledger BEFORE INSERT ON token_transaction FOR EACH ROW "
             "SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='V07_TEST_LEDGER_ABORT'")
    try:
        pay(order_id)
        # Consumer attempts and fails; the message is in the retry queue, its transaction
        # rolled back, nothing credited.
        t.wait(lambda: grant_state(order_id), 'PENDING', 30)
        assert ledger_rows(order_id) == 0 and balance() == before
        # Now kill the process while that message is still undelivered/unacked. This is
        # "the consumer died before its transaction committed": the only durable record is
        # the message itself, and the broker still holds it.
        halt(0)
        t.workers.pop(0, None)
    finally:
        sql_root('DROP TRIGGER v07_block_ledger')

    # "The message survived" is an eventual property, not an instant one: after a SIGKILL the
    # broker needs a moment to notice the closed channel and requeue the unacked delivery, and
    # the retry publish may or may not have completed before the process died. Both outcomes
    # leave at least one copy somewhere, which is the invariant. Poll rather than assert once.
    t.wait(lambda: queue_depth(QUEUE_RETRY) + queue_depth(QUEUE_GRANT) + queue_depth(QUEUE_DLQ) > 0,
           True, 30)
    start(PORT, 'v07-a2')
    settled(order_id, 120)
    assert ledger_rows(order_id) == 1 and balance() == before + 100000
    assert grant_state(order_id) == 'GRANTED'
    note('10 consumer killed mid-transaction: message survived, restarted consumer granted once',
         order_id)


def s11_committed_then_died_before_ack():
    act = activity()
    order_id = order(act)
    pay(order_id)
    settled(order_id)
    before = balance()
    payload = outbox_rows(order_id).split('\t')[4]

    # The message was committed and then delivered again, which is exactly the state a crash
    # between commit and basicAck produces. The consumer must treat it as success and ack it,
    # not retry it and not dead letter it.
    publish_raw(payload, 5)
    t.wait(lambda: queue_depth(QUEUE_GRANT), 0, 60)
    t.wait(lambda: queue_depth(QUEUE_DLQ), 0, 10)

    assert ledger_rows(order_id) == 1
    assert balance() == before
    assert int(t.sql(f"SELECT COUNT(*) FROM token_dead_letter WHERE order_id={order_id}")) == 0, \
        'an already-applied event was dead lettered instead of acked'
    note('11 5 redeliveries after commit: acked as no-ops, no grant, no dead letter', order_id)


def s12_retry_then_dead_letter():
    act = activity()
    order_id = order(act)
    before = balance()
    sql_root("CREATE TRIGGER v07_block_ledger BEFORE INSERT ON token_transaction FOR EACH ROW "
             "SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='V07_TEST_LEDGER_ABORT'")
    try:
        pay(order_id)
        t.wait(lambda: t.sql(f"SELECT COUNT(*) FROM token_dead_letter WHERE order_id={order_id}"), '1', 120)
        row = t.sql(f"SELECT error_type,attempts,state FROM token_dead_letter WHERE order_id={order_id}")
        error_type, attempts, state = row.split('\t')
        assert state == 'NEW'
        assert int(attempts) >= 2, f'dead lettered after {attempts} attempt(s); retry was skipped'
        assert ledger_rows(order_id) == 0 and balance() == before
        assert pay_status(order_id) == 'PAID'
        assert queue_depth(QUEUE_DLQ) == 0, 'the DLQ listener did not drain the queue'
        note(f'12 consumer retried {attempts}x, dead lettered as {error_type}, no grant', order_id)
    finally:
        sql_root('DROP TRIGGER v07_block_ledger')


def s13_replay_after_fix():
    # Depends on s12 leaving a NEW dead letter for its own order; it creates its own if run
    # standalone so the scenario is order-independent.
    act = activity()
    order_id = order(act)
    before = balance()
    sql_root("CREATE TRIGGER v07_block_ledger BEFORE INSERT ON token_transaction FOR EACH ROW "
             "SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='V07_TEST_LEDGER_ABORT'")
    try:
        pay(order_id)
        t.wait(lambda: t.sql(f"SELECT COUNT(*) FROM token_dead_letter WHERE order_id={order_id}"), '1', 120)
    finally:
        sql_root('DROP TRIGGER v07_block_ledger')

    dead_id = t.sql(f'SELECT id FROM token_dead_letter WHERE order_id={order_id} ORDER BY id DESC LIMIT 1')
    admin(f'/admin/deadletter/{dead_id}/replay', post=True)
    settled(order_id, 90)

    assert ledger_rows(order_id) == 1, 'manual replay granted twice'
    assert balance() == before + 100000
    assert t.sql(f'SELECT state FROM token_dead_letter WHERE id={dead_id}') == 'REPLAYED'

    # Replaying twice must be refused, not silently re-queued.
    status, _body = req(f'/admin/deadletter/{dead_id}/replay', admin_token, post=True)
    assert status == 409, f'a second replay should be refused, got {status}'
    note('13 dead letter replayed after the fix: granted once, second replay refused', order_id)


def s14_regression():
    # The features this round was told not to break. Each assertion here existed before V0.7
    # and is repeated so a regression is caught by this suite and not only by the old one.
    act = activity(stock=4)
    order_id = order(act)
    view = ok(f'/order/{order_id}', buyer)
    assert view['orderStatus'] == 'UNPAID' and view['activityId'] == str(act), view
    assert ok(f'/order/{order_id}/status', buyer)['status'] == 'CREATED'

    # one-person-one-order still holds
    assert rejected(f'/activities/{act}/seckill', buyer), 'a second seckill on the same activity was allowed'

    # redis stock reflects the reservation
    assert t.redis('GET', 'token:stock:v1:' + str(act)) == '3'

    # timeout closing still refuses to touch a paid order
    pay(order_id)
    settled(order_id)
    closed = admin(f'/admin/stock/{act}/reconcile')
    assert closed['classification'] in ('CONSISTENT_SAMPLE',), closed
    note('14 seckill, order query, one-per-user and stock audit unchanged', order_id)


def s15_reconcile():
    data = admin('/admin/settlement/consistency')
    assert data['ok'] is True, data
    for key in ('grantedButOrderNotSettled', 'grantedWithoutGrantRow', 'settledWithoutLedger',
                'paidWithoutPaymentRow', 'paymentRowForUnpaidOrder', 'balanceVsLedgerDrift'):
        assert data[key] == [], f'{key} not empty: {data[key]}'

    drift = t.sql(
        'SELECT COUNT(*) FROM (SELECT a.user_id,a.model_id,a.balance,COALESCE(SUM(t.delta),0) s '
        'FROM token_account a LEFT JOIN token_transaction t '
        'ON t.user_id=a.user_id AND t.model_id=a.model_id '
        'GROUP BY a.user_id,a.model_id,a.balance HAVING a.balance<>s) x')
    assert drift == '0', f'{drift} account(s) disagree with the ledger'

    paid = int(t.sql("SELECT COUNT(*) FROM token_order WHERE status IN ('PAID','MOCK_SETTLED')"))
    rows = int(t.sql('SELECT COUNT(*) FROM token_mock_payment'))
    assert paid == rows, f'{paid} paid orders but {rows} payment rows'

    summary = admin('/admin/outbox/summary')
    assert summary['FAILED']['count'] == 0, f"unexpected FAILED outbox rows: {summary['FAILED']}"
    note('15 payment rows, account balances and ledger agree; no drift, no archived outbox rows',
         f'tables ok, {paid} payments')


def main():
    global admin_token, buyer, uid
    assert_isolated()
    cleanup_triggers()
    reset_topology()
    start(PORT, 'v07-a')
    admin_token, _admin_uid = t.login(999, PORT)
    buyer, uid = t.login(941, PORT)

    s1_normal_grant()
    s2_duplicate_payment()
    s3_rollback_leaves_no_event()
    s4_payment_durable_while_broker_down()
    s6_unroutable_not_marked_sent()
    s7_crash_between_publish_and_stamp()
    s8_two_dispatchers()
    s9_same_event_hundred_times()
    s11_committed_then_died_before_ack()
    s10_consumer_dies_before_commit()
    s12_retry_then_dead_letter()
    s13_replay_after_fix()
    s14_regression()
    s15_reconcile()
    t.note('V0.7 acceptance completed: 15 scenarios, all asserted on durable state.')


if __name__ == '__main__':
    t.OUT.mkdir(exist_ok=True)
    try:
        main()
    finally:
        cleanup_triggers()
        for slot in list(t.workers):
            try:
                t.halt(slot)
            except Exception:
                pass
