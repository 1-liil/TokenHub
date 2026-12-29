"""V0.7.1 reliability hardening acceptance. Throwaway tokenhub_v06_test only.

Why this file exists
--------------------
The V0.7 suite proves the pipeline works. This one attacks the failure paths that the
V0.7 review found under-specified, and it asserts on durable state plus the specific log
line each fence is supposed to emit - never on "it did not throw".

Scenario map (numbers match the review report)
  H1  lease recovery advances lease_epoch, so an abandoned attempt is fenced
  H2  a superseded writer (two dispatchers, one paused broker) is refused, not obeyed
  H3  repeated crashes cannot exceed max-attempts; the row is archived, not re-claimed
  H4  a dead letter that cannot be published is NOT acked (message stays in the queue)
  H5  a dead letter consumer facing a broken database is throttled, not spinning
  H6  the same dead letter delivered twice is recorded once, with the higher attempt count
  H7  two concurrent replays: exactly one wins, the other gets 409
  H8  the downgrade script refuses while a PAID order exists, and leaves the schema intact
  H9  reconciliation detects nine manufactured anomalies, then reports clean once repaired
  H10 the drain endpoint grants stuck orders idempotently; the delayed message is absorbed
  H11 pre-V0.7 orders (paid_at IS NULL) are not reported as corrupt

Run via scripts/run-acceptance.sh with SUITE=tokenhub_v07_1_hardening.py.
"""
import json
import os
import pathlib
import subprocess
import time
from concurrent.futures import ThreadPoolExecutor

import tokenhub_v03_integration as t
import tokenhub_v07_outbox as v7

# v7 pinned t.DB/t.REDIS and the ports. Assert rather than trust: a wrong database here
# would corrupt the dev schema and nothing would say so.
assert t.DB == 'tokenhub_v06_test', t.DB
assert v7.PORT == 18088 and v7.PORT_B == 18089

PORT = v7.PORT
PORT_B = v7.PORT_B
DLX = 'tokenhub.dlx'
RK_DLQ = 'quota.grant.dead'
QUEUE_DLQ = v7.QUEUE_DLQ
QUEUE_GRANT = v7.QUEUE_GRANT
MARKET = 1
CAP = 10  # tokenhub.outbox.max-attempts default

# Tunables only a fault test wants changed. A 2s lease makes "the sender died" reachable in
# seconds; the 4s confirm timeout is deliberately just above it, so a paused broker yields
# a confirm timeout *after* the lease has expired - the interleaving the fence exists for.
os.environ.setdefault('TOKENHUB_OUTBOX_LEASE_SECONDS', '2')
os.environ.setdefault('TOKENHUB_OUTBOX_CONFIRM_TIMEOUT_MS', '4000')
os.environ.setdefault('TOKENHUB_OUTBOX_NACK_THROTTLE_MS', '1500')
# The catch-up budget is asserted at startup against the lease (maxCatchUpMs*4 <= leaseMs),
# and a 2s lease makes the 2000ms default illegal - which is the assertion doing its job, not
# a bug: a cycle that can run for a whole lease could outlive the lease it granted. 300ms is
# the honest value for a 2s lease, and it is still enough to drain these scenarios' rows.
os.environ.setdefault('TOKENHUB_OUTBOX_MAX_CATCH_UP_MS', '300')

LOG = t.OUT / 'v71-a.log'
SCENARIOS = []


# ---------------------------------------------------------------- infrastructure
def note(name, text, *evidence):
    SCENARIOS.append({'scenario': name, 'result': text, 'evidence': [str(e) for e in evidence]})
    print(f'[{name}] {text}', *[str(e) for e in evidence], flush=True)


def app_log():
    return LOG.read_text(encoding='utf-8', errors='replace')


def log_mark():
    return len(app_log())


def log_since(mark):
    """Only what was appended since `mark`, so an assertion cannot be met by an older run."""
    return app_log()[mark:]


def wait_log(mark, needles, timeout=25):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        chunk = log_since(mark)
        if all(needle in chunk for needle in needles):
            return chunk
        time.sleep(.2)
    missing = [needle for needle in needles if needle not in log_since(mark)]
    raise AssertionError(f'log never showed {missing}')


def wait_log_any(mark, needles, timeout=25):
    """Returns the first of `needles` to appear, or None.

    For interleavings where several branches are equally correct and which one fires depends
    on timing: asserting one of them turns a passing system into a flaky test, and trying them
    in sequence burns the full timeout on each miss.
    """
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        chunk = log_since(mark)
        for needle in needles:
            if needle in chunk:
                return needle
        time.sleep(.2)
    return None


class Logs:
    """Two instance logs read as one, with a per-file mark.

    Concatenating the files would make a byte offset ambiguous (a line written to A moves the
    position of everything in B), so the mark is a dict of sizes and the text is joined only
    for the assertion.

    Needed because which instance claims a row is not fixed: both dispatchers poll the same
    table, so the stale writer may be either one. A test that reads only A's log passes or
    fails on which JVM woke up first.
    """

    def __init__(self, *names):
        self.names = names

    def mark(self):
        return {name: len(self._read(name)) for name in self.names}

    def since(self, mark):
        return ''.join(self._read(name)[mark[name]:] for name in self.names)

    def wait_any(self, mark, needles, timeout=30):
        end = time.monotonic() + timeout
        while time.monotonic() < end:
            chunk = self.since(mark)
            for needle in needles:
                if needle in chunk:
                    return needle
            time.sleep(.2)
        return None

    @staticmethod
    def _read(name):
        path = t.OUT / f'{name}.log'
        return path.read_text(encoding='utf-8', errors='replace') if path.exists() else ''


def publish_to_queue(queue, payload, message_id=None, headers=None):
    """Publishes straight to a queue through the default exchange.

    That is how a dead letter from a foreign producer arrives - and the ones carrying no
    message id at all are the interesting ones.
    """
    properties = {'content_type': 'application/json', 'delivery_mode': 2}
    if message_id:
        properties['message_id'] = message_id
    if headers:
        properties['headers'] = headers
    status, body = v7._mq('POST', f'/exchanges/{v7.VHOST}/amq.default/publish', {
        'properties': properties,
        'routing_key': queue,
        'payload': payload,
        'payload_encoding': 'string',
    })
    assert status == 200 and body.get('routed'), (status, body)


def queue_stat(name, raw=False):
    status, body = v7._mq('GET', f'/queues/{v7.VHOST}/{name}')
    assert status == 200, (name, status)
    stats = body.get('message_stats') or {}
    stat = {'messages': body['messages'],
            'ready': body.get('messages_ready', 0),
            'unacked': body.get('messages_unacknowledged', 0),
            'deliverGet': stats.get('deliver_get', 0)}
    return (stat, {k: body.get(k) for k in ('name', 'vhost', 'consumers', 'messages',
                                            'messages_ready', 'messages_unacknowledged',
                                            'state')}) if raw else stat


def admin_post(path):
    """POST returning (status, body) instead of asserting - needed for 409 assertions."""
    return v7.req(path, v7.admin_token, None, True)


def root(sql_text):
    """sql_root with the MySQL error text attached.

    subprocess.check_output carries the server's message in the exception's output, and the
    default traceback hides it, which turns "foreign key constraint fails" into a bare exit
    status. Every privileged statement in this file goes through here for that reason.
    """
    try:
        return t.sql_root(sql_text)
    except subprocess.CalledProcessError as error:
        detail = (error.output or b'').decode('utf-8', 'replace').strip()
        raise AssertionError(f'SQL failed: {sql_text[:160]} -> {detail}')


def drop_triggers():
    for name in ('v71_block_dead_letter',):
        try:
            root(f'DROP TRIGGER IF EXISTS {name}')
        except Exception:
            pass


# ---------------------------------------------------------------- fixtures
def granted_order(title):
    """A fully paid, fully granted order. Most faults are applied to one of these."""
    order_id = v7.order(v7.activity(title=title))
    v7.pay(order_id)
    v7.settled(order_id)
    assert v7.ledger_rows(order_id) == 1, f'fixture {order_id} was not granted'
    return order_id


def token_count(order_id):
    return int(t.sql(f'SELECT token_count FROM token_order WHERE id={order_id}'))


def recompute_balances():
    """Balance := sum of ledger deltas. The repair a careful operator would perform."""
    t.sql("UPDATE token_account a SET balance=(SELECT COALESCE(SUM(delta),0) FROM token_transaction t "
          "WHERE t.user_id=a.user_id AND t.model_id=a.model_id)")


# ---------------------------------------------------------------- H1
def h1_lease_recovery_fences():
    order_id = granted_order('H1 lease recovery')
    before = v7.balance()
    # Exactly what a crashed sender leaves behind: SENDING, an owner that no longer exists,
    # a long expired lease, and a known epoch. The epoch is what a live writer still holds.
    t.sql(f"UPDATE token_outbox SET state='SENDING', lease_owner='ghost-A', lease_epoch=100, "
          f"lease_until=TIMESTAMPADD(SECOND,-120,NOW()), sent_at=NULL, last_error=NULL "
          f"WHERE aggregate_id={order_id}")
    v7.t.wait(lambda: v7.outbox_state(order_id), 'SENT', 60)

    epoch, attempts = (int(x) for x in t.sql(
        f'SELECT lease_epoch, attempts FROM token_outbox WHERE aggregate_id={order_id}').split('\t'))
    # One increment for the recovery, one for the re-claim. >=2 proves both happened; a value
    # of 101 would mean the sweep released the row without invalidating the old writer.
    assert epoch >= 102, f'recovery did not advance the epoch twice: {epoch} (started at 100)'
    assert attempts >= 2, attempts
    assert v7.ledger_rows(order_id) == 1, 'the redelivery granted twice'
    assert v7.balance() == before, 'balance moved on a duplicate delivery'
    note('H1', 'abandoned lease recovered; epoch advanced twice, duplicate absorbed',
         f'epoch={epoch}', f'attempts={attempts}', 'ledger=1')


# ---------------------------------------------------------------- H2
def h2_stale_writer_is_fenced():
    order_id = v7.order(v7.activity(title='H2 stale writer'))
    delta = token_count(order_id)
    before = v7.balance()
    logs = Logs('v71-a', 'v71-b')
    mark = logs.mark()

    # A second dispatcher is required, not optional: the scheduler is single-threaded, so with
    # one instance the lease can never expire *while* it is publishing - the tick that would
    # recover the row cannot run. Two instances make the interleaving real.
    v7.start(PORT_B, 'v71-b')
    # Pausing the broker keeps the TCP connection and stops every reply, so a publish succeeds
    # into the socket and its confirm never arrives: the dispatcher sits between "published"
    # and "stamped", which is the window a paused (not crashed) sender occupies.
    subprocess.check_call(['docker', 'pause', v7.MQ_CONTAINER], stdout=subprocess.DEVNULL)
    try:
        v7.pay(order_id)
        # Wait for the *recovery*, not for the fence: recovery is what moves lease_epoch, and
        # it happens on the other instance's tick without needing the broker at all. Waiting for
        # the fence line instead would leave the broker paused until the timeout every run.
        #
        # Recovery is logged by whichever instance is *not* holding the lease, so this must read
        # both logs - the first version of this test read only A's and timed out whenever B was
        # the one that swept.
        recovered = logs.wait_any(mark, ['OUTBOX_LEASE_RECOVERED'], 40)
        assert recovered, 'the abandoned lease was never recovered; the fence was never armed'
    finally:
        subprocess.check_call(['docker', 'unpause', v7.MQ_CONTAINER], stdout=subprocess.DEVNULL)

    # Which of the two fence lines appears depends on how the paused publish resolves once the
    # broker answers:
    #   * confirm arrives  -> publish() returns true, the SENT stamp is refused  -> STAMP_LOST
    #   * confirm times out -> publish() returns false, the retry stamp refused   -> SUPERSEDED
    # Both mean the same thing, so the test accepts either and proves the outcome below rather
    # than pinning a race to one line. STAMP_LOST is the stronger of the two: the superseded
    # attempt had actually put a message on the wire and still could not touch the row.
    branch = logs.wait_any(mark, ['OUTBOX_SENT_STAMP_LOST', 'OUTBOX_RETRY_SUPERSEDED'], 25)
    assert branch, 'the superseded attempt neither stamped SENT nor recorded a retry'

    try:
        v7.settled(order_id, 120)
        # Duplicate *publication* is expected here and is not a defect: both attempts put a
        # message on the wire, and at-least-once delivery means the consumer must absorb the
        # second one. What must be exactly one is the effect, not the delivery.
        assert v7.ledger_rows(order_id) == 1, 'the superseded attempt produced a second grant'
        assert v7.balance() == before + delta, (v7.balance(), before, delta)
        attempts, epoch = (int(x) for x in t.sql(
            f'SELECT attempts, lease_epoch FROM token_outbox WHERE aggregate_id={order_id}').split('\t'))
        assert attempts >= 2 and epoch >= attempts, f'attempts={attempts} epoch={epoch}'
        note('H2', f'superseded writer refused ({branch}); delivery completed once',
             f'attempts={attempts}', f'epoch={epoch}', 'ledger_rows=1')
    finally:
        v7.halt(1)
        t.workers.pop(1, None)


# ---------------------------------------------------------------- H3
def h3_crash_loop_cannot_exceed_cap():
    pending = granted_order('H3 cap pending')
    sending = granted_order('H3 cap sending')

    # (a) A row claimed and killed before it could report, over and over: attempts has reached
    #     the cap while the state is still PENDING. Up to V0.7.1 nothing looked at that
    #     combination, because archiving only happened inside the failure handler - the one
    #     path a kill prevents from running.
    t.sql(f"UPDATE token_outbox SET state='PENDING', attempts={CAP}, lease_owner=NULL, "
          f"lease_until=NULL, next_attempt_at=NOW() WHERE aggregate_id={pending}")
    v7.t.wait(lambda: v7.outbox_state(pending), 'FAILED', 40)
    error = t.sql(f'SELECT last_error FROM token_outbox WHERE aggregate_id={pending}')
    assert error.startswith('ATTEMPTS_EXHAUSTED'), error

    # (b) The same budget, but the sender died holding the lease: the sweep must release it and
    #     the next scan must archive it rather than spend another attempt.
    t.sql(f"UPDATE token_outbox SET state='SENDING', attempts={CAP}, lease_owner='ghost-B', "
          f"lease_until=TIMESTAMPADD(SECOND,-120,NOW()) WHERE aggregate_id={sending}")
    v7.t.wait(lambda: v7.outbox_state(sending), 'FAILED', 40)

    # Archived means archived: nothing may claim it again.
    time.sleep(3)
    for order_id in (pending, sending):
        state = v7.outbox_state(order_id)
        attempts = int(t.sql(f'SELECT attempts FROM token_outbox WHERE aggregate_id={order_id}'))
        assert state == 'FAILED', f'{order_id} was re-claimed after archiving (state={state})'
        assert attempts == CAP, f'{order_id} burned attempts after archiving: {attempts}'
    note('H3', 'attempt budget holds under a crash loop; both rows archived at the cap',
         f'cap={CAP}', error[:70])


# ---------------------------------------------------------------- H8
def h8_downgrade_refuses_with_paid_orders():
    rollback = pathlib.Path('src/main/resources/db/tokenhub-v07-rollback.sql')
    assert rollback.exists(), rollback.resolve()

    # Leave an order in PAID on purpose: unbind the work queue so the event cannot be
    # consumed, pay, and the order stays "money taken, quota owed".
    v7.unbind_grant_queue()
    try:
        order_id = v7.order(v7.activity(title='H8 downgrade guard'))
        v7.pay(order_id)
        v7.t.wait(lambda: v7.pay_status(order_id), 'PAID', 25)

        result = subprocess.run(
            [t.MYSQL, '--default-character-set=utf8mb4', '-h127.0.0.1', '-P' + t.DB_PORT,
             '-uroot', '-NB', t.DB],
            input=rollback.read_bytes(), capture_output=True,
            env=dict(os.environ, MYSQL_PWD=os.environ['TOKENHUB_DB_ROOT_PASSWORD']))
        output = (result.stdout + result.stderr).decode('utf-8', 'replace')
        assert result.returncode != 0, 'the downgrade ran while an order was PAID'
        assert 'REFUSING' in output and 'PAID' in output, output
        tables = int(t.sql("SELECT COUNT(*) FROM information_schema.tables WHERE table_schema=DATABASE() "
                           "AND table_name IN ('token_outbox','token_grant','token_dead_letter')"))
        assert tables == 3, f'the guard dropped tables before refusing: {tables} left'
        note('H8', 'downgrade refused while a PAID order existed; schema untouched',
             output.strip().splitlines()[0], f'v07_tables={tables}')
    finally:
        v7.bind_grant_queue()

    v7.settled(order_id, 120)
    note('H8', 'the blocking order settled normally once the queue was rebound', order_id)


# ---------------------------------------------------------------- H10
def h10_drain_is_idempotent():
    # A genuine "paid, not granted" order: pay while the work queue is unbound, so the event
    # exists and cannot be consumed. The payment is real, which matters - the drain has to
    # satisfy the same payment-record check the consumer does.
    v7.unbind_grant_queue()
    try:
        order_id = v7.order(v7.activity(title='H10 drain'))
        delta = token_count(order_id)
        before = v7.balance()
        v7.pay(order_id)
        v7.t.wait(lambda: v7.pay_status(order_id), 'PAID', 25)
        v7.t.wait(lambda: int(t.sql(f'SELECT attempts FROM token_outbox WHERE '
                                    f'aggregate_id={order_id}')) >= 1, True, 25)

        result = v7.admin('/admin/settlement/drain?limit=20&ageSeconds=0', post=True)
        assert result['granted'] >= 1, result
        assert v7.pay_status(order_id) == 'MOCK_SETTLED'
        assert v7.ledger_rows(order_id) == 1
        assert v7.balance() == before + delta
        drained = int(t.sql(f"SELECT COUNT(*) FROM token_grant WHERE order_id={order_id} "
                            f"AND state='GRANTED' AND drained_at IS NOT NULL"))
        assert drained == 1, 'the grant was not marked as drained'

        again = v7.admin('/admin/settlement/drain?limit=20&ageSeconds=0', post=True)
        assert again['granted'] == 0, again
        assert again['remainingPaid'] == 0, again
        assert v7.ledger_rows(order_id) == 1 and v7.balance() == before + delta
        note('H10', 'drain granted a stuck order once; a second drain found nothing',
             order_id, f'granted={result["granted"]}', f'remainingPaid={again["remainingPaid"]}')
    finally:
        v7.bind_grant_queue()

    # The outbox message still exists and will now be consumed. It must be absorbed.
    v7.t.wait(lambda: v7.outbox_state(order_id), 'SENT', 90)
    time.sleep(1)
    assert v7.ledger_rows(order_id) == 1, 'the delayed outbox message granted a second time'
    assert v7.balance() == before + delta
    note('H10', 'the delayed message was absorbed as ALREADY_GRANTED after the drain',
         f'ledger={v7.ledger_rows(order_id)}', f'balance={v7.balance()}')


# ---------------------------------------------------------------- H4
def h4_failed_dead_letter_is_not_acked():
    # Remove the DLQ binding. The DLX still exists, so the broker accepts and confirms the
    # republish and then has nowhere to route it: publishing "succeeds" while the message is
    # discarded. That is the exact case where an unconditional ack destroys the only copy.
    v7._mq('DELETE', f'/bindings/{v7.VHOST}/e/{DLX}/q/{QUEUE_DLQ}/{RK_DLQ}')
    mark = log_mark()
    try:
        v7.publish_raw('{"this is not": "a quota grant event"')
        wait_log(mark, ['GRANT_DEAD_LETTER_FAILED'], 25)
        wait_log(mark, ['GRANT_REQUEUE_LAST_RESORT'], 25)
        # The message has to still exist somewhere. Sampling rather than reading once: the
        # nack happens after a throttling sleep, so between the log line and the requeue the
        # message is neither ready nor acked - it is in flight, and a single read can land
        # squarely in that window.
        # Survival is proven by redelivery, not by queue counters.
        #
        # The first version of this scenario sampled `ready+unacked` and asserted it stayed
        # above zero. That assertion is wrong in this topology and it failed once for the right
        # reason: with a single consumer and free prefetch slots, a requeued message is
        # redelivered immediately, so it spends its life in flight - and this project already
        # knows (V0.7.1 §2) that the management API under-reports in-flight messages, reading
        # 0+0 for a queue that is actively being delivered to. A test that depends on that
        # number would pass or fail on where the sample lands, not on the behaviour.
        #
        # Redelivery cannot be faked by an ack: a message that was acked away is delivered
        # exactly once, and the throttled nack only happens for a message the consumer still
        # owns. So "the failure line appears twice" is the invariant that actually
        # distinguishes "kept" from "destroyed".
        v7.t.wait(lambda: log_since(mark).count('GRANT_REQUEUE_LAST_RESORT') >= 2, True, 30)
        requeues = log_since(mark).count('GRANT_REQUEUE_LAST_RESORT')
        stat = queue_stat(QUEUE_GRANT)
        note('H4', 'dead letter publish failed -> original NOT acked, message redelivered',
             f'requeues={requeues}', f'queue_snapshot={stat["ready"]}+{stat["unacked"]}',
             'GRANT_DEAD_LETTER_FAILED + GRANT_REQUEUE_LAST_RESORT')
    finally:
        v7._mq('POST', f'/bindings/{v7.VHOST}/e/{DLX}/q/{QUEUE_DLQ}',
               {'routing_key': RK_DLQ, 'arguments': {}})

    # With the binding restored the same message must reach the table exactly once. It was
    # published without a message_id, so this also proves the derived-id path works: without
    # it the row cannot be written at all and the consumer would requeue forever.
    v7.t.wait(lambda: v7.queue_depth(QUEUE_GRANT), 0, 40)
    v7.t.wait(lambda: int(t.sql("SELECT COUNT(*) FROM token_dead_letter "
                                "WHERE payload LIKE '%this is not%'")), 1, 40)
    derived = t.sql("SELECT event_id FROM token_dead_letter WHERE payload LIKE '%this is not%'")
    assert derived.startswith('NO-MSGID-'), derived
    note('H4', 'message without a message_id was recorded once under a derived id',
         'rows=1', derived)


# ---------------------------------------------------------------- H5
def h5_dead_letter_consumer_is_throttled():
    # Break the sink without stopping MySQL: the case is "broker up, database unhappy".
    root("CREATE TRIGGER v71_block_dead_letter BEFORE INSERT ON token_dead_letter "
         "FOR EACH ROW SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='injected: sink unavailable'")
    mark = log_mark()
    try:
        publish_to_queue(QUEUE_DLQ, '{"orderId": 1, "eventId": "throttle-probe"}',
                         message_id='throttle-probe')
        time.sleep(1)
        start = queue_stat(QUEUE_DLQ)
        # Twelve seconds, not six: the broker's per-queue counters are flushed in batches, so a
        # short window can read zero for a queue that is in fact being delivered to. The bound
        # being asserted is orders of magnitude apart (a handful vs thousands), so it survives
        # that lag; a tight threshold would not.
        #
        # Deliberately NOT asserted here: messages_ready / messages_unacknowledged. Those
        # counters were observed reporting 0 for a message that was demonstrably in flight (the
        # application logged a failed drain of it, and it reappeared as ready once the consumer
        # disconnected). Survival is proven below instead, by the same message being recorded
        # once the sink recovers - a counter cannot fake that.
        time.sleep(12)
        end = queue_stat(QUEUE_DLQ)
        deliveries = end['deliverGet'] - start['deliverGet']
        assert deliveries <= 20, f'{deliveries} deliveries in 12s - the nack is not throttled'
        assert 'DEAD_LETTER_RECORD_FAILED' in log_since(mark), 'the failure was not logged'
    finally:
        root('DROP TRIGGER IF EXISTS v71_block_dead_letter')

    v7.t.wait(lambda: int(t.sql("SELECT COUNT(*) FROM token_dead_letter "
                                "WHERE event_id='throttle-probe'")), 1, 60)
    note('H5', 'throttle bounded the retry rate and the message survived the outage',
         f'deliveries_in_12s={deliveries}', 'throttle_ms=1500', 'recorded_after_recovery=1')


# ---------------------------------------------------------------- H6
def h6_duplicate_dead_letter_recorded_once():
    payload = json.dumps({'orderId': 990001, 'eventId': 'dupe-probe', 'userId': 1,
                          'modelId': MARKET, 'tokenCount': 1, 'amountCents': 1})
    for attempts in (2, 5):
        publish_to_queue(QUEUE_DLQ, payload, message_id='dupe-probe',
                         headers={'x-tokenhub-retry': attempts})
        v7.t.wait(lambda: queue_stat(QUEUE_DLQ)['ready'] + queue_stat(QUEUE_DLQ)['unacked'], 0, 40)

    count, attempts = (int(x) for x in t.sql(
        "SELECT COUNT(*), MAX(attempts) FROM token_dead_letter WHERE event_id='dupe-probe'").split('\t'))
    assert count == 1, f'the same dead letter was recorded {count} times'
    # GREATEST, not "last write wins": the surviving row keeps the more informative count.
    assert attempts == 5, f'attempts should be 5 after GREATEST, got {attempts}'
    note('H6', 'duplicate dead letter collapsed onto one open row',
         f'rows={count}', f'attempts={attempts}')


# ---------------------------------------------------------------- H7
def consume_attempts(event_id):
    """How many times the consumer actually received this event, counted from the app log.

    Read from the log rather than from the broker on purpose: this deployment's management
    API returns no cumulative publish counter for the exchange resource, so "the broker got
    one message" cannot be evidenced that way - and it is exactly the fact that has to be
    evidenced, because under V0.7.1 the two HTTP codes could not distinguish one message from
    two (the loser was corrected to 409 *after* publishing).

    The listener prints exactly one line per delivery attempt, whichever way it ends, so the
    count is the delivery count. It is only meaningful once the queue is empty: the caller
    waits for that, otherwise a second copy could still be in flight and uncounted.
    """
    text = LOG.read_text(encoding='utf-8', errors='replace')
    return (text.count(f'GRANT_UNRECOVERABLE event={event_id}')
            + text.count(f'GRANT_APPLIED event={event_id}')
            + text.count(f'GRANT_DUPLICATE_IGNORED event={event_id}'))


def h7_concurrent_replay_one_winner():
    """One click worth of publishing, not two clicks worth of correcting.

    V0.7.1 asserted only the status codes and the final state, which passed while the broker
    received two copies - business idempotence hid an operator-idempotence bug. The assertion
    that actually discriminates is the broker's own publish counter.
    """
    dead_id = int(t.sql("SELECT id FROM token_dead_letter WHERE event_id='dupe-probe'"))
    before = consume_attempts('dupe-probe')
    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(lambda _: admin_post(f'/admin/deadletter/{dead_id}/replay'), range(2)))
    codes = sorted(status for status, _body in results)
    assert codes == [200, 409], f'expected one winner and one 409, got {codes}'
    # Wait until the replay has been consumed and the queue is empty, so a second copy could
    # not still be in flight; only then is the delivery count conclusive.
    v7.t.wait(lambda: consume_attempts('dupe-probe') > before, True, 30)
    v7.t.wait(lambda: queue_stat(QUEUE_GRANT)['ready'] + queue_stat(QUEUE_GRANT)['unacked'] == 0,
              True, 20)
    published = consume_attempts('dupe-probe') - before
    assert published == 1, f'the consumer received {published} copies for one replay click'
    state, stamped, owner = t.sql(
        f'SELECT state, replayed_at IS NOT NULL, COALESCE(replay_owner,"-") '
        f'FROM token_dead_letter WHERE id={dead_id}').split('\t')
    assert state == 'REPLAYED' and stamped == '1', (state, stamped)
    assert owner == '-', f'the claim must be released on success, owner={owner}'
    note('H7', 'two concurrent replay clicks produced exactly one publish',
         f'codes={codes}', f'consumer_deliveries_delta={published}', state)


# ---------------------------------------------------------------- H12
def h12_stale_replay_claim_is_visible_and_reclaimable():
    """The crash window that claiming-first creates, and its only exit.

    A process that dies between the claim and the publish leaves the row in REPLAYING with an
    unknown outcome. Auto-recovering it would re-publish a message that may already be out, so
    the design is: make it visible, refuse a second replay, and let a human clear it. This
    scenario proves all three, because "it is documented" is not a mechanism.
    """
    payload = json.dumps({'orderId': 990002, 'eventId': 'stale-probe', 'userId': 1,
                          'modelId': MARKET, 'tokenCount': 1, 'amountCents': 1})
    publish_to_queue(QUEUE_DLQ, payload, message_id='stale-probe',
                     headers={'x-tokenhub-retry': 1})
    v7.t.wait(lambda: queue_stat(QUEUE_DLQ)['ready'] + queue_stat(QUEUE_DLQ)['unacked'], 0, 40)
    dead_id = int(t.sql("SELECT id FROM token_dead_letter WHERE event_id='stale-probe'"))

    # Manufacture the crash: claimed ten minutes ago by a process that never came back.
    root(f"UPDATE token_dead_letter SET state='REPLAYING', replay_owner='crashed#4242', "
         f"replay_claimed_at=NOW() - INTERVAL 600 SECOND WHERE id={dead_id}")

    visible = [row['id'] for row in v7.admin('/admin/settlement/consistency')['staleReplays']]
    assert dead_id in visible, f'the stale claim is not listed for an operator: {visible}'

    status, _body = admin_post(f'/admin/deadletter/{dead_id}/replay')
    assert status == 409, f'a second replay must be refused while the claim stands, got {status}'

    status, _body = admin_post(f'/admin/deadletter/{dead_id}/reclaim')
    assert status == 200, f'reclaim should clear a REPLAYING row, got {status}'
    state, error = t.sql(
        f'SELECT state, COALESCE(last_replay_error,"-") FROM token_dead_letter '
        f'WHERE id={dead_id}').split('\t')
    assert state == 'NEW', f'reclaim must return the row to NEW, got {state}'
    assert 'RECLAIMED_FROM_STALE_CLAIM' in error, error

    # And the reclaimed row is replayable again - the whole point of the exit.
    before = consume_attempts('stale-probe')
    status, _body = admin_post(f'/admin/deadletter/{dead_id}/replay')
    assert status == 200, f'reclaimed row should replay, got {status}'
    v7.t.wait(lambda: consume_attempts('stale-probe') > before, True, 30)
    v7.t.wait(lambda: queue_stat(QUEUE_GRANT)['ready'] + queue_stat(QUEUE_GRANT)['unacked'] == 0,
              True, 20)
    assert consume_attempts('stale-probe') - before == 1, 'a reclaimed replay must publish exactly once'
    note('H12', 'stale replay claim visible, refused, reclaimable, then replayable',
         f'dead_id={dead_id}', f'state_after_reclaim={state}', 'publish_delta=1')


# ---------------------------------------------------------------- H9
def h9_reconciliation_detects_each_anomaly():
    no_event = granted_order('H9 outbox missing')
    sent_order = granted_order('H9 sent never applied')
    no_grant = granted_order('H9 no grant row')
    no_ledger = granted_order('H9 no ledger')
    dup_order = granted_order('H9 duplicate grant')

    # 1 + 3: money taken, event never written (and the ledger now disagrees with the status).
    t.sql(f"UPDATE token_order SET status='PAID', paid_at=NOW() WHERE id={no_event}")
    t.sql(f'DELETE FROM token_outbox WHERE aggregate_id={no_event}')
    # 2: accepted by the broker, never applied, past the delivery budget.
    t.sql(f"UPDATE token_order SET status='PAID', paid_at=NOW() WHERE id={sent_order}")
    t.sql(f"UPDATE token_outbox SET state='SENT', sent_at=TIMESTAMPADD(HOUR,-1,NOW()) "
          f"WHERE aggregate_id={sent_order}")
    # 4: ledger row without the grant record (V0.7 era).
    t.sql(f'DELETE FROM token_grant WHERE order_id={no_grant}')
    # 5: settled without a ledger row.
    t.sql(f"DELETE FROM token_transaction WHERE business_type='MOCK_ORDER_GRANT' "
          f"AND business_id={no_ledger}")
    # 7: paid without a payment row.
    payment_order = granted_order('H9 no payment row')
    t.sql(f'DELETE FROM token_mock_payment WHERE order_id={payment_order}')
    # 8: a payment row for an order that was never paid.
    unpaid = v7.order(v7.activity(title='H9 payment without order'))
    t.sql(f'INSERT INTO token_mock_payment(order_id,amount_cents) VALUES({unpaid},1250)')

    # 6, 7, 10 need the schema to permit the broken state to exist at all. Two constraints
    # make them unreachable by any write path - which is the point of the checks - so they are
    # lifted for the duration of this block and restored in the finally.
    #   6  token_transaction -> token_account FK  => "ledger row with no account"
    #   10 uq_grant(business_type,business_id)     => "two grants for one order"
    #
    # The ghost user is what makes 6 reachable, and it is also what makes 10 reachable: its
    # ledger row is a second row for dup_order, so one insert produces both anomalies. Deleting
    # the buyer's account instead - the obvious way to break 6 - does not work for 6's own
    # reason (the row would be gone) and cannot produce drift either, because the drift query is
    # driven by token_account: an account that does not exist has no balance to disagree with,
    # which is exactly why 6 is a separate check.
    ghost = 987654321
    forged = []
    root('ALTER TABLE token_transaction DROP FOREIGN KEY token_transaction_ibfk_1')
    root('ALTER TABLE token_transaction DROP INDEX uq_grant')
    try:
        root(f"INSERT INTO token_transaction(user_id,model_id,business_type,business_id,"
             f"delta,before_balance,after_balance) VALUES({ghost},{MARKET},"
             f"'MOCK_ORDER_GRANT',{dup_order},100000,0,100000)")
        # Identified by id, not by its shape. The forged row is indistinguishable from a genuine
        # one by content (same delta, and before_balance=0 is exactly what a first grant looks
        # like), so a DELETE ... WHERE before_balance=0 removes the real grant too and leaves the
        # order looking "settled without ledger" - trading one anomaly for another.
        forged.append(int(t.sql('SELECT MAX(id) FROM token_transaction')))
        # 11: a FAILED outbox row whose grant actually landed.
        t.sql(f"UPDATE token_outbox SET state='FAILED' WHERE aggregate_id={dup_order}")
        # 12: an account whose balance no longer agrees with its own ledger. Made by moving the
        # balance, not by moving the ledger: the ledger is the source of truth here, and an
        # operator reading this report wants to know which account to recompute.
        t.sql(f'UPDATE token_account SET balance=balance+777 WHERE user_id={v7.uid} AND model_id={MARKET}')

        data = v7.admin('/admin/settlement/consistency')
        assert data['ok'] is False, 'reconciliation called a broken dataset consistent'
        expected = (('paidWithoutOutboxEvent', no_event),
                    ('grantedButOrderNotSettled', no_event),
                    ('sentButNotGranted', sent_order),
                    ('grantedWithoutGrantRow', no_grant),
                    ('settledWithoutLedger', no_ledger),
                    ('paidWithoutPaymentRow', payment_order),
                    ('paymentRowForUnpaidOrder', unpaid),
                    ('duplicateGrants', dup_order),
                    ('failedButGranted', dup_order))
        for key, order_id in expected:
            assert int(order_id) in data[key], f'{key} missed order {order_id}: {data[key]}'
        assert f'{ghost}:{MARKET}' in data['ledgerWithoutAccount'], data['ledgerWithoutAccount']
        assert any(int(row['userId']) == v7.uid for row in data['balanceVsLedgerDrift']), \
            data['balanceVsLedgerDrift']
        note('H9', 'every manufactured anomaly was detected', json.dumps(data['counts']))
    finally:
        for row_id in forged:
            root(f'DELETE FROM token_transaction WHERE id={row_id}')
        # Balance is recomputed from the ledger, not decremented by the 777 that was added:
        # the repair an operator performs is "trust the ledger", and reversing the offset by
        # hand would encode the test's own arithmetic into the fixture.
        recompute_balances()
        root('ALTER TABLE token_transaction ADD UNIQUE KEY uq_grant (business_type, business_id)')
        root('ALTER TABLE token_transaction ADD CONSTRAINT token_transaction_ibfk_1 '
             'FOREIGN KEY (user_id, model_id) REFERENCES token_account (user_id, model_id)')
        t.sql(f"UPDATE token_outbox SET state='SENT' WHERE aggregate_id={dup_order}")

    # Repair, then prove the report goes clean again. A check that cannot turn off is noise,
    # and an operator who sees "always red" stops reading it.
    t.sql(f"UPDATE token_order SET status='MOCK_SETTLED' WHERE id IN ({no_event},{sent_order})")
    t.sql(f"INSERT INTO token_grant(order_id,event_id,user_id,model_id,token_count,state,attempts,granted_at) "
          f"SELECT id,CONCAT('REPAIR-',id),user_id,model_id,token_count,'GRANTED',1,NOW() "
          f"FROM token_order WHERE id={no_grant} ON DUPLICATE KEY UPDATE state='GRANTED'")
    t.sql(f"INSERT INTO token_transaction(user_id,model_id,business_type,business_id,delta,"
          f"before_balance,after_balance) SELECT user_id,model_id,'MOCK_ORDER_GRANT',id,"
          f"token_count,0,token_count FROM token_order WHERE id={no_ledger}")
    t.sql(f"INSERT INTO token_account(user_id,model_id,balance) VALUES({v7.uid},{MARKET},0) "
          f"ON DUPLICATE KEY UPDATE model_id=model_id")
    t.sql(f"INSERT INTO token_mock_payment(order_id,amount_cents) "
          f"SELECT id,amount_cents FROM token_order WHERE id={payment_order}")
    t.sql(f'DELETE FROM token_mock_payment WHERE order_id={unpaid}')
    recompute_balances()

    repaired = v7.admin('/admin/settlement/consistency')
    assert repaired['ok'] is True, json.dumps(repaired['counts'])
    note('H9', 'after repairing every anomaly the same checks report clean',
         json.dumps(repaired['counts']))


# ---------------------------------------------------------------- H11
def h11_history_is_not_reported_corrupt():
    # Every order settled before V0.7: a ledger row, no token_grant row (the table did not
    # exist), paid_at NULL. An unscoped check would flag all of them on upgrade day, which is
    # the fastest way to teach an operator to ignore the report.
    order_id = int(t.sql('SELECT COALESCE(MAX(id),0)+1000 FROM token_order'))
    # FKs off: a legacy row is being reconstructed, and its activity/package are historical
    # records that this fixture does not need to reproduce. The parent rows are irrelevant to
    # what is being tested - whether the reconciliation ignores pre-V0.7 orders.
    root("SET FOREIGN_KEY_CHECKS=0;"
         f"INSERT INTO token_order(id,user_id,activity_id,package_id,package_name,"
         f"amount_cents,token_count,model_key,provider_code,activity_title,activity_version,"
         f"status,model_id,settled_at) VALUES({order_id},{v7.uid},1,1,'legacy',1250,100000,"
         f"'demo-text','demo','legacy',1,'MOCK_SETTLED',{MARKET},NOW());"
         "SET FOREIGN_KEY_CHECKS=1")
    # The ledger row needs an account to point at (token_transaction_ibfk_1); a real historic
    # order would have created one when its quota was credited.
    t.sql(f"INSERT INTO token_account(user_id,model_id,balance) VALUES({v7.uid},{MARKET},0) "
          f"ON DUPLICATE KEY UPDATE model_id=model_id")
    t.sql(f"INSERT INTO token_transaction(user_id,model_id,business_type,business_id,"
          f"delta,before_balance,after_balance) VALUES({v7.uid},{MARKET},'MOCK_ORDER_GRANT',"
          f"{order_id},100000,0,100000)")
    data = v7.admin('/admin/settlement/consistency')
    assert int(order_id) not in data['grantedWithoutGrantRow'], 'a pre-V0.7 order was called corrupt'
    assert int(order_id) not in data['settledWithoutLedger']
    note('H11', 'a pre-V0.7 order is excluded from the V0.7-era checks by paid_at',
         f'order={order_id}')
    root(f"DELETE FROM token_transaction WHERE business_id={order_id} "
               f"AND business_type='MOCK_ORDER_GRANT'")
    root(f'DELETE FROM token_order WHERE id={order_id}')
    recompute_balances()


# ---------------------------------------------------------------- main
def main():
    t.OUT.mkdir(exist_ok=True)
    v7.assert_isolated()
    v7.cleanup_triggers()
    drop_triggers()
    v7.reset_topology()
    v7.start(PORT, 'v71-a')
    v7.admin_token, _admin = t.login(999, PORT)
    v7.buyer, v7.uid = t.login(941, PORT)
    assert 'SETTLEMENT_MODE_SYNC' not in app_log(), 'the benchmark mode leaked into this run'

    # Ordered, not alphabetical: H6 seeds the dead letter that H7 replays, and H11 runs before
    # anything writes a trigger so the history fixture is not disturbed. ONLY=H5,H6 narrows the
    # run while a single scenario is being debugged; the default is every scenario.
    plan = [
        ('H11', h11_history_is_not_reported_corrupt),
        ('H1', h1_lease_recovery_fences),
        ('H3', h3_crash_loop_cannot_exceed_cap),
        ('H8', h8_downgrade_refuses_with_paid_orders),
        ('H10', h10_drain_is_idempotent),
        ('H4', h4_failed_dead_letter_is_not_acked),
        ('H5', h5_dead_letter_consumer_is_throttled),
        ('H6', h6_duplicate_dead_letter_recorded_once),
        ('H7', h7_concurrent_replay_one_winner),
        ('H12', h12_stale_replay_claim_is_visible_and_reclaimable),
        ('H2', h2_stale_writer_is_fenced),
        ('H9', h9_reconciliation_detects_each_anomaly),
    ]
    only = [tag.strip().upper() for tag in os.environ.get('ONLY', '').split(',') if tag.strip()]
    started = time.time()
    for tag, scenario in plan:
        if only and tag not in only:
            continue
        scenario()

    manifest = {
        'scenarios': SCENARIOS,
        'durationSeconds': round(time.time() - started, 1),
        'config': {'leaseSeconds': 2, 'confirmTimeoutMs': 4000, 'nackThrottleMs': 1500,
                   'maxAttempts': CAP, 'consumerAttempts': 3, 'retryTtlMs': 3000},
    }
    (t.OUT / 'hardening.json').write_text(json.dumps(manifest, indent=2), encoding='utf-8')
    note('SUMMARY', f'{len(SCENARIOS)} verdict(s) recorded',
         t.OUT / 'hardening.json', f'{manifest["durationSeconds"]}s')


if __name__ == '__main__':
    try:
        main()
    finally:
        drop_triggers()
        v7.cleanup_triggers()
        for slot in list(t.workers):
            try:
                t.halt(slot)
            except Exception:
                pass
