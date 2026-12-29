"""Run against the isolated fixture left by tokenhub_v03_integration.py (same arguments)."""
from tokenhub_v03_integration import *


def test_edges(bridge):
    assert sql('SELECT DATABASE()') == DB
    prior_orders = int(sql('SELECT COUNT(*) FROM tb_voucher_order'))
    prior_failures = redis('HLEN', FAIL)
    assert prior_orders >= 14 and prior_failures >= 1
    port = start(0, 'instance-edges')
    # Drain the previous test worker's pending items before measuring deltas.
    wait(pending, 0, 45)
    prior_orders = int(sql('SELECT COUNT(*) FROM tb_voucher_order'))
    prior_failures = redis('HLEN', FAIL)
    token, _ = login(70, port)
    vid = config(port, 2, 'v03-rollback')
    # Force INSERT to fail after the UPDATE succeeds. Only the disposable test schema is affected.
    sql("CREATE TRIGGER tokenhub_v03_test_block_order BEFORE INSERT ON tb_voucher_order FOR EACH ROW "
        "SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='TOKENHUB_TEST_INSERT_ABORT'")
    try:
        oid = accept(port, token, vid)
        log_wait(0, 'order=' + oid + ', attempt=1, reason=TRANSACTION_FAILED')
        assert count(oid) == '0' and stock(vid) == ('2', '1') and pending() == 1
        note('10 INSERT failed after inventory UPDATE; MySQL rollback:', oid, 'stock MySQL/Redis', stock(vid), 'pending', pending())
    finally:
        sql('DROP TRIGGER tokenhub_v03_test_block_order')
    wait(lambda: count(oid), '1')
    wait(pending, 0)
    assert stock(vid) == ('1', '1')
    note('10 after retry:', oid, 'stock', stock(vid), 'pending', pending())

    blocked_token, blocked_user = login(71, port)
    next_token, _ = login(72, port)
    v2 = config(port, 3, 'v03-exhaustion')
    hold(blocked_user, 60000)
    blocked = accept(port, blocked_token, v2)
    log_wait(0, 'order=' + blocked + ', attempt=1, reason=LOCK_BUSY')
    message = message_for(blocked)
    # Accelerate to the last attempt without waiting through every production backoff interval.
    assert redis('XCLAIM', STREAM, GROUP, 'edge-test-fixture', 0, message, 'IDLE', 13000, 'RETRYCOUNT', 7)
    after = accept(port, next_token, v2)
    wait(lambda: count(after), '1')
    wait(lambda: redis('HEXISTS', FAIL, message), 1)
    wait(pending, 0)
    failure = json.loads(redis('HGET', FAIL, message))
    assert failure['reason'] == 'RETRY_EXHAUSTED:LOCK_BUSY' and failure['attempts'] == 8, failure
    assert failure['orderId'] == blocked and count(blocked) == '0'
    assert stock(v2) == ('2', '1') and redis('SISMEMBER', 'seckill:order:' + str(v2), blocked_user) == 1
    assert int(sql('SELECT COUNT(*) FROM tb_voucher_order')) == prior_orders + 2
    assert redis('HLEN', FAIL) == prior_failures + 1
    note('11 final retry accelerated: failure archived without automatic stock return:', message, failure,
         'stock MySQL/Redis', stock(v2), 'next order', after, 'pending', pending())


if __name__ == '__main__':
    OUT.mkdir(exist_ok=True)
    bridge = Bridge()
    thread = threading.Thread(target=bridge.serve_forever, daemon=True)
    thread.start()
    try:
        test_edges(bridge)
    finally:
        for slot in list(workers): halt(slot)
        bridge.shutdown()
        bridge.server_close()
