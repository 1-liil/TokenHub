"""Start the dev profile first; only adds a demo activity and one happy-path order.
Pass the same 3 arguments as tokenhub_v03_integration.py. Reuses fixtures on repeat runs.
"""
import os
os.environ['TOKENHUB_RUN_V04'] = '1'
import tokenhub_v03_integration as t
import datetime as dt

t.DB = 'tokenhub_dev'
t.REDIS = 'tokenhub-dev-redis'
PORT = 18084


def main():
    assert t.sql('SELECT DATABASE()') == 'tokenhub_dev'
    assert t.redis('XINFO', 'GROUPS', t.STREAM)[0]['name'] == 'g1'
    admin, uid = t.login(999, PORT)
    assert uid == 900001
    token, _ = t.login(984, PORT)
    title = 'Demo inference package'
    rows = t.request(PORT, '/voucher/list/900001')['data']
    existing = next((p for p in rows if p['title'] == title), None)
    if existing is None:
        now = dt.datetime.now(dt.timezone(dt.timedelta(hours=8)))
        fmt = lambda delta: (now + dt.timedelta(seconds=delta)).strftime('%Y-%m-%dT%H:%M:%S')
        result = t.request(PORT, '/voucher/seckill', dict(shopId=900001, title=title, type=1, stock=5,
                           payValue=1250, actualValue=2000, beginTime=fmt(-60), endTime=fmt(86400 * 7)), admin)
        assert result['success'], result
        vid = result['data']
        assert t.stock(vid) == ('5', '5')
    else:
        vid = existing['id']
    previous = t.request(PORT, '/order/list', token=token)['data']['items']
    row = next((p for p in previous if p.get('packageName') == title), None)
    oid = row['orderId'] if row is not None else t.accept(PORT, token, vid)
    path = '/order/' + oid
    t.wait(lambda: t.request(PORT, path + '/status', token=token)['data']['status'], 'CREATED', 50)
    order = t.request(PORT, path, token=token)['data']
    assert order['orderId'] == oid and order['orderStatus'] == 'UNPAID'
    assert t.stock(vid) == ('4', '4')
    assert t.request(PORT, '/user/logout', token=token, post=True)['success']
    t.note('dev smoke: login, reserve, commit, logout:', oid, 'stock:', t.stock(vid))


if __name__ == '__main__':
    main()
