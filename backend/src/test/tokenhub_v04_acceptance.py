"""Run against the test profile on :18085 after the V0.3 regression. Never writes to dev."""
import os
os.environ['TOKENHUB_RUN_V04'] = '1'
import tokenhub_v03_integration as t
from concurrent.futures import ThreadPoolExecutor
from urllib.error import HTTPError
import datetime as dt
import json
import time

PORT = 18085


def fetch(path, token=None, body=None, post=False):
    try: return 200, t.request(PORT, path, body, token, post)
    except HTTPError as error: return error.code, None


def ok(path, token=None, body=None, post=False):
    status, result = fetch(path, token, body, post)
    assert status == 200 and result['success'], (path, status, result)
    return result.get('data')


def main():
    assert t.sql('SELECT DATABASE()') == t.DB
    assert t.redis('XINFO', 'GROUPS', t.STREAM)[0]['name'] == 'g1'
    operator, admin = t.login(999, PORT)
    assert admin == 900001
    t.sql("INSERT INTO tb_shop(id,name,type_id,images,area,address,x,y,avg_price,sold,comments,score,open_hours) "
          "VALUES(900001,'V04 Test Model',1,'','Test','Test',0,0,80,0,0,0,'00:00-24:00') "
          "ON DUPLICATE KEY UPDATE id=id")
    visitor, visitor_id = t.login(985, PORT)
    other, _ = t.login(986, PORT)
    now = dt.datetime.now(dt.timezone(dt.timedelta(hours=8)))
    fmt = lambda delta: (now + dt.timedelta(seconds=delta)).strftime('%Y-%m-%dT%H:%M:%S')
    voucher = dict(shopId=900001, title='Demo 100-token package', type=1, stock=3, payValue=1250,
                   actualValue=2000, beginTime=fmt(-60), endTime=fmt(3600))
    assert fetch('/voucher/seckill', body=voucher)[0] == 401
    assert fetch('/voucher/seckill?userId=900001', visitor, voucher)[0] == 403
    assert fetch('/shop', body={'name': 'denied'})[0] == 401
    assert fetch('/shop?userId=900001', visitor, {'name': 'denied'})[0] == 403
    vid = ok('/voucher/seckill', operator, voucher)
    assert t.stock(vid) == ('3', '3')
    packages = ok('/voucher/list/900001')
    assert any(row['id'] == vid and row['activityConfigured'] is True for row in packages)
    print('admin create 200, anonymous 401, ordinary account 403; public voucher query 200', flush=True)

    assert fetch('/order/list')[0] == 401
    t.hold(visitor_id, 5500)
    oid = ok('/voucher-order/seckill/' + str(vid), visitor, post=True)
    assert isinstance(oid, str) and int(oid) > 2**53
    assert ok('/order/' + oid + '/status', visitor)['status'] == 'ACCEPTED'
    assert fetch('/order/' + oid, visitor)[0] == 404
    assert fetch('/order/' + oid + '/status', other)[0] == 404
    t.wait(lambda: ok('/order/' + oid + '/status', visitor)['status'], 'CREATED', 45)
    row = ok('/order/' + oid, visitor)
    assert row['orderId'] == oid and row['packageName'] == voucher['title'] and row['amountCents'] == 1250 and row['orderStatus'] == 'UNPAID'
    assert fetch('/order/' + oid, other)[0] == 404 and fetch('/order/1/status', other)[0] == 404
    assert ok('/order/list?page=1&size=1&userId=900001', visitor)['items'][0]['orderId'] == oid
    assert not ok('/order/list?page=2&size=1', visitor)['items']
    assert ok('/order/list', other)['total'] == 0
    assert t.stock(vid) == ('2', '2')
    print('accepted -> committed, exact order id:', oid, 'row:', row, 'stock:', t.stock(vid), flush=True)

    failed = ok('/voucher/seckill', operator, dict(voucher, title='Demo failure fixture'))
    t.sql('UPDATE tb_seckill_voucher SET stock=0 WHERE voucher_id=' + str(failed))
    failed_id = ok('/voucher-order/seckill/' + str(failed), visitor, post=True)
    t.wait(lambda: ok('/order/' + failed_id + '/status', visitor)['status'], 'FAILED')
    assert ok('/order/' + failed_id + '/status', visitor)['reason'] == 'STOCK_UNAVAILABLE'
    assert fetch('/order/' + failed_id + '/status', other)[0] == 404
    print('terminal failure visible to owner only:', failed_id, 'STOCK_UNAVAILABLE', flush=True)

    assert ok('/user/logout', visitor, post=True) is None
    assert fetch('/user/me', visitor)[0] == 401
    assert ok('/user/me', other) is not None
    print('logout revoked one token only', flush=True)

    key = 'cache:shop:900001'
    t.redis('DEL', key)
    row = ok('/shop/900001')
    assert row['avgPrice'] == 80
    first = t.redis('GET', key)
    assert set(json.loads(first)) == {'data', 'expireTime'} and ok('/shop/900001')['name'] == row['name']
    assert t.redis('GET', key) == first
    t.redis('SET', key, '{bad json')
    assert ok('/shop/900001')['name'] == row['name']
    assert json.loads(t.redis('GET', key))['data']['id'] == 900001
    t.redis('SET', key, json.dumps({'id': 900001, 'name': 'legacy-stale'}))
    assert ok('/shop/900001')['name'] in ('legacy-stale', row['name'])
    t.wait(lambda: json.loads(t.redis('GET', key)).get('data', {}).get('name'), row['name'])
    forced = dict(json.loads(first), expireTime='2000-01-01T00:00:00')
    t.redis('SET', key, json.dumps(forced))
    with ThreadPoolExecutor(max_workers=8) as pool:
        assert all(x['id'] == 900001 for x in pool.map(lambda _: ok('/shop/900001'), range(16)))
    t.wait(lambda: json.loads(t.redis('GET', key))['expireTime'] != forced['expireTime'])
    assert t.redis('EXISTS', 'lock:cache:' + key) == 0
    code, missing = fetch('/shop/999999999')
    assert code == 200 and not missing['success'] and t.redis('GET', 'cache:shop:999999999') == ''
    assert 0 < t.redis('TTL', 'cache:shop:999999999') <= 120
    print('cache: hit, miss, malformed, legacy, 16 concurrent expired requests, negative TTL verified', flush=True)


if __name__ == '__main__':
    main()
