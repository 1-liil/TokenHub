"""V0.5 isolated HTTP/MySQL/Redis acceptance. Run with no other V0.5 workers.
Arguments: jar, mysql client, log directory. Reads TOKENHUB_TEST_DB_PASSWORD.
"""
import concurrent.futures
import json
import os
import subprocess
import threading
import time
from urllib.error import HTTPError
import tokenhub_v03_integration as t

t.DB = 'tokenhub_v05_test'
t.REDIS = 'tokenhub-v05-test-redis'
t.STREAM = 'stream.token.orders.v1'
t.FAIL = t.STREAM + ':failures:g1'
t.PORTS = (18086, 18087)
t.PROXY_PORT = 13308


def launch(slot, label):
    port = t.PORTS[slot]
    log = t.OUT / (label + '.log')
    env = dict(os.environ, TOKENHUB_DB_USER='root', TOKENHUB_DB_PASSWORD=t.PASSWORD, TOKENHUB_ADMIN_USER_IDS='900001',
               SPRING_DATASOURCE_URL='jdbc:mysql://127.0.0.1:13308/tokenhub_v05_test?useSSL=false&serverTimezone=Asia/Shanghai&connectTimeout=1500&socketTimeout=3000')
    with log.open('wb') as out:
        child = subprocess.Popen([t.JAVA, '-Dfile.encoding=UTF-8', '-jar', t.JAR, '--spring.config.name=tokenhub-env',
                                  '--spring.profiles.active=v05-test', '--server.port=' + str(port),
                                  '--spring.datasource.hikari.connection-timeout=2000'], env=env, stdout=out, stderr=subprocess.STDOUT)
    t.workers[slot] = child, log
    t.wait(lambda: 'Tomcat started' in log.read_text(encoding='utf-8', errors='replace') and (
        'group created from 0-0' in log.read_text(encoding='utf-8', errors='replace') or 'Using existing order stream group' in log.read_text(encoding='utf-8', errors='replace')), timeout=45)
    return port


def request(port, path, token=None, body=None, post=False):
    try: return 200, t.request(port, path, body, token, post)
    except HTTPError as e: return e.code, None


def ok(port, path, token=None, body=None, post=False):
    status, r = request(port, path, token, body, post)
    assert status == 200 and r['success'], (path, status, r)
    return r.get('data')


def draft(stock, title):
    now = int(time.time())
    return dict(packageId=1, title=title, priceCents=1250, stock=stock, beginEpoch=now-60, endEpoch=now+3600)


def activity(port, admin, stock, title):
    aid = ok(port, '/activities', admin, draft(stock, title))
    assert request(port, '/activities/' + str(aid))[0] == 404
    assert t.redis('EXISTS', 'token:stock:v1:' + str(aid)) == 0
    ok(port, '/activities/{}/publish'.format(aid), admin, post=True)
    return aid


def reserve(port, aid, token): return ok(port, '/activities/{}/seckill'.format(aid), token, post=True)
def pending(): return t.redis('XPENDING', t.STREAM, t.GROUP)[0]


def stocks(aid):
    return t.sql('select stock from seckill_activity where id=' + str(aid)), t.redis('GET', 'token:stock:v1:' + str(aid))


def state(port, oid, token): return ok(port, '/order/' + oid + '/status', token)['status']


def committed(port, oid, token):
    t.wait(lambda: state(port, oid, token), 'CREATED', 45)
    return ok(port, '/order/' + oid, token)


def main(bridge):
    assert t.sql('SELECT DATABASE()') == t.DB
    p = launch(0, 'v05-a')
    assert t.redis('EXISTS','stream.orders') == 0
    assert t.redis('XINFO','GROUPS',t.STREAM)[0]['name'] == 'g1'
    assert len(ok(p,'/providers')) == 2
    assert ok(p,'/models?query=demo-text&providerId=1&size=1')['total'] == 1
    assert len(ok(p,'/models?page=2&size=1')['items']) == 1
    row = ok(p,'/models/1')
    wrapped = json.loads(t.redis('GET','cache:token:model:v1:1'))
    assert wrapped['data']['modelKey'] == row['modelKey'] and ok(p,'/models/1') == row
    assert ok(p,'/packages/1')['tokenCount'] == 100000
    assert request(p,'/models/999999')[0] == 404
    t.note('catalog / search / pagination / Redis detail cache:', row['modelKey'])
    admin,_ = t.login(999,p); buyer,uid = t.login(951,p); stranger,_ = t.login(952,p)
    assert request(p,'/activities',body=draft(2,'denied'))[0] == 401
    assert request(p,'/activities?userId=900001',buyer,draft(2,'denied'))[0] == 403
    a = activity(p,admin,4,'V05 acceptance A')
    b = activity(p,admin,4,'V05 acceptance B')
    assert request(p,'/activities/{}/publish'.format(a),buyer,post=True)[0] == 403
    assert request(p,'/activities/{}/seckill'.format(a),post=True)[0] == 401
    old = ok(p,'/packages/1')['name']
    one = reserve(p,a,buyer); two = reserve(p,b,buyer)
    assert one != two and int(one) > 2**53
    old_order = committed(p,one,buyer); assert committed(p,two,buyer)['activityId'] == b
    assert old_order['orderId'] == one and old_order['orderStatus'] == 'UNPAID' and old_order['tokenCount'] == 100000
    assert old_order['activityId'] == a and stocks(a) == stocks(b) == ('3','3')
    assert request(p,'/order/'+one+'/status',stranger)[0] == 404
    assert request(p,'/activities/{}/seckill'.format(a),buyer,post=True)[1]['errorMsg'] == '不能重复下单'
    ok(p,'/activities/{}/publish'.format(a),admin,post=True); assert stocks(a)==('3','3')
    t.sql("update token_package set name='V05 changed fixture', price_cents=4321 where id=1")
    assert ok(p,'/packages/1')['priceCents'] == 4321
    assert ok(p,'/order/'+one,buyer)['packageName'] == old and ok(p,'/order/'+one,buyer)['amountCents'] == 1250
    t.note('two activities, identical SKU, snapshots preserved, admin verified:', one,two,stocks(a),stocks(b))
    repeat = t.redis('XADD',t.STREAM,'*','schemaVersion',1,'userId',uid,'activityId',a,'activityVersion',1,'id',one)
    t.log_wait(0,'message='+repeat+', order='+one+', outcome=ALREADY_COMMITTED')
    assert stocks(a)==('3','3')
    assert t.redis('GET','token:reservation:v1:'+one)==f'{uid}:{a}:1:RESERVED'
    failed_schema=t.redis('XADD',t.STREAM,'*','userId',uid,'voucherId',a,'id',one)
    t.wait(lambda:t.redis('HEXISTS',t.FAIL,failed_schema),1)
    assert state(p,one,buyer)=='CREATED'
    t.note('same-ID replay idempotent; old-format message archived by version guard:',repeat,failed_schema)

    rt,ru=t.login(953,p)
    key='lock:token:order:'+str(ru)
    assert t.redis('HSET',key,'v05-fixture:1','1')==1
    assert t.redis('PEXPIRE',key,6000)==1
    fault=reserve(p,a,rt)
    t.log_wait(0,'order='+fault+', attempt=1, reason=LOCK_BUSY')
    assert state(p,fault,rt)=='ACCEPTED' and pending()==1
    t.halt(0); p=launch(0,'v05-a-restart')
    committed(p,fault,rt); t.wait(pending,0)
    assert stocks(a)==('2','2')
    t.note('killed worker; new consumer recovered the same order:',fault,stocks(a))

    rollback,_=t.login(954,p)
    t.sql("CREATE TRIGGER v05_test_reject_order BEFORE INSERT ON token_order FOR EACH ROW SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='V05_TEST_INSERT_ABORT'")
    try:
        inserted=reserve(p,a,rollback)
        t.log_wait(0,'order='+inserted+', attempt=1, reason=TRANSACTION_FAILED')
        assert stocks(a)==('2','1') and pending()==1
    finally: t.sql('DROP TRIGGER v05_test_reject_order')
    committed(p,inserted,rollback); t.wait(pending,0)
    assert stocks(a)==('1','1')
    t.note('SQL insert failure rolled back MySQL decrement; recovered:',inserted,stocks(a))

    q=launch(1,'v05-b'); c=activity(p,admin,6,'V05 acceptance concurrency')
    users=[t.login(i,p)[0] for i in range(955,961)]
    with concurrent.futures.ThreadPoolExecutor(max_workers=12) as pool:
        calls=[pool.submit(request,port,'/activities/{}/seckill'.format(c),token,None,True) for port in (p,q) for token in users]
        accepted=[r['data'] for status,r in (f.result() for f in calls) if status==200 and r['success']]
    assert len(accepted)==len(set(accepted))==6
    t.wait(lambda: t.sql('select count(*) from token_order where activity_id='+str(c)),'6')
    t.wait(pending,0)
    assert stocks(c)==('0','0')
    t.note('two running instances, 12 requests, 6 accepted, 6 orders, stock:',stocks(c),'PEL:',pending())


if __name__=='__main__':
    t.OUT.mkdir(exist_ok=True)
    bridge=t.Bridge(); threading.Thread(target=bridge.serve_forever,daemon=True).start()
    try: main(bridge)
    finally:
        for slot in list(t.workers): t.halt(slot)
        bridge.shutdown(); bridge.server_close()
