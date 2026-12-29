"""Real HTTP/MySQL/Redis integration; use only throwaway tokenhub_v06_test.
Arguments: jar, mysql cli, evidence directory. Password via TOKENHUB_TEST_DB_PASSWORD.
"""
import os, subprocess, time
from concurrent.futures import ThreadPoolExecutor
from urllib.error import HTTPError
import tokenhub_v03_integration as t

t.DB='tokenhub_v06_test'; t.REDIS='tokenhub-v06-test-redis'; t.STREAM='stream.token.orders.v2'
PORT=18088

# Isolation guard: this suite performs destructive acts (DROP-free but includes
# UPDATE on stock/time, CREATE TRIGGER, docker pause, kill -9). It must never
# resolve to the dev environment. See docs/T4-隔离测试环境.md.
def assert_isolated():
    assert t.DB.endswith('_test') and t.DB != 'tokenhub_dev', f'refusing: DB={t.DB}'
    assert PORT == 18088, f'refusing: port={PORT}, expected 18088'
    port = subprocess.check_output(['docker', 'port', t.REDIS, '6379/tcp']).decode().strip()
    assert port.endswith(':6388'), f'refusing: redis maps to {port}, expected 6388'
    assert t.sql('SELECT DATABASE()') == t.DB, 'refusing: mysql session is on the wrong schema'
    expected = os.environ.get('EXPECTED_TABLES', '24')
    assert t.sql(f"SELECT COUNT(*) FROM information_schema.tables WHERE table_schema='{t.DB}'") == expected, \
        f'refusing: test schema is not the expected {expected}-table build - run scripts/test-env-up.sh'
    print('isolation ok:', t.DB, t.REDIS, PORT)

# The application and the mysql client run as a restricted account that only has
# privileges on the *_test schema. root is reserved for scripts/test-env-up.sh.
os.environ.setdefault('TOKENHUB_TEST_DB_USER', 'tokenhub_test')

def start(name):
    env=dict(os.environ,TOKENHUB_DB_USER=os.environ.get('TOKENHUB_TEST_DB_USER','tokenhub_test'),TOKENHUB_DB_PASSWORD=t.PASSWORD,TOKENHUB_ADMIN_USER_IDS='900001',TOKENHUB_ENABLE_MOCK='true')
    log=t.OUT/(name+'.log')
    with log.open('wb') as file:
        p=subprocess.Popen([t.JAVA,'-Dfile.encoding=UTF-8','-jar',t.JAR,'--spring.config.name=tokenhub-env','--spring.profiles.active=v06-test','--spring.redis.timeout=2s'],env=env,stdout=file,stderr=subprocess.STDOUT)
    t.workers[0]=(p,log)
    def ready():
        text=log.read_text(encoding='utf-8',errors='replace')
        if p.poll() is not None: raise RuntimeError(text[-3000:])
        return 'Tomcat started' in text and ('group created from 0-0' in text or 'Using existing order stream group' in text)
    t.wait(ready,timeout=45)


def req(path,token=None,body=None,post=False):
    try:return 200,t.request(PORT,path,body,token,post)
    except HTTPError as e:return e.code,None


def ok(path,token=None,body=None,post=False):
    status,result=req(path,token,body,post);assert status==200 and result.get('success'),(path,status,result)
    return result.get('data')


def main():
    assert_isolated()
    start('v06-a')
    buyer_fixture=int(os.environ.get('TOKENHUB_TEST_BUYER_FIXTURE','941'))
    admin,_=t.login(999,PORT); buyer,uid=t.login(buyer_fixture,PORT); other,_=t.login(buyer_fixture+1,PORT)
    def activity(pkg=1):
        now=int(time.time()); a=ok('/activities',admin,dict(packageId=pkg,title='V06 checkout fixture',priceCents=1250,stock=4,beginEpoch=now-60,endEpoch=now+3600));ok(f'/activities/{a}/publish',admin,post=True);return a
    def reserve(a):return ok(f'/activities/{a}/seckill',buyer,post=True)
    def order(a):
        oid=reserve(a); t.wait(lambda:ok(f'/order/{oid}/status',buyer)['status'],'CREATED');return oid
    def pay(oid,token=buyer):return ok(f'/order/{oid}/mock-pay',token,post=True)
    def ledger(oid):return t.sql(f'SELECT (SELECT COUNT(*) FROM token_mock_payment WHERE order_id={oid}),(SELECT COUNT(*) FROM token_transaction WHERE business_id={oid})')
    def events(oid):return t.sql(f'SELECT COUNT(*) FROM token_outbox WHERE aggregate_id={oid}')
    def settled(oid,timeout=60):
        # V0.7 split payment from delivery, so "paid" and "granted" are two separate
        # observations. Asserting on the settled state - rather than on the balance right
        # after the HTTP call - is the correct assertion for an asynchronous system, not a
        # weakened one: it still fails if the grant never happens.
        t.wait(lambda:ok(f'/order/{oid}',buyer)['orderStatus'],'MOCK_SETTLED',timeout)
    a=activity(); oid=order(a)
    assert req(f'/order/{oid}/mock-pay',post=True)[0]==401
    assert req(f'/order/{oid}/mock-pay',other,post=True)[0]==404
    assert req('/account/list')[0]==401 and ok('/account/list',other)==[]
    assert ok('/account/transactions?userId='+str(uid),other)['total']==0
    with ThreadPoolExecutor(max_workers=10) as pool: paid=list(pool.map(lambda _:pay(oid),range(10)))
    # V0.7: two of these ten receipts may differ from the rest, and that is correct - the
    # first ones say PAID/ PENDING, one that lands after the consumer finished says
    # MOCK_SETTLED / GRANTED. Asserting byte equality would now be asserting that the grant
    # is synchronous, which is precisely what this round removed. What must NOT vary is the
    # money, and that is what is asserted instead.
    assert {(r['orderId'],r['tokenCount']) for r in paid}=={(str(oid),'100000')},paid
    assert t.sql(f'SELECT COUNT(*) FROM token_mock_payment WHERE order_id={oid}')=='1'
    assert events(oid)=='1','a repeated payment must not create a second business event'
    settled(oid)
    assert ledger(oid)=='1\t1'
    replay=pay(oid)
    assert replay['status']=='MOCK_SETTLED' and replay['grantStatus']=='GRANTED',replay
    assert replay['tokenCount']=='100000' and replay['balanceAfter']=='100000'
    t.note('ten concurrent pays plus replay: one payment, one event, one grant',oid,replay['balanceAfter'])
    ids=[order(activity()),order(activity())]
    with ThreadPoolExecutor(max_workers=2) as pool:list(pool.map(pay,ids))
    for i in ids:settled(i)
    assert ok('/account/list',buyer)[0]['balance']=='300000'
    m=order(activity(2));pay(m);settled(m)
    assert [(x['modelId'],x['balance']) for x in ok('/account/list',buyer)]==[('1','300000'),('2','20000')]
    assert ok('/account/transactions?modelId=1',buyer)['total']==3
    t.note('different orders same account; model isolation and owner queries passed')
    rb=order(activity());t.sql_root("CREATE TRIGGER v06_test_fail_grant BEFORE INSERT ON token_transaction FOR EACH ROW SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='V06_TEST_LEDGER_ABORT'")
    try:
        # V0.7: the ledger insert left the payment transaction. The payment now succeeds
        # (money taken, event durable) and the failure surfaces in the consumer, which
        # retries. The invariant under test is unchanged - the balance must not move while
        # the ledger write is impossible - only the point at which it is observed.
        pay(rb)
        t.wait(lambda:t.sql(f'SELECT status FROM token_order WHERE id={rb}'),'PAID')
        t.wait(lambda:t.sql(f'SELECT attempts FROM token_grant WHERE order_id={rb}'),'1')
        assert ledger(rb)=='1\t0',ledger(rb)
        assert ok('/account/list',buyer)[0]['balance']=='300000'
    finally:t.sql_root('DROP TRIGGER v06_test_fail_grant')
    # The bounded retry through the TTL queue finishes the job once the blocker is gone.
    settled(rb,90)
    assert ledger(rb)=='1\t1' and ok('/account/list',buyer)[0]['balance']=='400000'
    t.note('ledger failure no longer aborts the payment; the consumer retried and granted exactly once',rb)

    a=activity(); lock='lock:token:order:'+str(uid)
    t.redis('HSET',lock,'v06-fixture:1','1');t.redis('PEXPIRE',lock,6500)
    inflight=reserve(a);t.log_wait(0,'order='+inflight+', attempt=1, reason=LOCK_BUSY')
    inspect=lambda:oka(a,admin)
    view=inspect();assert view['inflight']==1 and view['classification']=='CONSISTENT_SAMPLE',view
    assert req(f'/admin/stock/{a}/reconcile',other)[0]==403
    assert t.redis('GET','token:stock:v1:'+str(a))=='3'
    t.wait(lambda:ok(f'/order/{inflight}/status',buyer)['status'],'CREATED',45)
    assert t.redis('GET','token:stock:v1:'+str(a))=='3'
    assert inspect()['classification']=='CONSISTENT_SAMPLE'
    t.redis('DECR','token:stock:v1:'+str(a));assert 'REDIS_STOCK_EXCLUDING_KNOWN_RESERVATIONS_DIFFERS' in inspect()['reasons'];t.redis('INCR','token:stock:v1:'+str(a))
    t.note('temporary lock leaves stock reserved; audit separates in-flight from actual drift',inflight)

    a=activity();t.sql('UPDATE seckill_activity SET stock=0 WHERE id='+str(a))
    t.sql_root("CREATE TRIGGER v06_test_block_done BEFORE UPDATE ON token_stock_task FOR EACH ROW SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='V06_TEST_CRASH_WINDOW'")
    try:
        failed=reserve(a)
        t.wait(lambda:t.redis('GET','token:reservation:v1:'+failed),f'{uid}:{a}:1:RELEASED',45)
        assert t.sql(f'SELECT state FROM token_stock_task WHERE order_id={failed}')=='READY'
        assert t.redis('GET','token:stock:v1:'+str(a))=='4'
        for i in range(3):t.redis('XADD',t.STREAM,'*','schemaVersion',2,'userId',uid,'activityId',a,'activityVersion',1,'id',failed)
        t.halt(0)
    finally:t.sql_root('DROP TRIGGER v06_test_block_done')
    start('v06-restart')
    t.wait(lambda:t.sql(f'SELECT state FROM token_stock_task WHERE order_id={failed}'),'DONE',45)
    assert t.sql(f'SELECT COUNT(*) FROM token_order WHERE id={failed}')=='0' and t.redis('GET','token:stock:v1:'+str(a))=='4'
    t.note('terminal release followed by DB acknowledgement failure and kill; restart marks DONE with no duplicate release',failed)

    a=activity();t.sql('UPDATE seckill_activity SET stock=0 WHERE id='+str(a))
    # Keep a due task in SQL, then stop only the dedicated Redis listener before worker restart.
    t.sql_root("CREATE TRIGGER v06_test_delay_task BEFORE INSERT ON token_stock_task FOR EACH ROW SET NEW.next_attempt=TIMESTAMPADD(SECOND,12,NOW())")
    try:
        outage=reserve(a);t.wait(lambda:t.sql(f'SELECT state FROM token_stock_task WHERE order_id={outage}'),'READY')
    finally:t.sql_root('DROP TRIGGER v06_test_delay_task')
    subprocess.check_call(['docker','pause',t.REDIS])
    try:
        t.wait(lambda:t.sql(f'SELECT state FROM token_stock_task WHERE order_id={outage}'),'RETRY',40)
    finally:subprocess.check_call(['docker','unpause',t.REDIS])
    t.wait(lambda:t.sql(f'SELECT state FROM token_stock_task WHERE order_id={outage}'),'DONE',45)
    assert t.redis('GET','token:stock:v1:'+str(a))=='4'
    t.note('Redis outage retained durable task, retry restored only one stock unit',outage)
    t.note('V06 acceptance completed. All receipts use mock settlement; no real funds.')


def oka(a,admin):return ok(f'/admin/stock/{a}/reconcile',admin)

if __name__=='__main__':
    t.OUT.mkdir(exist_ok=True)
    try:main()
    finally:
        for slot in list(t.workers):t.halt(slot)
