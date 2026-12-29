"""Manual integration acceptance. Requires a fresh isolated test schema and Redis container.
Never runs against legacy dev schemas. No third-party Python packages required.
Set TOKENHUB_TEST_DB_PASSWORD in the environment before running.
"""
import concurrent.futures
import datetime as dt
import json
import os
import pathlib
import socket
import socketserver
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request

JAR, MYSQL, OUT = sys.argv[1:4]
OUT = pathlib.Path(OUT)
V04 = os.environ.get('TOKENHUB_RUN_V04') == '1'
DB = 'tokenhub_v04_test' if V04 else 'tokenhub_v03_test'
REDIS = 'tokenhub-v04-test-redis' if V04 else 'tokenhub-v03-redis'
REDIS_PORT = '6385' if V04 else '6383'
admin_tokens = {}
PASSWORD = os.environ['TOKENHUB_TEST_DB_PASSWORD']
JAVA = os.environ.get('TOKENHUB_TEST_JAVA', 'java')
STREAM = 'stream.orders'
GROUP = 'g1'
FAIL = 'stream.orders:failures:g1'
PORTS = (18081, 18082)
PROXY_PORT = 13307
workers = {}


def run(args, env=None):
    return subprocess.check_output(args, env=env, stderr=subprocess.STDOUT, timeout=15).decode('utf-8', 'replace').strip()


# The test MySQL is a container on a non-default port (127.0.0.1:13306), not the host
# service on :3306. Without an explicit -P every query would silently run against the
# host instance, i.e. the dev schema this suite is forbidden to touch.
DB_PORT = os.environ.get('TOKENHUB_DB_PORT', '3306')


def sql(stmt):
    user = os.environ.get('TOKENHUB_TEST_DB_USER', 'root')
    return run([MYSQL, '--default-character-set=utf8mb4', '-h127.0.0.1', '-P' + DB_PORT, '-u' + user, '-NB', DB, '-e', stmt],
               dict(os.environ, MYSQL_PWD=PASSWORD))


def sql_root(stmt):
    """Privileged helper for steps the restricted app account must NOT be able to do.

    MySQL has log_bin=1 and log_bin_trust_function_creators=0 on this host, so
    CREATE TRIGGER requires SUPER. Fault injection therefore runs as root while
    the application keeps a schema-scoped account. The app account never gets SUPER.
    """
    root = os.environ.get('TOKENHUB_DB_ROOT_PASSWORD')
    assert root, 'TOKENHUB_DB_ROOT_PASSWORD is required for privileged test steps (trigger injection)'
    return run([MYSQL, '--default-character-set=utf8mb4', '-h127.0.0.1', '-P' + DB_PORT, '-uroot', '-NB', DB, '-e', stmt],
               dict(os.environ, MYSQL_PWD=root))


def r(*args):
    return run(['docker', 'exec', REDIS, 'redis-cli', '--json', *map(str, args)])


def redis(*args):
    return json.loads(r(*args))


def note(label, *args):
    print(label, *args, flush=True)


def wait(poll, expected=True, timeout=25):
    end = time.monotonic() + timeout
    got = None
    while time.monotonic() < end:
        got = poll()
        if got == expected:
            return got
        time.sleep(.25)
    raise AssertionError((expected, got))


def request(port, path, body=None, token=None, post=False):
    headers = {'Content-Type': 'application/json'}
    if token: headers['authorization'] = token
    content = json.dumps(body).encode('utf-8') if body is not None else (b'' if post else None)
    req = urllib.request.Request('http://127.0.0.1:{}{}'.format(port, path), content, headers)
    with urllib.request.urlopen(req, timeout=6) as result:
        return json.loads(result.read().decode('utf-8'))


class Bridge(socketserver.ThreadingTCPServer):
    allow_reuse_address = True
    daemon_threads = True

    def __init__(self):
        super().__init__(('127.0.0.1', PROXY_PORT), Handler)
        self.available = True
        self.connections = set()
        self.lock = threading.Lock()

    def cut(self):
        with self.lock:
            self.available = False
            for pair in list(self.connections):
                for sock in pair:
                    try: sock.shutdown(socket.SHUT_RDWR)
                    except OSError: pass


class Handler(socketserver.BaseRequestHandler):
    def handle(self):
        bridge = self.server
        with bridge.lock:
            if not bridge.available: return
            backend = socket.create_connection(('127.0.0.1', 3306), timeout=3)
            backend.settimeout(None)
            pair = self.request, backend
            bridge.connections.add(pair)

        def pump(src, dst):
            try:
                while True:
                    data = src.recv(65536)
                    if not data: break
                    dst.sendall(data)
            except OSError:
                pass
            finally:
                try: dst.shutdown(socket.SHUT_WR)
                except OSError: pass

        helper = threading.Thread(target=pump, args=pair, daemon=True)
        helper.start()
        try: pump(backend, self.request)
        finally:
            backend.close()
            with bridge.lock: bridge.connections.discard(pair)


def start(slot, name):
    port = PORTS[slot]
    log = OUT / (name + '.log')
    env = dict(os.environ, SPRING_DATASOURCE_PASSWORD=PASSWORD,
               SPRING_DATASOURCE_DRIVER_CLASS_NAME='com.mysql.jdbc.Driver', SPRING_DATASOURCE_USERNAME='root', SPRING_REDIS_HOST='127.0.0.1', SPRING_REDIS_PORT=REDIS_PORT,
               SPRING_REDIS_DATABASE='0', SPRING_DATASOURCE_URL=(
                   'jdbc:mysql://127.0.0.1:{}/{}?useSSL=false&serverTimezone=Asia/Shanghai&connectTimeout=1500&socketTimeout=3000'
                   .format(PROXY_PORT, DB)))
    if V04:
        env.update(TOKENHUB_DB_USER='root', TOKENHUB_DB_PASSWORD=PASSWORD, TOKENHUB_ADMIN_USER_IDS='900001',
                   SPRING_CONFIG_NAME='tokenhub-env', SPRING_PROFILES_ACTIVE='test')
    with log.open('wb') as stream:
        process = subprocess.Popen([JAVA, '-Dfile.encoding=UTF-8', '-jar', JAR, '--server.address=127.0.0.1',
                                    '--server.port={}'.format(port), '--tokenhub.orders.enabled=true',
                                    '--tokenhub.orders.pending-min-idle-ms=1600',
                                    '--spring.datasource.hikari.connection-timeout=2000'], stdout=stream,
                                   stderr=subprocess.STDOUT, env=env)
    workers[slot] = (process, log)

    def ready():
        if process.poll() is not None: raise RuntimeError(log.read_text(encoding='utf-8', errors='replace')[-6000:])
        text = log.read_text(encoding='utf-8', errors='replace')
        return 'Tomcat started' in text and ('group created from 0-0' in text or 'Using existing order stream group' in text)
    wait(ready, timeout=40)
    note('app', port, 'pid', process.pid, 'log', log.name)
    return port


def halt(slot):
    process, _ = workers.pop(slot)
    process.kill()  # Only a child created by this test runner.
    process.wait(timeout=10)


def login(i, port):
    phone = '19900000{:03d}'.format(i)
    assert request(port, '/user/code?phone=' + phone, post=True)['success']
    code = redis('GET', 'login:code:' + phone)
    token = request(port, '/user/login', {'phone': phone, 'code': code})['data']
    assert redis('EXISTS', 'login:token:' + token) == 1
    user = request(port, '/user/me', token=token)['data']['id']
    return token, user


def config(port, stock, name, lo=-60, hi=3600):
    now = dt.datetime.now(dt.timezone(dt.timedelta(hours=8)))
    fmt = lambda delta: (now + dt.timedelta(seconds=delta)).strftime('%Y-%m-%dT%H:%M:%S')
    if V04 and port not in admin_tokens:
        sql("INSERT INTO tb_user(id,phone,nick_name) VALUES(900001,'19900000999','V04 Operator') ON DUPLICATE KEY UPDATE id=id")
        admin_tokens[port] = login(999, port)[0]
    result = request(port, '/voucher/seckill', dict(title=name, type=1, stock=stock, payValue=100,
                                                     actualValue=200, beginTime=fmt(lo), endTime=fmt(hi)),
                     token=admin_tokens.get(port))
    assert result.get('success'), result
    voucher = result['data']
    assert redis('GET', 'seckill:stock:' + str(voucher)) == str(stock)
    assert redis('TYPE', 'seckill:activity:' + str(voucher)) == 'hash'
    return voucher


def reserve(port, token, vid):
    return request(port, '/voucher-order/seckill/' + str(vid), token=token, post=True)


def accept(port, token, vid):
    response = reserve(port, token, vid)
    assert response['success'] and isinstance(response['data'], str) and int(response['data']) > 2**53, response
    return response['data']


def count(order):
    assert str(order).isdigit()
    return sql('SELECT COUNT(*) FROM tb_voucher_order WHERE id=' + str(order))


def stock(vid):
    db = sql('SELECT stock FROM tb_seckill_voucher WHERE voucher_id={}'.format(vid))
    rc = redis('GET', 'seckill:stock:' + str(vid))
    return (db, rc)


def pending():
    return redis('XPENDING', STREAM, GROUP)[0]


def entries(n=20):
    return redis('XREVRANGE', STREAM, '+', '-', 'COUNT', n)


def message_for(oid):
    return next(row[0] for row in entries() if str(oid) in row[1])


def log_wait(slot, *texts):
    path = workers[slot][1]
    wait(lambda: all(s in path.read_text(encoding='utf-8', errors='replace') for s in texts))


def hold(user, ttl):
    key = 'lock:order:' + str(user)
    # Fixture emulates a live Redisson lease using its hash representation. It expires naturally.
    assert redis('HSET', key, 'integration-fixture:1', '1') == 1
    assert redis('PEXPIRE', key, ttl) == 1


def tests(bridge):
    assert sql('SELECT DATABASE(), (SELECT COUNT(*) FROM tb_voucher_order), (SELECT COUNT(*) FROM tb_voucher)') == DB + '\t0\t0'
    assert sql("SELECT COUNT(*) FROM information_schema.statistics WHERE table_schema=DATABASE() AND table_name='tb_voucher_order' AND index_name='uk_voucher_order_user_voucher' AND non_unique=0") == '2'
    assert redis('DBSIZE') == 0 and redis('EXISTS', STREAM) == 0
    first = start(0, 'instance-a')
    groups = redis('XINFO', 'GROUPS', STREAM)
    assert len(groups) == 1 and groups[0]['name'] == GROUP and groups[0]['last-delivered-id'] == '0-0', groups
    note('01 fresh Redis initialized:', groups)
    token, user = login(1, first)
    vid = config(first, 10, 'v03-basic')
    oid = accept(first, token, vid)
    wait(lambda: count(oid), '1')
    wait(pending, 0)
    assert stock(vid) == ('9', '9')
    note('02 committed:', oid, 'stock MySQL/Redis', stock(vid), 'PEL', pending(), 'message', message_for(oid))
    before = redis('XLEN', STREAM)
    dup = reserve(first, token, vid)
    assert not dup['success'] and dup['errorMsg'] == '不能重复下单' and redis('XLEN', STREAM) == before
    assert stock(vid) == ('9', '9')
    note('03 duplicate HTTP purchase rejected:', dup, 'stream length', before)
    replay = redis('XADD', STREAM, '*', 'id', oid, 'userId', user, 'voucherId', vid)
    log_wait(0, 'message=' + replay + ', order=' + oid + ', outcome=ALREADY_COMMITTED')
    wait(pending, 0)
    assert stock(vid) == ('9', '9') and count(oid) == '1'
    note('04 exact replay ACK:', replay, 'stock', stock(vid))
    distinct = str(int(oid) + 1234567)
    rejected = redis('XADD', STREAM, '*', 'id', distinct, 'userId', user, 'voucherId', vid)
    wait(lambda: redis('HEXISTS', FAIL, rejected), 1)
    assert count(distinct) == '0' and stock(vid) == ('9', '9')
    note('04b distinct order for same pair archived:', redis('HGET', FAIL, rejected))

    restart_token, restart_user = login(2, first)
    hold(restart_user, 6000)
    restart_id = accept(first, restart_token, vid)
    wait(pending, 1)
    log_wait(0, 'order=' + restart_id + ', attempt=1, reason=LOCK_BUSY')
    assert count(restart_id) == '0'
    pin = redis('XPENDING', STREAM, GROUP, '-', '+', 10)
    halt(0)
    first = start(0, 'instance-a-restarted')
    wait(lambda: count(restart_id), '1')
    wait(pending, 0)
    assert stock(vid) == ('8', '8')
    note('05 force-killed prior process, restored pending:', pin, 'order', restart_id, 'stock', stock(vid))

    db_token, _ = login(3, first)
    bridge.cut()
    db_id = accept(first, db_token, vid)
    log_wait(0, 'order=' + db_id + ', attempt=1, reason=TRANSACTION_FAILED')
    assert count(db_id) == '0' and pending() == 1 and stock(vid) == ('8', '7')
    note('06 while only test JDBC link down:', db_id, 'stock', stock(vid), 'pending', redis('XPENDING', STREAM, GROUP, '-', '+', 10))
    with bridge.lock: bridge.available = True
    wait(lambda: count(db_id), '1')
    wait(pending, 0)
    assert stock(vid) == ('7', '7')
    note('06 link restored:', db_id, 'stock', stock(vid), 'PEL', pending())

    lock_token, lock_user = login(4, first)
    hold(lock_user, 4500)
    lock_id = accept(first, lock_token, vid)
    log_wait(0, 'order=' + lock_id + ', attempt=1, reason=LOCK_BUSY')
    assert count(lock_id) == '0' and pending() == 1
    note('07 lock busy:', lock_id, 'pending', redis('XPENDING', STREAM, GROUP, '-', '+', 10))
    wait(lambda: count(lock_id), '1')
    wait(pending, 0)
    assert stock(vid) == ('6', '6')
    note('07 lease expired, original message recovered:', lock_id, 'stock', stock(vid))

    missing = reserve(first, token, 987654321)
    assert not missing['success'] and missing['errorMsg'] == '秒杀库存未初始化'
    future = config(first, 2, 'v03-future', lo=600, hi=1200)
    ended = config(first, 2, 'v03-ended', lo=-1200, hi=-600)
    invalid = config(first, 2, 'v03-invalid')
    wrong_key = 'seckill:order:' + str(invalid)
    assert redis('SET', wrong_key, 'not-a-set') == 'OK'
    start_result, end_result, wrong_result = (reserve(first, token, x) for x in [future, ended, invalid])
    assert [x['errorMsg'] for x in [start_result, end_result, wrong_result]] == ['秒杀尚未开始', '秒杀已结束', '秒杀数据状态异常，请稍后重试']
    assert all(stock(x) == ('2', '2') for x in [future, ended, invalid])
    note('08 validation with no stock mutation:', missing, start_result, end_result, wrong_result)

    second = start(1, 'instance-b')
    multi = config(first, 10, 'v03-multi')
    tokens = [login(i, first)[0] for i in range(5, 15)]
    with concurrent.futures.ThreadPoolExecutor(max_workers=20) as pool:
        futures = [pool.submit(reserve, port, t, multi) for port in (first, second) for t in tokens]
        replies = [f.result() for f in futures]
    accepted = [row['data'] for row in replies if row['success']]
    assert len(accepted) == len(set(accepted)) == 10 and all(isinstance(x, str) for x in accepted), replies
    wait(lambda: sql('SELECT COUNT(*) FROM tb_voucher_order WHERE voucher_id={}'.format(multi)), '10')
    wait(pending, 0)
    assert stock(multi) == ('0', '0')
    consumers = redis('XINFO', 'CONSUMERS', STREAM, GROUP)
    assert len(consumers) >= 3 and len({x['name'] for x in consumers}) == len(consumers)
    note('09 two live instances: 20 requests / 10 accepted:', accepted, 'stock', stock(multi), 'consumers', consumers)
    note('final MySQL order count:', sql('SELECT COUNT(*) FROM tb_voucher_order'), 'stream length:', redis('XLEN', STREAM),
         'failure records:', redis('HLEN', FAIL), 'pending:', pending())


if __name__ == '__main__':
    OUT.mkdir(exist_ok=True)
    bridge = Bridge()
    thread = threading.Thread(target=bridge.serve_forever, daemon=True)
    thread.start()
    try:
        tests(bridge)
    finally:
        for slot in list(workers): halt(slot)
        bridge.shutdown()
        bridge.server_close()
