#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""T2 库存释放脚本的 mode 参数验收（不依赖 MySQL / 后端进程）。

为什么单独做这一层：
  T2 的关单链路里，唯一"改动了既有脚本"的地方就是 release-token-stock.lua 新增的
  ARGV[6]（FULL / KEEP_BUYER）。这段脚本同时被 A 类（建单失败补偿）和 B 类（超时关单补偿）
  使用，一旦把 A 类的行为改坏，受伤的是已经上线的那条链路。
  所以先用脚本级测试把两种 mode 的差异钉死，再谈关单事务。

两种 mode 的差别只有一个动作：
  FULL        —— 释放库存的同时把用户从 buyers 集合移除（建单失败，用户应当能重抢）
  KEEP_BUYER  —— 保留 buyers 标记（订单关掉了，但 uq_user_activity 里还有这一行，
                 放行也只会走到 ALREADY_PURCHASED，白白多一轮预占+补偿）

跑法：
  python src/test/tokenhub_t2_release_mode.py
  CONTAINER=tokenhub-v06-test-redis python src/test/tokenhub_t2_release_mode.py

隔离约定：只碰 PREFIX 开头的 key，结束前全部删除；容器名与端口都要显式校验。
"""
import os
import subprocess
import sys

CONTAINER = os.environ.get('CONTAINER', 'tokenhub-v06-test-redis')
EXPECT_PORT = '6388'
PREFIX = 't2:selftest:'

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))


def die(msg):
    print('FAIL: ' + msg, file=sys.stderr)
    sys.exit(1)


def redis(*args, stdin=None):
    cmd = ['docker', 'exec', '-i', CONTAINER, 'redis-cli'] + [str(a) for a in args]
    p = subprocess.run(cmd, input=stdin, capture_output=True, text=True, encoding='utf-8')
    if p.returncode != 0:
        die('redis-cli failed: %s' % (p.stderr or p.stdout))
    return p.stdout.strip()


def guard():
    if not redis('PING').endswith('PONG'):
        die('redis not reachable in container %s' % CONTAINER)
    port = subprocess.run(['docker', 'port', CONTAINER, '6379/tcp'],
                          capture_output=True, text=True, encoding='utf-8').stdout.strip()
    actual = port.rsplit(':', 1)[-1] if port else ''
    if actual != EXPECT_PORT:
        die('container %s maps to %s, expected %s — refusing to run' % (CONTAINER, actual, EXPECT_PORT))


def cleanup():
    keys = redis('--scan', '--pattern', PREFIX + '*').split()
    if keys:
        redis('DEL', *keys)


def k(name):
    return PREFIX + name


# ---- 与 RedisConstants 保持一致（改那里就要改这里，测试会立刻发现不一致）----
def stock_key(a):
    return k('stock:%d' % a)


def activity_key(a):
    return k('activity:%d' % a)


def buyers_key(a):
    return k('buyers:%d' % a)


def owners_key(a):
    return k('owners:%d' % a)


def reservations_key(a):
    return k('reservations:%d' % a)


def receipt_key(o):
    return k('receipt:%d' % o)


def release(a, user, order, version, initial, mode=None):
    """执行 release-token-stock.lua；mode=None 表示像老调用方一样不传 ARGV[6]。"""
    with open(os.path.join(ROOT, 'src/main/resources/release-token-stock.lua'), encoding='utf-8') as f:
        script = f.read()
    keys = [stock_key(a), activity_key(a), buyers_key(a), owners_key(a),
            reservations_key(a), receipt_key(order)]
    args = [user, order, a, version, initial]
    if mode is not None:
        args.append(mode)
    out = redis('EVAL', script, len(keys), *[str(x) for x in keys], *[str(x) for x in args])
    try:
        return int(out)
    except ValueError:
        die('release-token-stock.lua returned non-integer: %r' % out)


def seed(a, user, order, stock, version=1):
    """造出"一次成功预占之后"的 Redis 状态。"""
    redis('SET', stock_key(a), stock)
    redis('HSET', activity_key(a), 'version', version)
    redis('SADD', buyers_key(a), user)
    redis('HSET', owners_key(a), user, order)
    redis('HSET', reservations_key(a), order, '%s:%s:RESERVED' % (user, version))
    redis('SET', receipt_key(order), '%s:%s:%s:RESERVED' % (user, a, version))


def check(label, actual, expected):
    ok = actual == expected
    print('%-62s %-8s %s' % (label, 'ok' if ok else 'FAILED', 'got=%r want=%r' % (actual, expected)))
    if not ok:
        die(label)


def main():
    guard()
    cleanup()
    cases = 0
    print('== T2 release-token-stock mode self test (redis %s)' % EXPECT_PORT)

    # --- 1. 不传 ARGV[6] = FULL，A 类老调用方行为必须一字不变 ---------------
    a, u, o = 910001, 940001, 1910001
    seed(a, u, o, 3)
    check('1.1 default mode (no ARGV[6]) releases -> 1', release(a, u, o, 1, 4), 1)
    check('1.2 stock incremented', redis('GET', stock_key(a)), '4')
    check('1.3 buyer removed (default = FULL)', redis('SISMEMBER', buyers_key(a), u), '0')
    check('1.4 receipt flipped to RELEASED', redis('GET', receipt_key(o)), '%s:%s:1:RELEASED' % (u, a))
    check('1.5 owners entry removed', redis('HEXISTS', owners_key(a), u), '0')
    check('1.6 reservations entry flipped', redis('HGET', reservations_key(a), o), '%s:1:RELEASED' % u)
    cases += 6

    # --- 2. 重复调用幂等：返回 2，库存不再增加 -----------------------------
    check('2.1 replay returns 2 (already released)', release(a, u, o, 1, 4), 2)
    check('2.2 replay did not add stock twice', redis('GET', stock_key(a)), '4')
    cases += 2

    # --- 3. 显式传 'FULL' 与默认等价 --------------------------------------
    a, u, o = 910002, 940002, 1910002
    seed(a, u, o, 3)
    check('3.1 explicit FULL releases -> 1', release(a, u, o, 1, 4, 'FULL'), 1)
    check('3.2 explicit FULL removes buyer', redis('SISMEMBER', buyers_key(a), u), '0')
    cases += 2

    # --- 4. KEEP_BUYER：库存回来了，但买家标记保留 -------------------------
    a, u, o = 910003, 940003, 1910003
    seed(a, u, o, 3)
    check('4.1 KEEP_BUYER releases -> 1', release(a, u, o, 1, 4, 'KEEP_BUYER'), 1)
    check('4.2 stock incremented', redis('GET', stock_key(a)), '4')
    check('4.3 buyer flag kept', redis('SISMEMBER', buyers_key(a), u), '1')
    check('4.4 receipt flipped to RELEASED', redis('GET', receipt_key(o)), '%s:%s:1:RELEASED' % (u, a))
    check('4.5 owners entry still removed', redis('HEXISTS', owners_key(a), u), '0')
    cases += 5

    # --- 5. KEEP_BUYER 幂等 ------------------------------------------------
    check('5.1 replay returns 2', release(a, u, o, 1, 4, 'KEEP_BUYER'), 2)
    check('5.2 replay did not add stock twice', redis('GET', stock_key(a)), '4')
    cases += 2

    # --- 6. KEEP_BUYER 的前置条件：buyers 里必须有这个人 --------------------
    # 若买家标记已经丢了（例如同一条订单被 FULL 释放过），脚本会返回 0 而不是 1，
    # 补偿任务据此进 REVIEW。这条用例的作用是把"返回 0 而不是静默成功"钉死。
    a, u, o = 910004, 940004, 1910004
    seed(a, u, o, 3)
    redis('SREM', buyers_key(a), u)
    check('6.1 KEEP_BUYER without buyer flag -> 0', release(a, u, o, 1, 4, 'KEEP_BUYER'), 0)
    check('6.2 nothing written on refusal (stock)', redis('GET', stock_key(a)), '3')
    check('6.3 nothing written on refusal (receipt)', redis('GET', receipt_key(o)), '%s:%s:1:RESERVED' % (u, a))
    cases += 3

    # --- 7. 保护条件：版本不符 / 库存已满 / 所有权不符 --------------------
    a, u, o = 910005, 940005, 1910005
    seed(a, u, o, 3)
    check('7.1 version mismatch -> 0', release(a, u, o, 2, 4), 0)
    check('7.2 version mismatch wrote nothing', redis('GET', stock_key(a)), '3')
    cases += 2

    a, u, o = 910006, 940006, 1910006
    seed(a, u, o, 4)                       # 库存已满 == initial
    check('7.3 stock already at initial -> 0 (no over-refund)', release(a, u, o, 1, 4), 0)
    check('7.4 stock unchanged', redis('GET', stock_key(a)), '4')
    cases += 2

    a, u, o = 910007, 940007, 1910007
    seed(a, u, o, 3)
    redis('HSET', owners_key(a), u, '9999999')   # 所有权指向别的订单
    check('7.5 ownership mismatch -> 0', release(a, u, o, 1, 4), 0)
    check('7.6 ownership mismatch wrote nothing', redis('GET', stock_key(a)), '3')
    cases += 2

    # --- 8. 并发：同一条订单 10 个线程同时释放，只能加 1 ------------------
    import threading
    a, u, o = 910008, 940008, 1910008
    seed(a, u, o, 3)
    out = [None] * 10
    barrier = threading.Barrier(10)

    def worker(i):
        barrier.wait()
        out[i] = release(a, u, o, 1, 4, 'KEEP_BUYER')

    ts = [threading.Thread(target=worker, args=(i,)) for i in range(10)]
    for t in ts:
        t.start()
    for t in ts:
        t.join()
    check('8.1 exactly one concurrent release wins', out.count(1), 1)
    check('8.2 the other nine see already-released', out.count(2), 9)
    check('8.3 stock increased by exactly 1', redis('GET', stock_key(a)), '4')
    cases += 3

    cleanup()
    print('\n== %d assertions passed; keys cleaned' % cases)
    print('T2 release mode self test completed.')


if __name__ == '__main__':
    main()
