#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""T1 验证码加固的脚本级验收（不依赖 MySQL / 后端进程）。

为什么单独做这一层：
  send-code.lua 和 verify-code.lua 的正确性只取决于 Redis 状态机，跟数据库无关。
  把它们单独测通，可以在没有测试库凭据的机器上验证"防重放 / 防轰炸 / 防穷举"三条性质，
  也是 T1 最核心的回归面。HTTP 端到端另由 tokenhub_v06_acceptance.py 覆盖。

跑法：
  python src/test/tokenhub_t1_verify_code.py
  CONTAINER=tokenhub-v06-test-redis python src/test/tokenhub_t1_verify_code.py

隔离约定：
  * 只碰 PREFIX 开头的 key，结束前全部删除
  * 只连 6388 的测试 Redis，容器名与端口都要显式校验，指错了直接退出
"""
import json
import os
import subprocess
import sys

CONTAINER = os.environ.get('CONTAINER', 'tokenhub-v06-test-redis')
EXPECT_PORT = '6388'
PREFIX = 't1:selftest:'

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))


def die(msg):
    print('FAIL: ' + msg, file=sys.stderr)
    sys.exit(1)


def redis(*args, stdin=None):
    """在测试容器内执行 redis-cli。"""
    cmd = ['docker', 'exec', '-i', CONTAINER, 'redis-cli'] + [str(a) for a in args]
    p = subprocess.run(cmd, input=stdin, capture_output=True, text=True, encoding='utf-8')
    if p.returncode != 0:
        die('redis-cli failed: %s' % (p.stderr or p.stdout))
    return p.stdout.strip()


def eval_script(path, keys, args):
    with open(os.path.join(ROOT, path), encoding='utf-8') as f:
        script = f.read()
    out = redis('EVAL', script, len(keys), *keys, *args)
    try:
        return int(out)
    except ValueError:
        die('script %s returned non-integer: %r' % (path, out))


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


def send(phone, code, code_ttl=120, cooldown=60):
    return eval_script('src/main/resources/send-code.lua',
                       [k('code:' + phone), k('cd:' + phone), k('fail:' + phone)],
                       [code, code_ttl, cooldown])


def verify(phone, code, max_attempts=5, fail_ttl=600):
    return eval_script('src/main/resources/verify-code.lua',
                       [k('code:' + phone), k('fail:' + phone)],
                       [code, max_attempts, fail_ttl])


def ttl(name):
    return int(redis('TTL', k(name)))


def check(label, actual, expected):
    ok = actual == expected
    print('%-58s %-8s %s' % (label, 'ok' if ok else 'FAILED', 'got=%r want=%r' % (actual, expected)))
    if not ok:
        die(label)
    return ok


def verify_concurrently(phone, code, n=10):
    """同一条验证码，n 个线程同时校验。返回各自的返回码列表。"""
    import threading
    out = [None] * n
    barrier = threading.Barrier(n)

    def worker(i):
        barrier.wait()
        out[i] = verify(phone, code)

    ts = [threading.Thread(target=worker, args=(i,)) for i in range(n)]
    for t in ts:
        t.start()
    for t in ts:
        t.join()
    return out


def main():
    guard()
    cleanup()
    cases = 0

    print('== T1 verify-code / send-code self test (redis %s)' % EXPECT_PORT)

    # --- 1. 冷却：60 秒内第二次发码必须被拒 -------------------------------
    check('1.1 first send accepted', send('13800000001', '111111'), 0)
    check('1.2 cooldown key exists with ~60s ttl', 55 <= ttl('cd:13800000001') <= 60, True)
    check('1.3 second send within 60s rejected', send('13800000001', '222222'), 1)
    check('1.4 rejected send did not overwrite code', redis('GET', k('code:13800000001')), '111111')
    cases += 4

    # --- 2. 一次性消费：正确码只能通过一次 -------------------------------
    check('2.1 correct code passes', verify('13800000001', '111111'), 0)
    check('2.2 code deleted after success', redis('EXISTS', k('code:13800000001')), '0')
    check('2.3 replay of same code fails (expired)', verify('13800000001', '111111'), 1)
    cases += 3

    # --- 3. 错误计数：4 次可重试，第 5 次锁死并删码 -----------------------
    send('13800000002', '333333')
    for i in range(1, 5):
        r = verify('13800000002', '999999')
        check('3.%d wrong code attempt %d -> mismatch' % (i, i), r, 2)
    check('3.5 fifth wrong attempt -> locked', verify('13800000002', '999999'), 3)
    check('3.6 code deleted once locked', redis('EXISTS', k('code:13800000002')), '0')
    check('3.7 correct code no longer usable after lock', verify('13800000002', '333333'), 1)
    cases += 7

    # --- 4. 重发新码会重置失败计数 ---------------------------------------
    send('13800000003', '444444')
    for _ in range(4):
        verify('13800000003', '000000')
    check('4.1 fail counter at 4', redis('GET', k('fail:13800000003')), '4')
    # 冷却还在，但这条用例要测的是"发码会清计数"，直接把冷却删掉模拟 60 秒后
    redis('DEL', k('cd:13800000003'))
    check('4.2 resend after cooldown accepted', send('13800000003', '555555'), 0)
    check('4.3 fail counter cleared by resend', redis('EXISTS', k('fail:13800000003')), '0')
    check('4.4 new code works on first try', verify('13800000003', '555555'), 0)
    cases += 4

    # --- 5. 边界：空 code / 已过期 -----------------------------------------
    check('5.1 verify without any code -> expired', verify('13800000009', '123456'), 1)
    send('13800000004', '666666')
    redis('DEL', k('code:13800000004'))     # 模拟 TTL 到期
    check('5.2 code expired -> expired code', verify('13800000004', '666666'), 1)
    cases += 2

    # --- 6. 失败计数 TTL 只在第一次失败时设置 -----------------------------
    send('13800000005', '777777')
    verify('13800000005', '000001')
    t1 = ttl('fail:13800000005')
    verify('13800000005', '000002')
    t2 = ttl('fail:13800000005')
    check('6.1 fail ttl set on first miss', 590 <= t1 <= 600, True)
    check('6.2 fail ttl not refreshed by later misses', t2 <= t1, True)
    cases += 2

    # --- 7. 并发：同一个码被 10 个请求同时校验，只能有 1 个通过 -----------
    # 这是 T1 最本质的一条：改之前"读 -> 比对 -> 往下走"是三步，10 个并发可能全部通过；
    # 改之后"读 + 比对 + 删除"在一段脚本内，等价于一次 CAS，DEL 之后别人读到 nil。
    send('13800000006', '888888', cooldown=60)
    results = verify_concurrently('13800000006', '888888', n=10)
    check('7.1 exactly one concurrent verify wins', results.count(0), 1)
    check('7.2 the other nine get 1 (code already consumed)', results.count(1), 9)
    cases += 2

    cleanup()
    print('\n== %d assertions passed; keys cleaned' % cases)
    print('T1 verify-code self test completed.')


if __name__ == '__main__':
    main()
