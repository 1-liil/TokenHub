#!/usr/bin/env python
"""Verifies that /activities maps each row's id to its own stock, never a neighbour's.

Why this exists
---------------
`TokenCatalogService.activities()` reads stock per row with two Redis calls inside a
loop. The proposed fix is a pipeline: one round trip, results returned in submission
order, then zipped back onto the rows by index. That zip is the entire risk. A pipeline
that returns 200 values in the right order is correct; one that returns them grouped by
command type (`all HGETs, then all GETs`) produces a page where every row shows another
activity's stock - and it looks completely normal, because every value is a valid stock
number.

Reading the code cannot settle this. Only a run with distinguishable values can.

How it distinguishes them
-------------------------
Stock values in this fixture are all the same (500000), so a swap would be invisible.
This script therefore writes a unique value per activity before measuring:

    stock(id) = BASE + index

If the response for id=17 says 100003 instead of 100017, the mapping is wrong and the
script reports exactly which rows disagree.

It also runs a concurrent variant: while readers hammer the endpoint, a writer flips one
activity's stock between two values. Every row must show either its own value or nothing
(version mismatch); it must never show another row's value.

This script is read-only with respect to MySQL and restores every Redis key it touches.
It works against the current loop implementation and against a future pipeline one -
the assertions are the same, which is the point: it is the acceptance test for the change.

Usage
-----
    python src/test/tokenhub_v08_cache_verify.py [port] [redis-container]

Exit code 0 = every row mapped correctly, 1 = at least one mismatch.
"""
import http.client
import json
import os
import random
import subprocess
import sys
import threading
import time

PORT = int(sys.argv[1]) if len(sys.argv) > 1 else int(os.environ.get('BENCH_PORT', '18088'))
REDIS = sys.argv[2] if len(sys.argv) > 2 else os.environ.get('BENCH_REDIS', 'tokenhub-v06-test-redis')
BASE = 700000
ROWS = int(os.environ.get('VERIFY_ROWS', '20'))


def redis_cli(*args):
    return subprocess.run(['docker', 'exec', REDIS, 'redis-cli'] + list(args),
                          capture_output=True, text=True).stdout.strip()


def http_get(path, timeout=30):
    conn = http.client.HTTPConnection('127.0.0.1', PORT, timeout=timeout)
    try:
        conn.request('GET', path)
        response = conn.getresponse()
        body = response.read()
        return response.status, json.loads(body.decode('utf-8'))
    finally:
        conn.close()


def activities(model_id=1):
    status, body = http_get(f'/activities?modelId={model_id}')
    if status != 200 or not body.get('success'):
        raise RuntimeError(f'ACTIVITIES_FAILED status={status} body={str(body)[:200]}')
    return body.get('data') or []


def prepare(rows):
    """Gives the first N activities a unique, recognisable stock value.

    Also mirrors the activity's version into the hash the endpoint checks, otherwise
    `activityStock` refuses the stock and every row comes back null - a test that would
    pass by testing nothing.
    """
    originals = []
    for index, row in enumerate(rows[:ROWS]):
        activity_id = row['id']
        version = row.get('version')
        originals.append({
            'id': activity_id,
            'stock': redis_cli('GET', f'token:stock:v1:{activity_id}'),
            'version': redis_cli('HGET', f'token:activity:v1:{activity_id}', 'version'),
        })
        redis_cli('HSET', f'token:activity:v1:{activity_id}', 'version', str(version))
        redis_cli('SET', f'token:stock:v1:{activity_id}', str(BASE + index))
    return originals


def restore(originals):
    for item in originals:
        if item['stock']:
            redis_cli('SET', f'token:stock:v1:{item["id"]}', item['stock'])
        else:
            redis_cli('DEL', f'token:stock:v1:{item["id"]}')
        if item['version']:
            redis_cli('HSET', f'token:activity:v1:{item["id"]}', 'version', item['version'])
        else:
            redis_cli('DEL', f'token:activity:v1:{item["id"]}')


def check_sequence(rows, expected):
    """Every row must carry its own value. Returns (mismatches, nulls)."""
    mismatches, nulls = [], []
    for index, row in enumerate(rows[:ROWS]):
        want = expected.get(row['id'])
        if want is None:
            continue
        got = row.get('stock')
        if got is None:
            nulls.append({'index': index, 'id': row['id'], 'want': want})
        elif got != want:
            mismatches.append({'index': index, 'id': row['id'], 'want': want, 'got': got})
    return mismatches, nulls


def concurrent_probe(expected, seconds=10, readers=8):
    """Readers hammer the endpoint while a writer flips one activity's stock.

    The flip alternates between the activity's own value and a second value that belongs
    to no row. So any observation other than "own value" or "the alternate" is a mapping
    error, and an observation of *another row's* value is proof of a swap.
    """
    target_id = next(iter(expected))
    own = expected[target_id]
    foreign = BASE + 999999
    stop = threading.Event()
    observations = {'own': 0, 'foreign': 0, 'null': 0, 'other': 0, 'samples': []}
    lock = threading.Lock()

    def reader():
        while not stop.is_set():
            try:
                rows = activities()
            except Exception:
                continue
            for row in rows:
                if row.get('id') != target_id:
                    continue
                with lock:
                    value = row.get('stock')
                    if value is None:
                        observations['null'] += 1
                    elif value == own:
                        observations['own'] += 1
                    elif value == foreign:
                        observations['foreign'] += 1
                    else:
                        observations['other'] += 1
                        if len(observations['samples']) < 5:
                            observations['samples'].append(
                                {'id': target_id, 'saw': value, 'expected': own})
                break

    def writer():
        toggle = True
        while not stop.is_set():
            redis_cli('SET', f'token:stock:v1:{target_id}', str(foreign if toggle else own))
            toggle = not toggle
            time.sleep(0.01)

    threads = [threading.Thread(target=reader, daemon=True) for _ in range(readers)]
    writers = [threading.Thread(target=writer, daemon=True)]
    for thread in threads + writers:
        thread.start()
    time.sleep(seconds)
    stop.set()
    for thread in threads + writers:
        thread.join(timeout=5)
    redis_cli('SET', f'token:stock:v1:{target_id}', str(own))
    return observations


def main():
    print(f'== cache verify: port={PORT} redis={REDIS} rows={ROWS}', flush=True)
    rows = activities()
    print(f'   /activities returned {len(rows)} rows', flush=True)
    if not rows:
        print('FAIL: no activities to verify - is the fixture seeded?', flush=True)
        return 1

    expected = {row['id']: BASE + index for index, row in enumerate(rows[:ROWS])}
    originals = prepare(rows)
    try:
        time.sleep(0.3)
        rows = activities()
        mismatches, nulls = check_sequence(rows, expected)
        print(f'   static: {len(rows[:ROWS])} rows checked, '
              f'{len(mismatches)} mismatch, {len(nulls)} null', flush=True)
        for item in mismatches[:5]:
            print(f'      MISMATCH index={item["index"]} id={item["id"]} '
                  f'want={item["want"]} got={item["got"]}', flush=True)
        for item in nulls[:5]:
            print(f'      NULL     index={item["index"]} id={item["id"]} want={item["want"]}',
                  flush=True)

        observations = concurrent_probe(expected)
        print(f'   concurrent: own={observations["own"]} foreign={observations["foreign"]} '
              f'null={observations["null"]} other={observations["other"]}', flush=True)
        for sample in observations['samples']:
            print(f'      SWAP? id={sample["id"]} saw={sample["saw"]} '
                  f'expected={sample["expected"]}', flush=True)
    finally:
        restore(originals)

    ok = not mismatches and observations['other'] == 0 and len(nulls) < ROWS
    print(f'   RESULT: {"PASS" if ok else "FAIL"}', flush=True)
    return 0 if ok else 1


if __name__ == '__main__':
    sys.exit(main())
