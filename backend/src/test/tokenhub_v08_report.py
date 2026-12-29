#!/usr/bin/env python
"""Turns the raw benchmark evidence into the tables the report quotes.

Why this exists
---------------
Every number in the V0.8 report has to be traceable to a file a reviewer can open, and
recomputable without trusting the prose. This script reads the JSON that
tokenhub_v08_bench.py wrote and prints markdown; nothing here is typed in by hand, and
nothing here computes a figure the raw data does not contain.

Usage
-----
    python src/test/tokenhub_v08_report.py [evidence-dir ...]

With no arguments it uses the newest directory of each scenario. Aggregation across runs
is the median: three runs per level exist precisely because the variance is real (the
first cell of a run is measurably slower than the same cell once the JIT has settled), and
a mean over three would let one warmup-dominated sample drag a level down.
"""
import glob
import json
import os
import re
import statistics
import sys

ROOT = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'evidence')


def load(path):
    with open(path, encoding='utf-8') as handle:
        return json.load(handle)


def newest(pattern):
    found = sorted(glob.glob(os.path.join(ROOT, pattern)))
    return found[-1] if found else None


def med(values):
    values = [v for v in values if isinstance(v, (int, float))]
    return round(statistics.median(values), 2) if values else None


def f(value, digits=0):
    if value is None:
        return '-'
    if digits == 0:
        return f'{value:,.0f}'
    return f'{value:,.{digits}f}'


# ---------------------------------------------------------------------------
# Sweep
# ---------------------------------------------------------------------------
def sweep_section(paths):
    """Merges every sweep directory given, so a level's median spans all rounds.

    Three independent rounds exist because this host cannot reproduce its own numbers: the
    same 200-concurrency cell measured 2084, 2682 and 1258 QPS on three evenings, with the
    client's own CPU and the database's query rate falling in step with it. Reporting one
    round as "the" number would be a claim about the machine's mood, not the system. So the
    cells are pooled and the min-max range is printed next to every median.
    """
    paths = paths if isinstance(paths, list) else [paths]
    sources = [load(p) for p in paths]
    data = sources[0]
    cells = [c for d in sources for c in d['cells']]
    out = []
    for path in paths:
        out.append(f"Source: `{os.path.relpath(path, os.path.dirname(ROOT))}`")
    out.append(f"\nMerged cells: {len(cells)} "
               f"({len(paths)} independent rounds x {data['runs']} runs x "
               f"{len({c['concurrency'] for c in cells})} levels).\n")
    out.append(f"Mix (weights): {data['mix']} plus seckill {data['seckillShare']}; "
               f"users pool {data['usersPool']}; consumers {data['consumers']}; "
               f"warmup {data['warmupSeconds']}s; measure {data['measureSeconds']}s; "
               f"{data['runs']} runs per level; JVM heap {cells[0].get('jvmMem')}; "
               f"payment rate cap {cells[0].get('paymentMeter', {}).get('ratePerSecond')}/s.\n")

    out.append('### Throughput and latency by concurrency (median of runs)\n')
    out.append('| conc | QPS | QPS min-max | spread % | err % | P50 ms | P95 ms | P99 ms | payments | '
               'pay P50 | pay P95 | pay P99 | arrival P50 | arrival P95 | client CPU % |')
    out.append('|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|')
    levels = sorted({c['concurrency'] for c in cells})
    for level in levels:
        group = [c for c in cells if c['concurrency'] == level]
        # Per-endpoint percentiles are medians too, so one slow run cannot move a level.
        pay = lambda key: med([c['endpoints'].get('mock-pay', {}).get(key) for c in group])
        qs = [c['qps'] for c in group]
        # The spread is printed rather than hidden inside the median. This host runs the
        # broker, the database, the JVM and the load generator inside one 7.63 GiB VM, and
        # repeated cells differ by 10-20% for reasons that are not the system's: a median
        # without its range would read as a precision the machine does not have.
        out.append('| {conc} | {qps} | {lo}-{hi} | {sp} | {err} | {p50} | {p95} | {p99} | {pays} | '
                   '{pp50} | {pp95} | {pp99} | {ap50} | {ap95} | {cpu} |'.format(
                       conc=level,
                       qps=f(med(qs), 1),
                       lo=f(min(qs), 0) if qs else '-', hi=f(max(qs), 0) if qs else '-',
                       sp=f(100.0 * (max(qs) - min(qs)) / med(qs), 1) if qs and med(qs) else '-',
                       err=f(med([c['errorRate'] * 100 for c in group]), 2),
                       p50=f(med([c['endpoints']['order-list']['p50'] for c in group]), 1),
                       p95=f(med([c['endpoints']['order-list']['p95'] for c in group]), 1),
                       p99=f(med([c['endpoints']['order-list']['p99'] for c in group]), 1),
                       pays=f(med([c['payments'] for c in group])),
                       pp50=f(pay('p50'), 1), pp95=f(pay('p95'), 1), pp99=f(pay('p99'), 1),
                       ap50=f(med([c['arrival']['p50'] for c in group]), 1),
                       ap95=f(med([c['arrival']['p95'] for c in group]), 1),
                       cpu=f(med([c.get('clientCpuPercent') for c in group]), 1)))
    out.append('')

    out.append('### Per-endpoint P50 / P95 / P99 ms (median of runs)\n')
    names = [n for n in ('packages', 'seckill', 'order-list', 'order-detail',
                         'account-list', 'account-transactions', 'mock-pay')]
    out.append('| endpoint | ' + ' | '.join(f'{n} conc' for n in names) + ' |')
    out.append('|---|' + '---:|' * len(names))
    for level in levels:
        group = [c for c in cells if c['concurrency'] == level]
        row = []
        for name in names:
            p50 = med([c['endpoints'].get(name, {}).get('p50') for c in group])
            p99 = med([c['endpoints'].get(name, {}).get('p99') for c in group])
            row.append(f'{f(p50, 1)} / {f(p99, 1)}')
        out.append(f'| {level} | ' + ' | '.join(row) + ' |')
    out.append('')

    out.append('### Requests served per endpoint (sum over all cells)\n')
    total = {}
    for cell in cells:
        for name, stats in cell['endpoints'].items():
            entry = total.setdefault(name, {'count': 0, 'errors': 0})
            entry['count'] += stats['count']
            entry['errors'] += stats['count'] - stats['success']
    grand = sum(v['count'] for v in total.values())
    out.append('| endpoint | requests | errors | share |')
    out.append('|---|---:|---:|---:|')
    for name in sorted(total, key=lambda k: -total[k]['count']):
        entry = total[name]
        out.append(f'| {name} | {f(entry["count"])} | {entry["errors"]} | '
                   f'{100.0 * entry["count"] / grand:.1f}% |')
    out.append(f'| **total** | **{f(grand)}** | **{sum(v["errors"] for v in total.values())}** | 100% |')
    out.append('')

    out.append('### Correctness and resource observations (median of runs)\n')
    out.append('| conc | attempts | settled | ledger | grants | dup grants | outbox unsent | '
               'drain s | queue ready max | row lock waits | DB conns max | heap max MB | '
               'young GC | full GC |')
    out.append('|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|')
    for level in levels:
        group = [c for c in cells if c['concurrency'] == level]
        corr = lambda key: med([c['correctness'].get(key) for c in group])
        smp = lambda key, field: med([c['sampler'].get(key, {}).get(field) for c in group])
        out.append('| {conc} | {att} | {set} | {led} | {gr} | {dup} | {uns} | {dr} | '
                   '{qr} | {lk} | {cn} | {hp} | {yg} | {fg} |'.format(
                       conc=level, att=f(corr('attempted')), set=f(corr('settled')),
                       led=f(corr('ledgerRows')), gr=f(corr('grantRows')),
                       dup=f(corr('duplicateGrants')), uns=f(corr('outboxNotSent')),
                       dr=f(med([c.get('drainBarrierSeconds') for c in group]), 2),
                       qr=f(smp('queue_ready', 'max')),
                       lk=f(smp('row_lock_waits_delta', 'max')),
                       cn=f(smp('threads_connected', 'max')),
                       hp=f(smp('heap_used_mb', 'max')),
                       yg=f(smp('young_gc', 'last')), fg=f(smp('full_gc', 'last'))))
    out.append('')
    rec = data.get('reconcile') or {}
    out.append('Whole-database reconciliation after the sweep: ' +
               ', '.join(f'`{k}={v}`' for k, v in rec.items()) + '.\n')
    return '\n'.join(out)


# ---------------------------------------------------------------------------
# Multi-user / consumer concurrency
# ---------------------------------------------------------------------------
def users_section(paths):
    """One table across every consumer count, not one table per invocation.

    The experiment's whole point is a *comparison* - same accounts, same load, different
    consumer concurrency - and three separate tables leave the reader to do the subtraction.
    Merging them also makes the confound visible: if grant rate is flat across a row while
    the consumer count triples, the column next to it says why.
    """
    paths = paths if isinstance(paths, list) else [paths]
    sources = [load(p) for p in paths]
    cells = [c for d in sources for c in d['cells']]
    first = sources[0]
    out = [f"Sources: {len(paths)} payloads, {len(cells)} cells.\n"]
    out.append(f"Concurrency {first['concurrency']} in every cell, warmup "
               f"{first['warmupSeconds']}s, measure {first['measureSeconds']}s, "
               f"payment rate cap "
               f"{(first.get('paymentMeter') or {}).get('ratePerSecond')}/s.\n")
    out.append('| accounts | consumers | QPS | err % | pay P50 | pay P99 | arrival P50 | '
               'grants/s | row lock waits | DB conns max |')
    out.append('|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|')
    for cell in sorted(cells, key=lambda c: (str(c['poolSize']), c['consumers'])):
        e = cell['endpoints'].get('mock-pay', {})
        out.append('| {p} | {c} | {q} | {e} | {p50} | {p99} | {a} | {g} | {lw} | {cn} |'.format(
            p=cell['poolSize'], c=cell['consumers'], q=f(cell['qps'], 1),
            e=f(cell['errorRate'] * 100, 2), p50=f(e.get('p50'), 1), p99=f(e.get('p99'), 1),
            a=f(cell['arrival']['p50'], 1),
            g=f(cell['arrival']['count'] / max(1, cell.get('measureSeconds') or
                                               first['measureSeconds']), 2),
            lw=f(cell['rowLockWaits']['total']),
            cn=f((cell['sampler'].get('threads_connected') or {}).get('max'))))
    out.append('')
    for cell in sorted(cells, key=lambda c: (str(c['poolSize']), c['consumers'])):
        corr = cell.get('correctness') or {}
        out.append(f"- accounts `{cell['poolSize']}` / consumers `{cell['consumers']}`: "
                   + ', '.join(f'`{k}={v}`' for k, v in corr.items()))
    for data in sources:
        rec = data.get('reconcile') or {}
        out.append(f"\nReconciliation after consumers={data['consumers']}: "
                   + ', '.join(f'`{k}={v}`' for k, v in rec.items()))
    return '\n'.join(out)


# ---------------------------------------------------------------------------
# Backlog / outage
# ---------------------------------------------------------------------------
def backlog_section(paths):
    paths = paths if isinstance(paths, list) else [paths]
    sources = [load(p) for p in paths]
    cells = [c for d in sources for c in d['cells']]
    out = [f"Sources: {len(paths)} payloads, {len(cells)} backlog cells.\n"]
    out.append('| events | mode | publish s | publish /s | drain s | drain /s | '
               'consumer conc | correctness |')
    out.append('|---:|---|---:|---:|---:|---:|---:|---|')
    for cell in cells:
        corr = cell['correctness']
        out.append('| {n} | {m} | {ps} | {pr} | {ds} | {dr} | {c} | '
                   'settled {s} / ledger {l} / grants {g} / dup {d} / unsent {u} |'.format(
                       n=f(cell['size']), m=cell['mode'], ps=f(cell['publishSeconds'], 2),
                       pr=f(cell['publishRatePerSecond'], 1), ds=f(cell['drainSeconds'], 2),
                       dr=f(cell['ratePerSecond'], 1), c=cell['consumerConcurrency'],
                       s=f(corr.get('settled')), l=f(corr.get('ledgerRows')),
                       g=f(corr.get('grantRows')), d=f(corr.get('duplicateGrants')),
                       u=f(corr.get('outboxNotSent'))))
    out.append('')
    for data in sources:
        rec = data.get('reconcile') or {}
        if rec:
            out.append(f"Reconciliation ({data.get('mode', '?')} payload): "
                       + ', '.join(f'`{k}={v}`' for k, v in rec.items()))
    return '\n'.join(out)


# ---------------------------------------------------------------------------
# Soak
# ---------------------------------------------------------------------------
def soak_section(paths):
    path = paths[0] if isinstance(paths, list) else paths
    data = load(path)
    cell = data['cells'][0] if 'cells' in data else data
    out = [f"Source: `{os.path.relpath(path, os.path.dirname(ROOT))}`\n"]
    out.append(f"Concurrency {cell.get('concurrency')}, {cell.get('minutes')} minutes, "
               f"consumers {cell.get('consumerConcurrency')}.\n")
    out.append('| metric | value |')
    out.append('|---|---:|')
    for key in ('qps', 'errorRate', 'requests', 'payments'):
        if key in cell:
            out.append(f'| {key} | {cell[key]} |')
    if 'phases' in data:
        out.append('')
        out.append('| window | QPS | err % | list P99 | pay P99 | arrival P99 | '
                   'heap MB | full GC | queue | row locks | pool fail |')
        out.append('|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|')
        for phase in data['phases']:
            out.append('| {w} | {q} | {e} | {p} | {pp} | {a} | {h} | {g} | {u} | {l} | {f} |'
                       .format(w=phase.get('window'), q=f(phase.get('qps'), 1),
                               e=f((phase.get('errorRate') or 0) * 100, 2),
                               p=f(phase.get('p99'), 1), pp=f(phase.get('payP99'), 1),
                               a=f(phase.get('arrivalP99'), 1),
                               h=f(phase.get('heapMaxMb')), g=f(phase.get('fullGc')),
                               u=f(phase.get('queueMax')), l=f(phase.get('rowLockWaits')),
                               f=f(phase.get('poolAcquireFailures'))))
    if 'stability' in data:
        out.append('')
        out.append('| stability | value |')
        out.append('|---|---:|')
        for key, value in data['stability'].items():
            out.append(f'| {key} | {value} |')
    out.append('')
    rec = data.get('reconcile') or cell.get('reconcile') or {}
    out.append('Reconciliation: ' + ', '.join(f'`{k}={v}`' for k, v in rec.items()) + '.\n')
    return '\n'.join(out)


def main(argv):
    wanted = {'sweep': sweep_section, 'users': users_section,
              'backlog': backlog_section, 'soak': soak_section}
    dirs = argv[1:]
    if dirs:
        sources = {}
        for d in dirs:
            for name in wanted:
                # The per-cell files (sweep-50-1.json) are slices of the payload; rendering
                # them would double-count. Prefer the <scenario>-all.json aggregate and only
                # fall back to the slices when there is no aggregate (backlog writes one
                # file per size plus an aggregate, so either is fine).
                # backlog writes backlog-drain-all.json / backlog-outage-all.json, so the
                # aggregate name is <scenario>-<mode>-all rather than <scenario>-all.
                aggregate = sorted(glob.glob(os.path.join(d, f'*{name}-all.json'))) or \
                    sorted(glob.glob(os.path.join(d, f'*{name}-*all.json')))
                if aggregate:
                    sources.setdefault(name, []).extend(aggregate)
                    continue
                if name == 'users':
                    # users-c1.json is the aggregate for that consumer count;
                    # users-pool1-c1.json is its slice. Globbing *users-*.json picks up
                    # both and reports every cell twice.
                    for candidate in sorted(glob.glob(os.path.join(d, 'users-c*.json'))):
                        sources.setdefault(name, []).append(candidate)
                    continue
                for candidate in sorted(glob.glob(os.path.join(d, f'*{name}-*.json'))):
                    sources.setdefault(name, []).append(candidate)
    else:
        sources = {}
        for name in wanted:
            path = newest(f'*-bench-{name}/{name}-all.json')
            if path:
                sources[name] = [path]
        # The consumer-concurrency runs write one payload per consumer count.
        for path in sorted(glob.glob(os.path.join(ROOT, '*-bench-users', 'users-c*.json'))):
            sources.setdefault('users', []).append(path)

    for name, render in wanted.items():
        paths = sources.get(name, [])
        if not paths:
            continue
        if name in ('sweep', 'users', 'backlog'):
            # One merged table across every run found. Three tables for three consumer
            # counts would leave the comparison to the reader, which is the opposite of
            # what this report is for.
            print(f'\n## {name}\n')
            print(render(paths))
            continue
        for path in paths:
            print(f'\n## {name}\n')
            print(render([path]))
    if not any(sources.values()):
        print('no evidence found', file=sys.stderr)
        return 1
    return 0


if __name__ == '__main__':
    sys.exit(main(sys.argv))
