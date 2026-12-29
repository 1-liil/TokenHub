"""Where does the async drain rate actually come from?

This script exists because V0.7.1's first answer to that question was wrong. The report
originally said "500 grants in 15.7s => 31ms per grant, so the single consumer plus the
hot account row lock is the ceiling". That number is a queueing time dressed up as a
service time: it divides the whole drain window by the number of grants, which includes
every second the consumer spent waiting for the next dispatcher tick.

Measuring the gap between consecutive GRANT_APPLIED lines answers a different question,
and the answer is not close:

    gap P50 = 12ms  (=> ~83 grants/s of real service capacity)
    gap max = 1032ms (=> exactly one poll-interval of 1000ms plus overhead)

and OUTBOX_SENT arrives in bursts of exactly `batch-size` (50). So the drain ceiling is
`batch-size / poll-interval` = 50/s, not the 12ms grant cost. The consumer sits idle
roughly 59% of the wall clock while messages are still queued.

Read-only: it consumes an existing evidence directory and writes one text file beside the
JSON. It never starts the app, never touches the database, never sends a message.

    python src/test/tokenhub_v07_grant_timing.py                     # every async run found
    python src/test/tokenhub_v07_grant_timing.py <dir> [<dir> ...]   # specific run1 dirs

Output is written to `<dir>/grant-timing.txt` and echoed to stdout.
"""
import json
import sys
from datetime import datetime
from pathlib import Path

EVIDENCE = Path(__file__).resolve().parent / 'evidence'
GRANT = 'GRANT_APPLIED event='
SENT = 'OUTBOX_SENT event='
BURST_GAP = 0.100   # two sends closer than this belong to the same dispatcher batch
POLL_WAIT = 0.100   # a grant gap this wide is waiting for a tick, not doing work


def stamp(line):
    """Millisecond timestamp of a logback line, or None for continuation lines."""
    if len(line) < 23:
        return None
    try:
        return datetime.strptime(line[:23], '%Y-%m-%d %H:%M:%S.%f').timestamp()
    except ValueError:
        return None


def collect(path, needle):
    times = []
    for line in path.read_bytes().decode('utf-8', errors='replace').split('\n'):
        if needle not in line:
            continue
        when = stamp(line)
        if when is not None:
            times.append(when)
    return times


def percentiles(values, points=(50, 95)):
    ordered = sorted(values)
    return {p: ordered[min(len(ordered) - 1, int(len(ordered) * p / 100))] for p in points}


def bursts(times):
    """Dispatcher batches: consecutive sends separated by less than BURST_GAP."""
    if not times:
        return []
    groups, current = [], [times[0]]
    for previous, following in zip(times, times[1:]):
        if following - previous > BURST_GAP:
            groups.append(current)
            current = [following]
        else:
            current.append(following)
    groups.append(current)
    return [len(group) for group in groups]


def analyse(directory):
    payload = json.loads((directory / 'bench-async.json').read_text(encoding='utf-8'))
    log = directory / 'bench-async.log'
    if not log.exists():
        return None
    grants = collect(log, GRANT)
    sends = collect(log, SENT)

    # One outbox event per payment, so the two streams have the same length per level and can
    # be sliced by the request counts recorded in the JSON. Slicing by counts beats detecting
    # level boundaries from time gaps: the gaps between levels are not much larger than the
    # gaps inside them (both are dominated by the poll interval).
    counts = [cell['totalRequests'] for cell in payload['cells']]
    if sum(counts) != len(grants) or sum(counts) != len(sends):
        return None   # log belongs to a different run; refuse rather than mis-slice

    rows, seen = [], 0
    for cell, count in zip(payload['cells'], counts):
        mine = grants[seen:seen + count]
        batch = bursts(sends[seen:seen + count])
        seen += count
        if len(mine) < 2:
            continue

        span = mine[-1] - mine[0]
        gaps = [following - previous for previous, following in zip(mine, mine[1:])]
        stats = percentiles(gaps)
        waiting = sum(gap for gap in gaps if gap >= POLL_WAIT)
        rows.append({
            'concurrency': cell['concurrency'],
            'grants': len(mine),
            'spanSeconds': round(span, 3),
            'drainPerSecond': round((len(mine) - 1) / span, 2) if span else None,
            'gapP50Ms': round(stats[50] * 1000, 1),
            'gapP95Ms': round(stats[95] * 1000, 1),
            'gapMaxMs': round(max(gaps) * 1000, 1),
            'servicePerSecond': round(1 / stats[50], 1) if stats[50] else None,
            'pollWaitSeconds': round(waiting, 3),
            'pollWaitShare': round(waiting / span, 3) if span else None,
            'burstSizes': batch,
        })

    observed = max((size for row in rows for size in row['burstSizes']), default=None)
    return {
        'evidence': f'{directory.parent.name}/{directory.name}',
        'batchSize': observed,
        'outboxPollMs': payload.get('outboxPollMs'),
        'ceiling': (round(observed * 1000 / payload['outboxPollMs'], 1)
                    if observed and payload.get('outboxPollMs') else None),
        'cells': rows,
    }


def render(report):
    lines = [
        f"evidence {report['evidence']}  observed burst size={report['batchSize']} "
        f"poll-interval={report['outboxPollMs']}ms",
        f"  ceiling implied by batch-size/poll-interval: {report['ceiling']} grants/s",
        '',
        '  conc grants  span(s) drain/s  gapP50  gapP95  gapMax  service/s  wait(s) wait%  bursts',
    ]
    for cell in report['cells']:
        lines.append(
            f"  {cell['concurrency']:>4} {cell['grants']:>6} {cell['spanSeconds']:>8.3f} "
            f"{str(cell['drainPerSecond']):>7} {cell['gapP50Ms']:>7.1f} {cell['gapP95Ms']:>7.1f} "
            f"{cell['gapMaxMs']:>7.1f} {str(cell['servicePerSecond']):>10} "
            f"{cell['pollWaitSeconds']:>7.3f} {cell['pollWaitShare'] * 100:>5.1f} "
            f"{cell['burstSizes']}")
    return '\n'.join(lines)


def main(argv):
    if argv:
        targets = [Path(item).resolve() for item in argv]
    else:
        targets = sorted(path.parent for path in EVIDENCE.glob('*/run*/bench-async.json'))
    if not targets:
        raise SystemExit('no async evidence found; pass a run1 directory explicitly')

    for directory in targets:
        report = analyse(directory)
        if report is None:
            print(f'{directory.name}: skipped (not an async run, or log and JSON disagree)')
            continue
        text = render(report)
        (directory / 'grant-timing.txt').write_text(text + '\n', encoding='utf-8')
        print(text)
        print()


if __name__ == '__main__':
    main(sys.argv[1:])
