#!/usr/bin/env python3
"""Run a load client only while fresh resort queue samples are available."""
import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import subprocess
import time
from queue_guard import QueueDepthGuard

RESORTS = {f'resort.{i}' for i in range(1, 11)}


def drain_samples(stream, observations, guard, after, stale_seconds):
    """Inspect available complete records before deciding whether the feed is stale."""
    fresh = None
    for _ in range(128):
        offset = stream.tell()
        line = stream.readline()
        if not line.endswith('\n'):
            stream.seek(offset)
            break
        try:
            data = json.loads(line)
            timestamp = datetime.fromisoformat(data['utc'].replace('Z', '+00:00'))
            if timestamp.tzinfo is None or (after and timestamp <= after):
                continue
            observed = datetime.now(timezone.utc)
            age = (observed - timestamp).total_seconds()
            if age < -2:
                continue
            queues = {q['name']: q for q in data['queues']}
            if not RESORTS <= queues.keys():
                continue
            if any(type(queue.get(field)) is not int or queue[field] < 0
                   for name, queue in queues.items() if name.startswith('resort.')
                   for field in ('messages_ready', 'messages_unacknowledged')):
                continue
        except (ValueError, KeyError, TypeError, AttributeError):
            continue
        after = timestamp
        entry = {'brokerUtc': timestamp.isoformat(), 'clientObservedUtc': observed.isoformat(),
                 'clientMonotonicSeconds': time.monotonic(), 'ageMs': round(age * 1000, 3),
                 'fresh': age <= stale_seconds}
        observations.write(json.dumps(entry) + '\n')
        guard.observe(data)
        if guard.event.is_set():
            break
        if age <= stale_seconds:
            fresh = (data, timestamp)
    return after, fresh


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--queues', required=True, type=Path, help='Live JSONL file from sample_queues.py')
    parser.add_argument('--output-dir', required=True, type=Path, help='New directory for guard evidence')
    parser.add_argument('--threshold', type=int, default=1000)
    parser.add_argument('--stale-seconds', type=float, default=5)
    parser.add_argument('command', nargs=argparse.REMAINDER)
    args = parser.parse_args()
    command = args.command
    if command and command[0] == '--':
        command = command[1:]
    if not command or args.threshold < 1 or not 1 <= args.stale_seconds <= 60:
        parser.error('Provide a command, positive threshold and stale limit in 1..60 seconds')

    args.output_dir.mkdir(parents=True, exist_ok=False)
    guard = QueueDepthGuard(args.output_dir, args.threshold)
    with args.queues.open() as samples, (args.output_dir / 'telemetry-observations.jsonl').open(
            'w', buffering=1) as observations:
        samples.seek(0, 2)
        seen = None
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            seen, fresh = drain_samples(samples, observations, guard, seen, args.stale_seconds)
            if guard.event.is_set():
                return 2
            if fresh:
                break
            time.sleep(.05)
        else:
            raise SystemExit('No fresh queue sample; client was not started')

        data, last_fresh_stamp = fresh
        if any(q['name'] in RESORTS and q['messages_ready'] + q['messages_unacknowledged'] for q in data['queues']):
            raise SystemExit('Existing resort backlog; wait for drain before starting a benchmark')
        child = subprocess.Popen(command, stdin=subprocess.DEVNULL)
        guard.set_client(child)
        last_sample = time.monotonic()
        try:
            while child.poll() is None and not guard.event.is_set():
                seen, fresh = drain_samples(samples, observations, guard, seen, args.stale_seconds)
                if guard.event.is_set():
                    return 2
                if fresh:
                    _, last_fresh_stamp = fresh
                    last_sample = time.monotonic()
                elapsed = time.monotonic() - last_sample
                if elapsed > args.stale_seconds:
                    trigger = {'detectedUtc': datetime.now(timezone.utc).isoformat(),
                               'lastFreshBrokerUtc': last_fresh_stamp.isoformat(),
                               'lastSeenBrokerUtc': seen.isoformat(),
                               'monotonicSecondsSinceFreshSample': elapsed,
                               'timeoutSeconds': args.stale_seconds}
                    (args.output_dir / 'stale-telemetry-trigger.json').write_text(json.dumps(trigger, indent=2) + '\n')
                    print('Queue samples went stale; stopping the client', flush=True)
                    return 2
                time.sleep(.05)
            return 2 if guard.event.is_set() else child.returncode
        except KeyboardInterrupt:
            return 130
        finally:
            if child.poll() is None:
                child.terminate()
                try:
                    child.wait(timeout=15)
                except subprocess.TimeoutExpired:
                    child.kill()
                    child.wait()


if __name__ == '__main__':
    raise SystemExit(main())
