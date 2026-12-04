#!/usr/bin/env python3
"""Summarize phases in go tool trace -d=parsed output from the backfill probe."""

from collections import defaultdict
import json
import re
import sys

REGION = re.compile(r'G=(\d+) Region(Begin|End) Time=(\d+) Task=\d+ Type="([^"]+)"')
LOG = re.compile(r'Time=(\d+) Task=(\d+) Category="([^"]+)" Message="([^"]*)"')
PREFIXES = ("ingest.", "wal.", "checkpoint.", "query.", "events ", "tail.", "search.")


def timing(samples):
    ordered = sorted(samples)
    return {
        "count": len(ordered),
        "p50_us": ordered[(50 * len(ordered) + 99) // 100 - 1] / 1000,
        "p95_us": ordered[(95 * len(ordered) + 99) // 100 - 1] / 1000,
        "sum_ms": sum(ordered) / 1_000_000,
    }


def main():
    starts, phases = defaultdict(list), defaultdict(list)
    groups, refusals, capacity_waits = defaultdict(int), defaultdict(int), defaultdict(int)
    acks, arrivals = {}, {}
    clients, requests = {}, {}
    problems = []
    responder = None
    for line in sys.stdin:
        if match := REGION.search(line):
            goroutine, state, stamp, name = match.groups()
            if not name.startswith(PREFIXES):
                continue
            key = (goroutine, name)
            if state == "Begin":
                starts[key].append(int(stamp))
            elif starts[key]:
                phases[name].append(int(stamp) - starts[key].pop())
        elif match := LOG.search(line):
            stamp, task, category, message = match.groups()
            if category == "wal.group":
                groups[int(message)] += 1
            elif category == "backfill.responder":
                responder = message
            elif category == "ingest.refused":
                refusals[message] += 1
                problems.append({"stage": message, "responder_sha256": responder, **requests.get(task, {})})
            elif category == "ingest.commit-error":
                problems.append({"commit_stage": message, "responder_sha256": responder, **requests.get(task, {})})
            elif category in ("ingest.admission", "ingest.wal-admission", "ingest.checkpoint-wait"):
                if category == "ingest.admission":
                    capacity_waits[message] += 1
                problems.append({"phase": category, "stage": message, "responder_sha256": responder, **requests.get(task, {})})
            elif category == "backfill.client-ingest":
                fields = dict(item.split("=", 1) for item in message.split())
                clients[fields["peer"]] = {"batch": int(fields["batch"]), "bytes": int(fields["bytes"])}
            elif category == "ingest.request":
                fields = dict(item.split("=", 1) for item in message.split())
                peer = fields.get("peer")
                requests[task] = {
                    "peer": peer,
                    "content_length": int(fields["content_length"]),
                    **clients.get(peer, {}),
                }
            elif category == "backfill.client-ack":
                acks[message] = int(stamp)
            elif category == "backfill.client-tail":
                batch = message.split()[0]
                arrivals[batch] = int(stamp)
    tail_lag = [max(0, stamp - acks[batch]) for batch, stamp in arrivals.items() if batch in acks]
    print(json.dumps({
        "responder_sha256": responder,
        "regions": {name: timing(samples) for name, samples in sorted(phases.items())},
        "group_frames": groups,
        "refusals": refusals,
        "capacity_waits": capacity_waits,
        "ingest_problems": problems,
        "last_tail_row_lag_by_batch": timing(tail_lag) if tail_lag else None,
    }, indent=2))


if __name__ == "__main__":
    main()
