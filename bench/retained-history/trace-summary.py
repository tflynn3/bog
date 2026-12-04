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


def numeric_fields(message):
    return {key: int(value) for key, value in (item.split("=") for item in message.split())}


def tail_ordinal_timeline(ordinal, ranges, receipts):
    timeline = []
    for category, stamp, fields in ranges:
        if category == "wal.live-overflow":
            start, end = fields["first-missed"], fields["committed"]
        else:
            start, end = fields["from"], fields["through"]
        if start <= ordinal < end:
            timeline.append({"stage": category, "time_ns": stamp, **fields})
    batch = next((item["batch"] for item in timeline
                  if item["stage"] == "wal.live-published" and "batch" in item), None)
    ack = receipts.get(batch)
    if ack is not None:
        timeline.append({"stage": "complete 204", "batch": batch, "time_ns": ack})
        for item in timeline:
            item["since_ack_us"] = (item["time_ns"] - ack) / 1000
    return sorted(timeline, key=lambda item: item["time_ns"])


def main():
    starts, phases = defaultdict(list), defaultdict(list)
    groups, refusals, capacity_waits = defaultdict(int), defaultdict(int), defaultdict(int)
    acks, arrivals = {}, {}
    clients, requests = {}, {}
    problems = []
    responder = None
    tail_start = 0
    tail_ranges, first_overflow, first_missed = [], None, None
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
                acks[numeric_fields(message)["batch"]] = int(stamp)
            elif category == "backfill.client-tail":
                fields = numeric_fields(message)
                arrivals[fields["batch"]] = int(stamp)
                tail_ranges.append((category, int(stamp),
                                    {"from": fields["ordinal"], "through": fields["ordinal"] + 1, **fields}))
            elif category in ("tail.start", "tail.encoded", "tail.delivery", "wal.live-overflow", "wal.live-published",
                              "tail.queued-range", "tail.replay-gap", "tail.replayed-range",
                              "tail.replay-wal-cache", "tail.replay-wal-bytes", "tail.replay-checkpoint-bytes"):
                fields = numeric_fields(message)
                if category == "tail.start":
                    tail_start = fields["ordinal"]
                    continue
                if category in ("tail.encoded", "tail.delivery"):
                    count_key = "encoded-rows" if category == "tail.encoded" else "flushed-rows"
                    end = tail_start + fields[count_key]
                    fields.update({"from": end - fields["rows"], "through": end})
                if category == "tail.replay-wal-bytes":
                    fields["through"] = fields["from"] + fields["emitted"]
                if category == "wal.live-overflow" and first_overflow is None:
                    first_overflow = fields["first-missed"]
                if category == "wal.live-published":
                    fields.update(requests.get(task, {}))
                tail_ranges.append((category, int(stamp), fields))
            elif category in ("backfill.first-late-tail", "backfill.first-missing-tail") and first_missed is None:
                first_missed = numeric_fields(message)
    tail_lag = [max(0, stamp - acks[batch]) for batch, stamp in arrivals.items() if batch in acks]
    ordinal = first_overflow
    if first_missed is not None:
        ordinal = first_missed["ordinal"]
        if "lag_ns" in first_missed:
            received = acks[first_missed["batch"]] + first_missed["lag_ns"]
            tail_ranges.append(("complete SSE row", received, {"from": ordinal, "through": ordinal + 1}))
    print(json.dumps({
        "responder_sha256": responder,
        "regions": {name: timing(samples) for name, samples in sorted(phases.items())},
        "group_frames": groups,
        "refusals": refusals,
        "capacity_waits": capacity_waits,
        "ingest_problems": problems,
        "last_tail_row_lag_by_batch": timing(tail_lag) if tail_lag else None,
        "tail_ordinal": ordinal,
        "tail_timeline": tail_ordinal_timeline(ordinal, tail_ranges, acks) if ordinal is not None else [],
    }, indent=2))


if __name__ == "__main__":
    main()
