#!/usr/bin/env python3
"""Summarize phases in go tool trace -d=parsed output from the backfill probe."""

import ast
from bisect import bisect_left
from collections import defaultdict
import json
import re
import sys

REGION = re.compile(r'G=(\d+) Region(Begin|End) Time=(\d+) Task=(\d+) Type="([^"]+)"')
LOG = re.compile(r'Time=(\d+) Task=(\d+) Category="([^"]+)" Message=("(?:\\.|[^"\\])*")')
PREFIXES = ("ingest.", "wal.", "checkpoint.", "query.", "events ", "tail.", "search.")


def timing(samples):
    ordered = sorted(samples)
    return {
        "count": len(ordered),
        "p50_us": ordered[(50 * len(ordered) + 99) // 100 - 1] / 1000,
        "p95_us": ordered[(95 * len(ordered) + 99) // 100 - 1] / 1000,
        "max_us": ordered[-1] / 1000,
        "sum_ms": sum(ordered) / 1_000_000,
    }


def numeric_fields(message):
    return {key: int(value) for key, value in fields_of(message).items()}


def fields_of(message):
    return dict(item.split("=", 1) for item in message.split())


def stop_fields(message):
    fields, sep, error = message.partition(" error=")
    return {
        **{key: int(value) if value.lstrip("-").isdigit() else value
           for key, value in fields_of(fields).items()},
        **({"error": error} if sep else {}),
    }


def tail_ordinal_timeline(ordinal, ranges, receipts, client_stop, server_stops, client_batch=None):
    gaps = {fields["from"] for category, _, fields in ranges if category == "tail.replay-gap"
            and fields["from"] <= ordinal < fields["through"]}
    timeline = []
    for category, stamp, fields in ranges:
        if category == "wal.live-overflow":
            start, end = fields["first-missed"], fields["committed"]
        else:
            start, end = fields["from"], fields["through"]
        if start <= ordinal < end or category == "wal.live-overflow" and start in gaps:
            timeline.append({"stage": category, "time_ns": stamp, **fields})
    batch = next((item["batch"] for item in timeline
                  if item["stage"] == "wal.live-published" and "batch" in item), None)
    if batch not in receipts:
        batch = client_batch if client_batch is not None else next(
            (item["batch"] for item in timeline if item["stage"] == "backfill.client-tail"), None)
    ack = receipts.get(batch)
    for stop in server_stops:
        timeline.append({"stage": "tail.delivery-stop", **stop})
    if client_stop:
        if client_stop["received"]:
            last = {
                "stage": "last complete client SSE frame",
                **{key: client_stop[key] for key in ("ordinal", "batch", "row")},
                "time_ns": client_stop["time_ns"] - client_stop["frame-age-ns"],
            }
            if (last_ack := receipts.get(last["batch"])) is not None:
                last["lag_us"] = max(0, last["time_ns"] - last_ack) / 1000
            timeline.append(last)
        timeline.append({"stage": "backfill.client-tail-stop", **client_stop})
    if ack is not None:
        timeline.append({"stage": "complete 204", "batch": batch, "time_ns": ack})
        for item in timeline:
            item["since_ack_us"] = (item["time_ns"] - ack) / 1000
    return sorted(timeline, key=lambda item: item["time_ns"])


def tail_deadline_progress(ordinal, timeline, ranges, client_stop, server_stops):
    ack = next((item for item in timeline if item["stage"] == "complete 204"), None)
    if ack is None:
        return None
    deadline = ack["time_ns"] + 1_000_000_000
    progress = {
        "read_through": ("tail.queued-range", "tail.replayed-range"),
        "encoded_through": ("tail.encoded",),
        "flushed_through": ("tail.flush-progress",),
        "client_sample_through": ("backfill.client-tail", "complete SSE row"),
    }
    frontiers = {
        name: max((fields["through"] for stage, stamp, fields in ranges
                   if stage in stages and stamp <= deadline), default=None)
        for name, stages in progress.items()
    }
    if client_stop and client_stop["time_ns"] <= deadline:
        state = client_stop["reason"]
    elif any(item["time_ns"] <= deadline and item.get("first_unflushed_ordinal", 0) <= ordinal
             for item in server_stops):
        state = "server stopped"
    elif (frontiers["flushed_through"] or 0) > ordinal:
        state = "flushed"
    elif (frontiers["encoded_through"] or 0) > ordinal:
        state = "awaiting flush"
    elif (frontiers["read_through"] or 0) > ordinal:
        state = "awaiting encoding"
    else:
        state = "awaiting storage or queue"
    return {"time_ns": deadline, "server_or_client_state": state, **frontiers}


def tail_receipt_stages(ranges, receipts, arrivals):
    """Join each receipt to observed stages for the last row of its batch."""
    ends = {
        fields["batch"]: fields["through"] - 1
        for stage, _, fields in ranges if stage == "wal.live-published" and "batch" in fields
    }
    ends.update({batch: ordinal for batch, (_, ordinal) in arrivals.items()})
    batches = {ordinal: batch for batch, ordinal in ends.items() if batch in receipts}
    ordinals = sorted(batches)
    stages = {"wal.live-published", "tail.queued-range", "tail.replayed-range",
              "tail.encoded", "tail.flush-progress"}
    matched = defaultdict(dict)
    for stage, stamp, fields in ranges:
        if stage not in stages:
            continue
        start = bisect_left(ordinals, fields["from"])
        end = bisect_left(ordinals, fields["through"], start)
        for ordinal in ordinals[start:end]:
            batch = batches[ordinal]
            matched[stage].setdefault(batch, stamp - receipts[batch])
    for batch, (stamp, _) in arrivals.items():
        if batch in receipts:
            matched["complete SSE row"][batch] = stamp - receipts[batch]
    return {stage: timing(list(samples.values())) for stage, samples in sorted(matched.items())}


def main():
    starts, phases = defaultdict(list), defaultdict(list)
    groups, refusals, capacity_waits = defaultdict(int), defaultdict(int), defaultdict(int)
    acks, arrivals = {}, {}
    search_lag = defaultdict(list)
    clients, requests = {}, {}
    problems, checkpoints = [], []
    responder, fixture, client_stop, client_pause = None, None, None, None
    tail_starts, active_windows, encode, deliveries, flushed = {}, {}, {}, {}, {}
    server_stops, cpu = [], []
    durable_ordinal, selected_ordinal = 0, 0
    tail_ranges, first_overflow, tail_failures = [], None, {}
    for line in sys.stdin:
        if match := REGION.search(line):
            goroutine, state, stamp, task, name = match.groups()
            if not name.startswith(PREFIXES):
                continue
            stamp = int(stamp)
            key = (goroutine, task, name)
            if state == "Begin":
                starts[key].append(stamp)
            elif starts[key]:
                begin = starts[key].pop()
                phases[name].append(stamp - begin)
                span = {"begin_ns": begin, "duration_us": (stamp - begin) / 1000}
                if name == "tail.encode":
                    encode[task] = span
                elif name in ("tail.write", "tail.flush") and task in deliveries:
                    delivery = deliveries[task]
                    tail_ranges.append((name, stamp, {**delivery, **span}))
                elif name.startswith("tail.replay-"):
                    source = "wal" if name.startswith("tail.replay-wal-") else "checkpoint"
                    if window := active_windows.get((task, source)):
                        tail_ranges.append((name, stamp, {**window, **span}))
        elif match := LOG.search(line):
            stamp, task, category, quoted = match.groups()
            stamp = int(stamp)
            message = ast.literal_eval(quoted) if "\\" in quoted else quoted[1:-1]
            if category == "wal.group":
                groups[int(message)] += 1
            elif category == "wal.committed":
                durable_ordinal = max(durable_ordinal, numeric_fields(message)["ordinal"])
            elif category == "backfill.responder":
                responder = message
            elif category == "backfill.fixture":
                fixture = message
            elif category == "backfill.cpu":
                cpu.append(message)
            elif category in ("checkpoint.live-replay-grace", "checkpoint.requested", "checkpoint.cutoff",
                              "checkpoint.selected", "checkpoint.discarded"):
                fields = stop_fields(message)
                checkpoints.append({"stage": category, "time_ns": stamp, **fields})
                if category == "checkpoint.cutoff":
                    tail_ranges.append((category, stamp, {**fields, "from": fields["covered"], "through": fields["cutoff"]}))
                elif category == "checkpoint.selected":
                    tail_ranges.append((category, stamp, {**fields, "from": selected_ordinal, "through": fields["rows"]}))
                    selected_ordinal = fields["rows"]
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
                fields = fields_of(message)
                clients[fields["peer"]] = {"batch": int(fields["batch"]), "bytes": int(fields["bytes"])}
            elif category == "ingest.request":
                fields = fields_of(message)
                peer = fields.get("peer")
                requests[task] = {
                    "peer": peer,
                    "content_length": int(fields["content_length"]),
                    **clients.get(peer, {}),
                }
            elif category == "backfill.client-ack":
                fields = numeric_fields(message)
                acks[fields["batch"]] = stamp - fields.get("age-ns", 0)
            elif category == "backfill.client-search":
                fields = fields_of(message)
                if "lag-ns" in fields:
                    search_lag[fields["route"]].append(int(fields["lag-ns"]))
            elif category == "backfill.client-tail":
                fields = fields_of(message)
                last = fields.pop("last", None)
                fields = {key: int(value) for key, value in fields.items()}
                stamp -= fields.pop("age-ns", 0)
                if last != "false":
                    arrivals[fields["batch"]] = stamp, fields["ordinal"]
                tail_ranges.append((category, stamp,
                                    {"from": fields["ordinal"], "through": fields["ordinal"] + 1, **fields}))
            elif category == "backfill.client-tail-stop":
                client_stop = {"time_ns": stamp, **stop_fields(message)}
            elif category == "backfill.client-tail-pause":
                client_pause = {"time_ns": stamp, **numeric_fields(message)}
            elif category == "tail.delivery-stop":
                fields = stop_fields(message)
                fields["stop_stage"] = fields.pop("stage")
                if task in tail_starts:
                    fields["first_unflushed_ordinal"] = tail_starts[task] + fields["flushed-rows"]
                server_stops.append({"time_ns": stamp, **fields})
                deliveries.pop(task, None)
            elif category == "tail.flush-progress" and task in deliveries:
                fields = numeric_fields(message)
                start = deliveries[task]["from"]
                tail_ranges.append((category, stamp, {
                    "from": start + flushed[task], "through": start + fields["rows"], **fields,
                }))
                flushed[task] = fields["rows"]
            elif category in ("tail.replay-wal-window", "tail.replay-checkpoint-window"):
                source = "wal" if category == "tail.replay-wal-window" else "checkpoint"
                active_windows[task, source] = numeric_fields(message)
            elif category in ("tail.start", "tail.encoded", "tail.delivery-start", "tail.delivery", "wal.live-overflow", "wal.live-published",
                              "tail.queued-range", "tail.replay-gap", "tail.replayed-range",
                              "tail.replay-wal-cache", "tail.replay-wal-bytes", "tail.replay-checkpoint-bytes"):
                fields = numeric_fields(message)
                if category == "tail.start":
                    tail_starts[task] = fields["ordinal"]
                    continue
                if category == "tail.delivery-start":
                    start = tail_starts.get(task, 0) + fields["flushed-rows"]
                    deliveries[task] = {"from": start, "through": start + fields["rows"]}
                    flushed[task] = 0
                    fields.update(deliveries[task])
                if category in ("tail.encoded", "tail.delivery"):
                    count_key = "encoded-rows" if category == "tail.encoded" else "flushed-rows"
                    end = tail_starts.get(task, 0) + fields[count_key]
                    fields.update({"from": end - fields["rows"], "through": end})
                    if category == "tail.encoded":
                        fields.update(encode.get(task, {}))
                    else:
                        deliveries.pop(task, None)
                if category == "tail.replay-wal-bytes":
                    fields["requested-through"] = fields["through"]
                    fields["through"] = fields["from"] + fields["emitted"]
                if category == "wal.live-overflow" and first_overflow is None:
                    first_overflow = {"time_ns": stamp, **fields}
                if category == "wal.live-published":
                    fields.update(requests.get(task, {}))
                tail_ranges.append((category, stamp, fields))
            elif category in ("backfill.first-late-tail", "backfill.first-missing-tail"):
                fields = numeric_fields(message)
                kind = "late" if category == "backfill.first-late-tail" else "missing"
                tail_failures.setdefault(kind, {"kind": kind, **fields})
    tail_lag = [max(0, stamp - acks[batch]) for batch, (stamp, _) in arrivals.items() if batch in acks]
    first_missed = min(tail_failures.values(), key=lambda item: item["ordinal"], default=None)
    ordinal = first_overflow["first-missed"] if first_overflow else None
    if first_missed is not None:
        ordinal = first_missed["ordinal"]
        if "lag_ns" in first_missed and (ack := acks.get(first_missed["batch"])) is not None:
            received = ack + first_missed["lag_ns"]
            tail_ranges.append(("complete SSE row", received, {"from": ordinal, "through": ordinal + 1}))
    missing = tail_failures.get("missing")
    missing_timeline = []
    if missing and missing["ordinal"] != ordinal:
        missing_timeline = tail_ordinal_timeline(missing["ordinal"], tail_ranges, acks, client_stop,
                                                 server_stops, missing.get("batch"))
    slow_writes = [{"time_ns": stamp, **fields} for category, stamp, fields in tail_ranges
                   if category == "tail.write" and fields["duration_us"] >= 25_000]
    slow_writes.sort(key=lambda item: item["duration_us"], reverse=True)
    timeline = tail_ordinal_timeline(ordinal, tail_ranges, acks, client_stop, server_stops,
                                     first_missed.get("batch") if first_missed else None) if ordinal is not None else []
    print(json.dumps({
        "responder_sha256": responder,
        "fixture_sha256": fixture,
        "cpu_throttling": cpu,
        "regions": {name: timing(samples) for name, samples in sorted(phases.items())},
        "group_frames": groups,
        "refusals": refusals,
        "capacity_waits": capacity_waits,
        "ingest_problems": problems,
        "complete_receipts": len(acks),
        "durable_ordinal": durable_ordinal,
        "checkpoints": checkpoints,
        "search_receipt_to_complete_match": {route: timing(samples) for route, samples in search_lag.items()},
        "last_tail_row_lag_by_batch": timing(tail_lag) if tail_lag else None,
        "tail_receipt_stages": tail_receipt_stages(tail_ranges, acks, arrivals),
        "tail_ordinal": ordinal,
        "tail_first_late_or_missing": first_missed,
        "tail_first_overflow": first_overflow,
        "tail_client_stop": client_stop,
        "tail_client_pause": client_pause,
        "tail_server_stops": server_stops,
        "tail_slowest_writes": slow_writes[:8],
        "tail_timeline": timeline,
        "tail_progress_at_first_failure_deadline": tail_deadline_progress(ordinal, timeline, tail_ranges, client_stop, server_stops) if first_missed else None,
        "tail_missing_timeline": missing_timeline,
    }, indent=2))


if __name__ == "__main__":
    main()
