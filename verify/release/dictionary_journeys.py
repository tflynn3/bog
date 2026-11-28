#!/usr/bin/env python3
"""Run the frozen bog/0.3/O1 journeys against native release binaries."""

import argparse
import contextlib
import datetime
import hashlib
import http.client
import json
import os
from pathlib import Path
import re
import signal
import socket
import subprocess
import tempfile
import time
from urllib.parse import urlencode


BASELINE = "73ab42cd636a4b87e75656ca05776f20704dcaf0"
MAX_RSS_KIB = 262144
CORPORA = {
    "app": (
        104000, 17058946,
        "{t} INFO checkout req={i} client={p} GET /orders/{d} status=200 msg=inventory reserved",
        "{t} WARN payments req={i} client={p} POST /charges/{d} status=504 msg=upstream timed out",
    ),
    "access": (
        114000, 17051640,
        "{p} - api [{t}] GET /v1/items/{d} HTTP/1.1 200 512 ua=Mozilla/5.0 rid={i}",
        "{p} - api [{t}] POST /v1/cart/{d} HTTP/2.0 503 128 ua=curl/8.5.0 rid={i}",
    ),
    "system": (
        102000, 16831790,
        "{t} node-{d} sshd[814]: Accepted publickey for deploy from {p} port 41122 ssh2 session={i}",
        "{t} node-{d} kernel: eth0 dropped packet SRC={p} DST=10.0.0.2 PROTO=TCP DPT=443 id={i}",
    ),
}


def require(ok, message):
    if not ok:
        raise RuntimeError(message)


def remaining(deadline):
    seconds = deadline - time.monotonic()
    require(seconds > 0, "journey deadline expired")
    return seconds


@contextlib.contextmanager
def phase(case, name):
    start = time.monotonic()
    try:
        yield
    finally:
        case.setdefault("timings_s", {})[name] = time.monotonic() - start


class Corpus:
    def __init__(self, name, day):
        count, nbytes, even, odd = CORPORA[name]
        self.start = f"2025-01-{day:02}T00:00:00Z"
        self.end = f"2025-01-{day + 1:02}T00:00:00Z"
        self.rows = []
        for i in range(count):
            seconds, ms = divmod(i, 1000)
            t = f"2025-01-{day:02}T00:{seconds // 60:02}:{seconds % 60:02}.{ms:03}Z"
            line = (even if i % 2 == 0 else odd).format(
                t=t, i=f"{i:08x}", d=f"{i % 64:02x}", p=f"10.0.{i // 256 % 256}.{i % 256}",
            )
            self.rows.append((t, line))
        self.batches = [
            b"".join(self.encode(row) for row in self.rows[start:min(count - 4000, start + 16000)])
            for start in range(0, count - 4000, 16000)
        ]
        self.batches.append(b"".join(self.encode(row) for row in self.rows[-4000:]))
        self.nbytes = sum(map(len, self.batches))
        require(self.nbytes == nbytes, f"{name} fixture length {self.nbytes}, expected {nbytes}")

    @staticmethod
    def encode(row):
        return (json.dumps({"ts": row[0], "line": row[1]}, separators=(",", ":")) + "\n").encode("ascii")


@contextlib.contextmanager
def request_deadline(deadline):
    def expired(_signal, _frame):
        raise TimeoutError("HTTP request exceeded its deadline")

    seconds = remaining(deadline)
    previous = signal.signal(signal.SIGALRM, expired)
    try:
        signal.setitimer(signal.ITIMER_REAL, seconds)
        yield
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)
        signal.signal(signal.SIGALRM, previous)


def available_port():
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


class Server:
    def __init__(self, binary, directory, port, log, entry, rc):
        self.entry = entry
        self.rc = rc
        with log.open("wb") as output:
            self.process = subprocess.Popen(
                [str(binary), "-data-dir", str(directory), "-addr", f"127.0.0.1:{port}"],
                stdin=subprocess.DEVNULL, stdout=output, stderr=subprocess.STDOUT,
            )
        self.port = port
        self.entry.update(pid=self.process.pid, log=log.name, candidate=rc)

    def request(self, method, path, deadline, data=None):
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=min(4, remaining(deadline)))
        try:
            headers = {} if data is None else {"Content-Type": "application/x-ndjson"}
            with request_deadline(deadline):
                conn.request(method, path, body=data, headers=headers)
                with conn.getresponse() as response:
                    return response.status, response.headers, response.read()
        finally:
            conn.close()

    def hwm(self):
        status = Path(f"/proc/{self.process.pid}/status").read_text(encoding="ascii")
        match = re.search(r"^VmHWM:\s+(\d+) kB$", status, re.MULTILINE)
        require(match is not None, f"VmHWM unavailable for PID {self.process.pid}")
        self.entry["vmhwm_kib"] = int(match[1])
        require(int(match[1]) <= MAX_RSS_KIB, f"PID {self.process.pid} exceeded VmHWM: {match[1]} KiB")

    def stop(self, deadline, kill=False):
        started = time.monotonic()
        try:
            require(self.process.poll() is None, f"PID {self.process.pid} exited before stop")
            if self.rc:
                self.hwm()
            signo, limit, expected = (signal.SIGKILL, 2, -signal.SIGKILL) if kill else (signal.SIGTERM, 4, 0)
            self.entry["stop_signal"] = signo.name
            self.process.send_signal(signo)
            code = self.process.wait(timeout=min(limit, remaining(deadline)))
            require(code == expected, f"PID {self.process.pid} exited {code}, expected {expected}")
        finally:
            self.entry["stop_s"] = time.monotonic() - started
            self.entry["exit_code"] = self.process.returncode

    def cleanup(self):
        if self.process.poll() is None:
            try:
                if self.rc and "vmhwm_kib" not in self.entry:
                    self.hwm()
            finally:
                self.entry["cleanup_signal"] = "SIGKILL"
                self.process.kill()
                self.entry["exit_code"] = self.process.wait(timeout=2)
        self.entry["exit_code"] = self.process.returncode


@contextlib.contextmanager
def running(binary, directory, port, logs, case, label, timeout, deadline, rc=True):
    started = time.monotonic()
    limit = min(deadline, started + timeout)
    entry = {}
    case.setdefault("processes", {})[label] = entry
    server = Server(binary, directory, port, logs / f"{case['name']}-{label}.log", entry, rc)
    try:
        while True:
            require(server.process.poll() is None, f"{label} exited during startup")
            try:
                status, _, _ = server.request("GET", "/healthz", limit)
                if status == 200:
                    break
            except (OSError, http.client.HTTPException):
                pass
            time.sleep(min(0.02, remaining(limit)))
        remaining(limit)
        entry["healthz_s"] = time.monotonic() - started
        yield server
    finally:
        server.cleanup()


def ingest(server, corpus, deadline, case, label):
    with phase(case, label):
        responses = []
        case.setdefault("ingest_statuses", {})[label] = responses
        for batch in corpus.batches:
            status, _, body = server.request("POST", "/ingest", deadline, batch)
            responses.append(status)
            require(status == 204, f"ingest returned {status}: {body[:512]!r}")
    return time.monotonic()


def checkpoint(server, case, label, rows, minimum, deadline, since):
    samples = []
    case.setdefault("checkpoint_samples", {})[label] = samples
    while True:
        status, _, body = server.request("GET", "/checkpointz", deadline)
        now = time.monotonic()
        sample = {"elapsed_s": now - since, "http_status": status}
        samples.append(sample)
        if status == 200:
            value = json.loads(body)
            sample["status"] = value
            if (type(value.get("rows")) is int and value["rows"] == rows
                    and type(value.get("dictionary_rows")) is int and minimum <= value["dictionary_rows"] <= rows
                    and value.get("ordinary_wal_retired") is True):
                remaining(deadline)
                return value
        time.sleep(min(0.03, remaining(deadline)))


def allocation(directory, deadline):
    result = subprocess.run(
        ["du", "-s", "-B1", str(directory)], check=True, text=True, capture_output=True,
        timeout=remaining(deadline),
    )
    return int(result.stdout.split()[0])


STAMP = re.compile(r"(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d)(?:\.(\d{1,9}))?(Z|[+-]\d\d:\d\d)")


def utc_milliseconds(value):
    stamp = STAMP.fullmatch(value)
    require(stamp is not None, f"invalid query timestamp {value!r}")
    seconds, fraction, offset = stamp.groups()
    fraction = (fraction or "").ljust(9, "0")
    require(fraction[3:] == "000000", f"unexpected sub-millisecond bits in {value!r}")
    if offset != "Z":
        seconds = datetime.datetime.fromisoformat(seconds + offset).astimezone(datetime.timezone.utc).isoformat()[:19]
    return seconds + "." + fraction[:3] + "Z"


def query(server, corpus, deadline, case, label, contains="", stride=1):
    with phase(case, label):
        args = {"start": corpus.start, "end": corpus.end, "limit": 1000}
        if contains:
            args["contains"] = contains
        paging, index, pages = {"page": 1}, 0, 0
        seen = set()
        while True:
            status, headers, body = server.request("GET", "/query?" + urlencode(args | paging), deadline)
            require(status == 200, f"query returned {status}: {body[:512]!r}")
            pages += 1
            lines = body.splitlines()
            require(len(lines) <= 1000 and (not lines or body.endswith(b"\n")), "invalid NDJSON page framing")
            for line in lines:
                row = json.loads(line)
                require(index < len(corpus.rows), f"unexpected extra row at fixture index {index}")
                require(
                    (utc_milliseconds(row["ts"]), row["line"]) == corpus.rows[index],
                    f"timestamp or raw line differs at fixture index {index}",
                )
                index += stride
            cursor = headers.get("Bog-Next-Cursor")
            if cursor is None:
                break
            require(lines and cursor not in seen, "empty or repeated continuation")
            seen.add(cursor)
            paging = {"cursor": cursor}
        require(index == len(corpus.rows), f"query ended at fixture index {index}, expected {len(corpus.rows)}")
        case.setdefault("queries", {})[label] = {"rows": index // stride, "pages": pages, "exact_ordered_equality": True}


def j1(binary, work, logs, report):
    start = time.monotonic()
    aggregate_deadline = start + 114
    cases = report["J1"] = []
    for name in CORPORA:
        deadline = min(aggregate_deadline, time.monotonic() + 38)
        case = {"name": f"J1-{name}"}
        cases.append(case)
        with phase(case, "including_teardown"), tempfile.TemporaryDirectory(dir=work) as path:
            directory = Path(path)
            case["filesystem_allocation_unit_bytes"] = os.statvfs(directory).f_frsize
            with phase(case, "fixture"):
                corpus = Corpus(name, 1)
            count = len(corpus.rows)
            minimum = count * 9 // 10
            case.update(rows=count, ndjson_bytes=corpus.nbytes, dictionary_rows_minimum=minimum)
            port = available_port()
            with running(binary, directory, port, logs, case, "ingest", 6, deadline) as server:
                ack = ingest(server, corpus, deadline, case, "ingest")
                selected = checkpoint(server, case, "after_ingest", count, minimum, min(deadline, ack + 10), ack)
                case["allocation_before_restart_bytes"] = allocation(directory, deadline)
                server.stop(deadline, kill=True)
            with running(binary, directory, port, logs, case, "restart", 6, deadline) as server:
                recovered = checkpoint(server, case, "after_restart", count, minimum, deadline, time.monotonic())
                require(recovered == selected, "checkpoint status changed across restart")
                case["allocation_after_restart_bytes"] = allocation(directory, deadline)
                query(server, corpus, deadline, case, "full_walk")
                server.stop(deadline)
            case["allocation_pass"] = all(
                case[k] * 5 <= corpus.nbytes
                for k in ("allocation_before_restart_bytes", "allocation_after_restart_bytes")
            )
        remaining(deadline)
    remaining(aggregate_deadline)
    report["J1_seconds"] = time.monotonic() - start
    require(sum(case["allocation_pass"] for case in cases) >= 2, "fewer than two cases met both one-fifth allocation limits")


def j2(binary, baseline, work, logs, report):
    deadline = time.monotonic() + 110
    case = report["J2"] = {"name": "J2-system", "rows": 204000, "dictionary_rows_minimum": 91800}
    with phase(case, "including_teardown"), tempfile.TemporaryDirectory(dir=work) as path:
        directory = Path(path)
        case["filesystem_allocation_unit_bytes"] = os.statvfs(directory).f_frsize
        with phase(case, "fixture"):
            old, new = Corpus("system", 1), Corpus("system", 2)
        case["ndjson_bytes_per_day"] = old.nbytes
        port = available_port()
        with running(baseline, directory, port, logs, case, "baseline-ingest", 8, deadline, rc=False) as server:
            ingest(server, old, deadline, case, "baseline_ingest")
            server.stop(deadline)
        with running(baseline, directory, port, logs, case, "baseline-restart", 8, deadline, rc=False) as server:
            server.stop(deadline)
        with running(binary, directory, port, logs, case, "ingest", 8, deadline) as server:
            ack = ingest(server, new, deadline, case, "candidate_ingest")
            selected = checkpoint(server, case, "after_ingest", 204000, 91800, min(deadline, ack + 10), ack)
            case["allocation_before_restart_bytes"] = allocation(directory, deadline)
            server.stop(deadline, kill=True)
        with running(binary, directory, port, logs, case, "restart", 8, deadline) as server:
            recovered = checkpoint(server, case, "after_restart", 204000, 91800, deadline, time.monotonic())
            require(recovered == selected, "checkpoint status changed across restart")
            case["allocation_after_restart_bytes"] = allocation(directory, deadline)
            query(server, old, deadline, case, "day_one")
            query(server, new, deadline, case, "day_two")
            query(server, new, deadline, case, "day_two_sshd", contains="sshd", stride=2)
            server.stop(deadline)
    remaining(deadline)


def verify_checksum(path, expected):
    with path.open("rb") as binary:
        actual = hashlib.file_digest(binary, "sha256").hexdigest()
    require(expected == actual, f"checksum mismatch for {path}: {actual}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--candidate", type=Path, required=True)
    parser.add_argument("--candidate-sha256", required=True)
    parser.add_argument("--candidate-revision", required=True)
    parser.add_argument("--baseline", type=Path, required=True)
    parser.add_argument("--baseline-sha256", required=True)
    parser.add_argument("--evidence", type=Path, required=True)
    args = parser.parse_args()
    args.evidence.mkdir(parents=True, exist_ok=True)
    candidate, baseline = args.candidate.resolve(), args.baseline.resolve()
    report = {
        "candidate_revision": args.candidate_revision,
        "candidate_sha256": args.candidate_sha256,
        "baseline_revision": BASELINE,
        "baseline_sha256": args.baseline_sha256,
        "architecture": os.uname().machine,
    }
    try:
        verify_checksum(candidate, args.candidate_sha256)
        verify_checksum(baseline, args.baseline_sha256)
        failures = []
        with tempfile.TemporaryDirectory(prefix="bog-dictionary-") as directory:
            try:
                j1(candidate, directory, args.evidence, report)
            except Exception as exc:
                failures.append(f"J1: {exc}")
            try:
                j2(candidate, baseline, directory, args.evidence, report)
            except Exception as exc:
                failures.append(f"J2: {exc}")
        verify_checksum(candidate, args.candidate_sha256)
        verify_checksum(baseline, args.baseline_sha256)
        require(not failures, "\n".join(failures))
        report["passed"] = True
    except Exception as exc:
        report.update(passed=False, error=str(exc))
        raise
    finally:
        (args.evidence / "dictionary-journeys.json").write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
