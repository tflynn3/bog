"""Build the public 8.3 mixed Loghub workload from four source archives."""

import argparse
from contextlib import ExitStack
from datetime import date, timedelta
import hashlib
import json
from pathlib import Path
import sys
import tarfile


SOURCES = (
    ("OpenSSH", "OpenSSH", 200),
    ("Apache", "Apache", 50),
    ("Linux", "Linux", 25),
    ("HDFS_1", "HDFS", 724),
)
INVALID_UTF8 = dict.fromkeys(range(0xDC80, 0xDD00), "\ufffd")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("archives", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--day", type=date.fromisoformat, default=date(2026, 1, 2))
    args = parser.parse_args()
    digest = hashlib.sha256()
    with ExitStack() as stack:
        sources = []
        for name, member, count in SOURCES:
            archive = stack.enter_context(tarfile.open(args.archives / f"{name}.tar.gz", "r:gz"))
            matches = [item for item in archive if Path(item.name).name == f"{member}.log"]
            if len(matches) != 1 or not matches[0].isfile():
                raise ValueError(f"expected one {member}.log in {name}.tar.gz")
            sources.append((member, stack.enter_context(archive.extractfile(matches[0])), count))

        previous = args.day - timedelta(days=1)
        with args.output.open("xb") as output:
            for batch in range(1000):
                day = args.day if batch % 32 == 31 else previous
                lines = [f"Jan 02 00:00:00 edge sshd[42]: Accepted password for witness{batch}"
                         " from 192.0.2.10 port 2222 ssh2"]
                for name, source, count in sources:
                    for index in range(count):
                        wire = source.readline()
                        if not wire:
                            raise ValueError(f"{name}.log exhausted in batch {batch}")
                        # surrogateescape distinguishes invalid bytes from valid
                        # UTF-8 and maps each invalid byte to one replacement.
                        if wire.endswith(b"\n"):
                            wire = wire[:-1].removesuffix(b"\r")
                        line = wire.decode("utf-8", errors="surrogateescape").translate(INVALID_UTF8)
                        if name == "Apache" and index == 0 and batch % 25 == 0:
                            line += f" rarebog83{batch}"
                        lines.append(line)
                records = bytearray()
                for index, line in enumerate(lines):
                    micros = 1000 * batch + index
                    fraction = f".{micros:06d}".rstrip("0") if micros else ""
                    row = {"ts": f"{day}T00:00:00{fraction}Z", "line": line}
                    records.extend(json.dumps(row, ensure_ascii=False, separators=(",", ":")).encode("utf-8"))
                    records.append(10)
                output.write(records)
                digest.update(records)
    print(f"{digest.hexdigest()}  {args.output}", file=sys.stderr)


if __name__ == "__main__":
    main()
