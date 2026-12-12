"""Offline regression for the one-shard CLI. Run after make."""
import gzip
import json
import re
import subprocess
import tempfile
from pathlib import Path

APP = Path(__file__).resolve().parent / "build" / "firebase-big-uploader"


def event(user, name="start"):
    return json.dumps({"event_timestamp": "1700000000000000", "event_name": name,
                       "event_params": [], "user_properties": [], "user_pseudo_id": user})


def run(archive, workers):
    return subprocess.run([APP, "colony", "--local-gz", archive, str(workers)],
                          capture_output=True, text=True)


def checked_batches(archive, workers):
    result = run(archive, workers)
    assert result.returncode == 0, result.stderr
    assert "rows=7 converted=6 failed=1 empty_or_missing_id=2" in result.stdout
    return [line for line in result.stdout.splitlines() if line.startswith("partition=")]


with tempfile.TemporaryDirectory() as directory:
    archive = Path(directory) / "events.gz"
    # The long event spans more than two processing blocks; the last line has no trailing LF.
    records = [event("abc"), event(None), "{", event("abc", "x" * (3 * 1024 * 1024)),
               event(""), event("abc"), event("a")]
    archive.write_bytes(gzip.compress("\n".join(records).encode()))
    batches = checked_batches(archive, 1)
    assert batches == checked_batches(archive, 14)
    # FNV-1a 64-bit("abc") % 50 == 31 and ("a") % 50 == 46.
    counts = {int(part): int(rows) for part, rows in
              (re.match(r"partition=(\d+) batch=1 rows=(\d+)", line).groups() for line in batches)}
    assert counts == {0: 2, 31: 3, 46: 1}, counts

    archive.write_bytes(gzip.compress(b""))
    empty = run(archive, 14)
    assert empty.returncode == 0 and "batches=0" in empty.stdout
    archive.write_bytes(gzip.compress(event("abc").encode())[:-3])
    assert run(archive, 1).returncode != 0

print("Passed partition routing, multiple workers, row/page boundaries and gzip failures")
