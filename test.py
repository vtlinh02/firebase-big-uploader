"""Offline regression tests for up to six shards. Run after make."""
import gzip
import json
import re
import subprocess
import tempfile
from pathlib import Path

APP = Path(__file__).resolve().parent / "build" / "firebase-big-uploader"
MIB = 1024 * 1024


def event(user, name="start"):
    return json.dumps({"event_timestamp": "1700000000000000", "event_name": name,
                       "event_params": [], "user_properties": [], "user_pseudo_id": user})


def run(archives, workers, merged=None, success=True):
    args = [] if workers is None else [str(workers)]
    result = subprocess.run([APP, "colony", "--local-gz", *archives, *args],
                            cwd=archives[0].parent, capture_output=True, text=True)
    assert (result.returncode == 0) == success, result.stderr + result.stdout
    path = re.search(r"^merged_log=(.+)$", result.stdout, re.M)
    if merged is not None:
        lines = (archives[0].parent / path[1]).read_text().splitlines()
        assert sorted(lines) == sorted(f"merged\t{p}" for p in merged), lines
    return result.stdout


def batches(output):
    return [tuple(map(int, row)) for row in re.findall(
        r"^partition=(\d+) batch=(\d+) rows=(\d+) raw_bytes=(\d+)", output, re.M)]


with tempfile.TemporaryDirectory() as directory:
    a, b = [Path(directory) / name for name in ("a.gz", "b.gz")]
    records = [event("abc"), event(None), "{", event("abc", "x" * (3 * MIB)),
               event(""), event("abc"), event("a")]
    a.write_bytes(gzip.compress("\n".join(records).encode()))
    reference = run([a], 1, [a])
    assert "rows=7 converted=6 failed=1 empty_or_missing_id=2" in reference
    assert batches(reference) == batches(run([a], 14, [a]))
    assert {part: rows for part, _, rows, _ in batches(reference)} == {0: 2, 11: 3, 36: 1}

    b.write_bytes(gzip.compress(b""))
    shards = [a, b]
    for name in ("c.gz", "d.gz", "e.gz", "f.gz"):
        shard = Path(directory) / name
        shard.write_bytes(gzip.compress(b""))
        shards.append(shard)
    default_run = run(shards, None, shards)
    assert len(re.findall(r" workers=4$", default_run, re.M)) == 6
    assert batches(reference) == batches(default_run)
    assert "batches=0" in run([b], 14, [b])
    b.write_bytes(gzip.compress(event("abc").encode())[:-3])
    run([a, b], 1, [a], success=False)
    run([a, b, b], 4, success=False)
    run([*shards, a], None, success=False)

    # Each shard alone fits. Together they must seal one batch during merge
    # and leave the rest in the same partition until final flush.
    row = (event("abc", "x" * MIB) + "\n").encode()
    rows_per_shard = 60
    for archive in (a, b):
        with gzip.open(archive, "wb", compresslevel=1) as output:
            for _ in range(rows_per_shard):
                output.write(row)
    one, = batches(run([a], 1, [a]))
    size, remainder = divmod(one[3], rows_per_shard)
    assert one[:3] == (11, 1, rows_per_shard) and remainder == 0
    capacity = 100 * MIB // size
    assert rows_per_shard < capacity < 2 * rows_per_shard
    both = run([a, b], 3, [a, b])
    assert "batches_before_final_flush=1" in both
    remaining = 2 * rows_per_shard - capacity
    assert batches(both) == [(11, 1, capacity, capacity * size),
                             (11, 2, remaining, remaining * size)]

print("Passed shard completion, error handling, shared partitions and 100 MiB batch splitting.")
