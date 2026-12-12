"""Offline regression tests for up to twelve shards. Run after make."""
import gzip
import json
import os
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
    for i in range(2, 12):
        shard = Path(directory) / f"shard-{i}.gz"
        shard.write_bytes(gzip.compress(b""))
        shards.append(shard)
    default_run = run(shards, None, shards)
    assert len(re.findall(r" workers=1$", default_run, re.M)) == 12
    starts = {source: float(start) for source, start in re.findall(
        r"^download_source=(\S+) start_offset_s=(\S+)", default_run, re.M)}
    jsonl_ready = {source: float(ready) for source, ready in re.findall(
        r"^source=(\S+) .* jsonl_ready_offset_s=(\S+)", default_run, re.M)}
    for i in (4, 8):
        assert min(starts[str(s)] for s in shards[i:i+4]) >= max(
            jsonl_ready[str(s)] for s in shards[i-4:i])
    assert batches(reference) == batches(default_run)
    assert "batches=0" in run([b], 14, [b])
    b.write_bytes(gzip.compress(event("abc").encode())[:-3])
    run([a, b], 1, [a], success=False)
    run([a, b, b], 4, success=False)
    extra = Path(directory) / "extra.gz"
    extra.write_bytes(gzip.compress(b""))
    run([*shards, extra], None, success=False)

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

# A download or gunzip failure must prevent the next group from starting.
with tempfile.TemporaryDirectory() as directory:
    work = Path(directory)
    fake = work / "gcloud"
    fake.write_text("""#!/usr/bin/env python3
import gzip, sys, time
from pathlib import Path
uri, destination = sys.argv[-2:]
name = Path(uri).name
Path(name + ".started").touch()
if name == "events_000000000005.gz":
    # Shard 002 must be able to finish processing while download 005 is pending.
    first = "events_000000000002.gz"
    for _ in range(500):
        if any(first in f.read_text() for f in Path.cwd().glob("merged-*.txt")):
            break
        time.sleep(0.01)
    else:
        sys.exit(2)
    Path("gate-tested").touch()
    if Path.cwd().name == "download":
        sys.exit(1)
    Path(destination).write_bytes(b"invalid gzip")
    sys.exit(0)
Path(destination).write_bytes(gzip.compress(b""))
""")
    fake.chmod(0o700)
    names = [f"events_{i:012d}.gz" for i in range(2, 8)]
    env = dict(os.environ, PATH=f"{work}:{os.environ['PATH']}", COLONY_GCP_CREDENTIAL=str(fake))
    for stage in ("download", "gunzip"):
        case = work / stage
        case.mkdir()
        failed = subprocess.run([APP, "colony", "2026-12-08", *names], cwd=case, env=env,
                                capture_output=True, text=True, timeout=15)
        assert failed.returncode != 0 and (case / "gate-tested").exists(), failed.stderr
        assert sorted(f.stem for f in case.glob("*.started")) == names[:4]

print("Passed shard completion, error handling, shared partitions and 100 MiB batch splitting.")
