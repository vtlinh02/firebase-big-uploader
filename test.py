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
    downloads = {source: (float(start), float(ready)) for source, start, ready in re.findall(
        r"^download_source=(\S+) start_offset_s=(\S+) ready_offset_s=(\S+)", default_run, re.M)}
    for i in (4, 8):
        assert min(downloads[str(s)][0] for s in shards[i:i+4]) >= max(
            downloads[str(s)][1] for s in shards[i-4:i])
    assert batches(reference) == batches(default_run)
    assert "batches=0" in run([b], 14, [b])
    b.write_bytes(gzip.compress(event("abc").encode())[:-3])
    run([a, b], 1, [a], success=False)
    run([a, b, b], 4, success=False)
    extra = Path(directory) / "extra.gz"
    extra.write_bytes(gzip.compress(b""))
    run([*shards, extra], None, success=False)

    # The newline of some events lands after a 10 MiB input boundary.
    row = (event("abc", "x" * MIB) + "\n").encode()
    rows_per_shard = 60
    total_rows = 2 * rows_per_shard
    for archive, count in ((a, rows_per_shard), (b, rows_per_shard), (extra, total_rows)):
        with gzip.open(archive, "wb", compresslevel=1) as output:
            for _ in range(count):
                output.write(row)
    one, = batches(run([a], 1, [a]))
    size, remainder = divmod(one[3], rows_per_shard)
    assert one[:3] == (11, 1, rows_per_shard) and remainder == 0

    merge_rows = [offset // len(row) for offset in range(10 * MIB, total_rows * len(row), 10 * MIB)]
    sealed_rows = next(count for count in merge_rows if count * size >= 100 * MIB)
    assert sealed_rows * size > 100 * MIB
    remaining = total_rows - sealed_rows
    assert batches(run([extra], 1, [extra])) == [
        (11, 1, sealed_rows, sealed_rows * size), (11, 2, remaining, remaining * size)]

    # Multiple workers and shards share the same global partition.
    both = run([a, b], 3, [a, b])
    assert "batches_before_final_flush=1" in both
    first, tail = batches(both)
    assert first[:2] == (11, 1) and tail[:2] == (11, 2)
    assert tail[3] < 100 * MIB <= first[3]
    assert first[2] + tail[2] == total_rows
    assert first[3] + tail[3] == total_rows * size

# A download failure blocks the next group. Gunzip can overlap its downloads.
with tempfile.TemporaryDirectory() as directory:
    work = Path(directory)
    fake = work / "gcloud"
    fake.write_text("""#!/usr/bin/env python3
import gzip, sys, time
from pathlib import Path
uri, destination = sys.argv[-2:]
name = Path(uri).name
Path(name + ".started").touch()
if name == "events_000000000005.gz" and Path.cwd().name == "download":
    # Shard 002 must be able to finish processing while download 005 is pending.
    first = "events_000000000002.gz"
    for _ in range(500):
        if any(first in f.read_text() for f in Path.cwd().glob("merged-*.txt")):
            break
        time.sleep(0.01)
    else:
        sys.exit(2)
    Path("gate-tested").touch()
    sys.exit(1)
Path(destination).write_bytes(gzip.compress(b""))
""")
    fake.chmod(0o700)
    fake_gzip = work / "gzip"
    fake_gzip.write_text("""#!/usr/bin/env python3
import gzip, sys, time
from pathlib import Path
archive = Path(sys.argv[-1])
if archive.name == "events_000000000005.gz" and Path.cwd().name == "gunzip":
    for _ in range(500):
        if Path("events_000000000006.gz.started").exists():
            Path("gate-tested").touch()
            sys.exit(1)
        time.sleep(0.01)
    sys.exit(2)
sys.stdout.buffer.write(gzip.decompress(archive.read_bytes()))
""")
    fake_gzip.chmod(0o700)
    names = [f"events_{i:012d}.gz" for i in range(2, 8)]
    env = dict(os.environ, PATH=f"{work}:{os.environ['PATH']}", COLONY_GCP_CREDENTIAL=str(fake))
    for stage in ("download", "gunzip"):
        case = work / stage
        case.mkdir()
        failed = subprocess.run([APP, "colony", "2026-12-08", *names], cwd=case, env=env,
                                capture_output=True, text=True, timeout=15)
        assert failed.returncode != 0 and (case / "gate-tested").exists(), failed.stderr
        expected = names[:4] if stage == "download" else names
        assert sorted(f.stem for f in case.glob("*.started")) == expected

print("Passed shard completion, error handling, 10 MiB input merges and whole-batch compression.")
