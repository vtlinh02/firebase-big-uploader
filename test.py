"""Offline regression tests for the shard pipeline. Run after make."""
import gzip
import json
import os
import random
import re
import string
import subprocess
import tempfile
import time
from pathlib import Path

APP = Path(__file__).resolve().parent / "build" / "firebase-big-uploader"
MIB = 1024 * 1024


def event(user, name="start"):
    return json.dumps({"event_timestamp": "1700000000000000", "event_name": name,
                       "event_params": [], "user_properties": [], "user_pseudo_id": user})


def run(archives, workers, merged=None, success=True):
    args = [] if workers is None else [str(workers)]
    result = subprocess.run([APP, "colony", "--local-gz", *archives, *args],
                            cwd=archives[0].parent, capture_output=True, text=True, timeout=30)
    assert (result.returncode == 0) == success, result.stderr + result.stdout
    path = re.search(r"^merged_log=(.+)$", result.stdout, re.M)
    if merged is not None:
        lines = (archives[0].parent / path[1]).read_text().splitlines()
        assert sorted(lines) == sorted(f"merged\t{p}" for p in merged), lines
    return result.stdout


def batches(output):
    return sorted(tuple(map(int, row)) for row in re.findall(
        r"^partition=(\d+) batch=(\d+) rows=(\d+) raw_bytes=(\d+)", output, re.M))


with tempfile.TemporaryDirectory() as directory:
    a, b = [Path(directory) / name for name in ("a.gz", "b.gz")]
    records = [event("abc"), event(None), "{", event("abc", "x" * (3 * MIB)),
               event(""), event("abc"), event("a")]
    a.write_bytes(gzip.compress("\n".join(records).encode()))
    reference = run([a], 1, [a])
    assert "rows=7 converted=6 failed=1 empty_or_missing_id=2" in reference
    assert batches(reference) == batches(run([a], 14, [a]))
    compressed = re.findall(r" zstd_bytes=(\d+) compressed_offset_s=", reference)
    assert len(compressed) == 3 and all(int(size) > 0 for size in compressed)
    assert {part: rows for part, _, rows, _ in batches(reference)} == {0: 2, 31: 3, 46: 1}

    b.write_bytes(gzip.compress(b""))
    shards = [a, b]
    for i in range(2, 16):
        shard = Path(directory) / f"shard-{i}.gz"
        shard.write_bytes(gzip.compress(b""))
        shards.append(shard)
    default_run = run(shards, None, shards)
    assert len(re.findall(r" workers=8$", default_run, re.M)) == 16
    assert batches(reference) == batches(default_run)
    assert "batches=0" in run([b], 14, [b])
    b.write_bytes(gzip.compress(event("abc").encode())[:-3])
    run([a, b], 1, success=False)
    run([a, b, b], 4, success=False)
    alias = Path(directory) / "alias.gz"
    os.link(a, alias)
    run([a, alias], 1, success=False)
    extra = Path(directory) / "extra.gz"

    # Input whitespace distinguishes the 16 MiB merge schedule from 8 MiB.
    row = (event("abc", "x" * MIB) + " " * (MIB // 10) + "\n").encode()
    rows_per_shard = 120
    total_rows = 2 * rows_per_shard
    for archive, count in ((a, rows_per_shard), (b, rows_per_shard), (extra, total_rows)):
        with gzip.open(archive, "wb", compresslevel=1) as output:
            for _ in range(count):
                output.write(row)
    one, = batches(run([a], 1, [a]))
    size, remainder = divmod(one[3], rows_per_shard)
    assert one[:3] == (31, 1, rows_per_shard) and remainder == 0

    merge_rows = [offset // len(row) for offset in range(16 * MIB, total_rows * len(row), 16 * MIB)]
    sealed_rows = next(count for count in merge_rows if count * size >= 210 * MIB)
    assert sealed_rows * size > 210 * MIB
    remaining = total_rows - sealed_rows
    assert batches(run([extra], 1, [extra])) == [
        (31, 1, sealed_rows, sealed_rows * size), (31, 2, remaining, remaining * size)]

    # Multiple workers and shards share the same global partition.
    both = run([a, b], 3, [a, b])
    assert "batches_before_final_flush=1" in both
    first, tail = batches(both)
    assert first[:2] == (31, 1) and tail[:2] == (31, 2)
    assert tail[3] < 210 * MIB <= first[3]
    assert first[2] + tail[2] == total_rows
    assert first[3] + tail[3] == total_rows * size

with tempfile.TemporaryDirectory() as directory:
    work = Path(directory)
    payload = work / "payload.gz"
    # Keep the gzip member larger than gzip's read buffer while the writer stays open.
    name = "".join(random.Random(0).choices(string.ascii_letters, k=2 * MIB))
    payload.write_bytes(gzip.compress((event("abc", name) + "\n").encode()))
    # This shard alone seals a batch before it releases its slot.
    large_payload = work / "large.gz"
    large_row = (event("abc", "x" * MIB) + "\n").encode()
    with gzip.open(large_payload, "wb", compresslevel=1) as output:
        for _ in range(215):
            output.write(large_row)
    fake = work / "gcloud"
    fake.write_text("""#!/usr/bin/env python3
import os, sys, time
from pathlib import Path
uri, destination = sys.argv[-2:]
assert "--do-not-decompress" in sys.argv and destination == "-"
name = Path(uri).name
scenario = Path.cwd().name
payload_file = "LARGE_GZIP_PAYLOAD" if scenario == "slots" and name == "events_000000000003.gz" else "TEST_GZIP_PAYLOAD"
payload = Path(os.environ[payload_file]).read_bytes()
if scenario == "gunzip":
    payload = b"invalid gzip"
sys.stdout.buffer.write(payload)
sys.stdout.buffer.flush()
if scenario == "download":
    # The gzip payload is valid, but the downloader still reports failure.
    sys.exit(1)
if scenario == "slots":
    Path(name + ".started").touch()
    for _ in range(1500):
        if Path(name + ".release").exists() or Path("release-all").exists():
            sys.exit(0)
        time.sleep(0.01)
    sys.exit(2)
""")
    fake.chmod(0o700)
    download_slots = 4
    names = [f"events_{i:012d}.gz" for i in range(2, 16)]
    env = dict(os.environ, PATH=f"{work}:{os.environ['PATH']}", COLONY_GCP_CREDENTIAL=str(fake),
               TEST_GZIP_PAYLOAD=str(payload), LARGE_GZIP_PAYLOAD=str(large_payload), TMPDIR=str(work))
    for stage in ("download", "gunzip"):
        case = work / stage
        case.mkdir()
        failed = subprocess.run([APP, "colony", "2026-12-08", names[0]], cwd=case, env=env,
                                capture_output=True, text=True, timeout=15)
        assert failed.returncode != 0 and "gcs_stream failed" in failed.stderr, failed.stderr
        assert not next(case.glob("merged-*.txt")).read_text()
        assert not list(work.glob("firebase-shard-*"))

    case = work / "slots"
    case.mkdir()

    def wait_for(condition):
        deadline = time.monotonic() + 5
        while not condition():
            assert time.monotonic() < deadline, "Timed out waiting for shard progress"
            time.sleep(0.01)

    def started():
        return sorted(marker.stem for marker in case.glob("*.started"))

    def release(index):
        (case / (names[index] + ".release")).touch()

    with (case / "run.log").open("w") as output, subprocess.Popen(
        [APP, "colony", "2026-12-08", *names], cwd=case, env=env,
        stdout=output, stderr=subprocess.STDOUT
    ) as process:
        try:
            wait_for(lambda: len(started()) >= download_slots)
            assert started() == names[:download_slots]
            # JSONL must grow while the downloader is still blocked.
            jsonl = next(work.glob("firebase-shard-*/3.jsonl"))
            wait_for(lambda: jsonl.stat().st_size > 0)
            assert not next(case.glob("merged-*.txt")).read_text()
            # Out-of-order download completions each start one new download.
            release(1)
            wait_for(lambda: len(started()) >= download_slots + 1)
            assert started() == names[:download_slots + 1]
            release(2)
            wait_for(lambda: len(started()) >= download_slots + 2)
            assert started() == names[:download_slots + 2]
        finally:
            (case / "release-all").touch()
        output = case / "run.log"
        assert process.wait(timeout=30) == 0, output.read_text()
        log = output.read_text()
        rows = len(names) - 1 + 215
        assert f"rows={rows} converted={rows} failed=0" in log
        assert "batches_before_final_flush=1" in log
        peak = re.search(r"raw_queue_peak_bytes=(\d+)", log)
        assert int(peak[1]) >= 210 * MIB
        stages = {}
        for line in log.splitlines():
            if line.startswith(("source=", "merged_source=")):
                source = line.split()[0].split("=", 1)[1]
                stages.setdefault(Path(source).name, {}).update(
                    (key, float(value)) for key, value in re.findall(r"(\w+_offset_s)=([\d.]+)", line))
        assert set(stages) == set(names)
        assert all(shard["prepare_start_offset_s"] <= shard["jsonl_ready_offset_s"]
                   <= shard["convert_start_offset_s"] <= shard["merge_done_offset_s"]
                   for shard in stages.values())
        assert stages[names[4]]["prepare_start_offset_s"] < stages[names[1]]["merge_done_offset_s"]
        for start, end, limit in (
            ("prepare_start_offset_s", "jsonl_ready_offset_s", 4),
            ("prepare_start_offset_s", "convert_start_offset_s", 8),
            ("convert_start_offset_s", "merge_done_offset_s", 4),
        ):
            intervals = [(shard[start], shard[end]) for shard in stages.values()]
            assert max(sum(begin <= t < finish for begin, finish in intervals) for t, _ in intervals) <= limit

print("Passed streaming gzip, staged shard limits, error handling, 16 MiB merges and whole 210 MiB batches.")
