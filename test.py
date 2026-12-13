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


def run(archives, merged=None, success=True):
    result = subprocess.run([APP, "colony", "--local-gz", *archives],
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
    reference = run([a], [a])
    assert "rows=7 converted=6 failed=1 empty_or_missing_id=2" in reference
    compressed = re.findall(r" zstd_bytes=(\d+) compressed_offset_s=", reference)
    assert len(compressed) == 3 and all(int(size) > 0 for size in compressed)
    assert {part: rows for part, _, rows, _ in batches(reference)} == {0: 2, 31: 3, 46: 1}

    data = "\n".join(records).encode()
    # A row spans two independently checksummed gzip members.
    a.write_bytes(gzip.compress(data[:15]) + gzip.compress(data[15:]) + bytes(32))
    assert batches(reference) == batches(run([a], [a]))

    b.write_bytes(gzip.compress(b""))
    shards = [a, b]
    for i in range(2, 16):
        shard = Path(directory) / f"shard-{i}.gz"
        shard.write_bytes(gzip.compress(b""))
        shards.append(shard)
    default_run = run(shards, shards)
    assert len(re.findall(r" workers=1 ", default_run)) == 16
    assert batches(reference) == batches(default_run)
    assert "batches=0" in run([b], [b])
    b.write_bytes(gzip.compress(event("abc").encode())[:-3])
    run([a, b], success=False)
    data = bytearray(gzip.compress(event("abc").encode()))
    data[-8] ^= 1
    b.write_bytes(data)
    run([b], [], success=False)
    run([a, b, b], success=False)
    alias = Path(directory) / "alias.gz"
    os.link(a, alias)
    run([a, alias], success=False)
    extra = Path(directory) / "extra.gz"

    # Input whitespace distinguishes the 16 MiB merge schedule from 8 MiB.
    row = (event("abc", "x" * MIB) + " " * (MIB // 10) + "\n").encode()
    rows_per_shard = 120
    total_rows = 2 * rows_per_shard
    for archive, count in ((a, rows_per_shard), (b, rows_per_shard), (extra, total_rows)):
        with gzip.open(archive, "wb", compresslevel=1) as output:
            for _ in range(count):
                output.write(row)
    one, = batches(run([a], [a]))
    size, remainder = divmod(one[3], rows_per_shard)
    assert one[:3] == (31, 1, rows_per_shard) and remainder == 0

    merge_rows = [offset // len(row) for offset in range(16 * MIB, total_rows * len(row), 16 * MIB)]
    sealed_rows = next(count for count in merge_rows if count * size >= 210 * MIB)
    assert sealed_rows * size > 210 * MIB
    remaining = total_rows - sealed_rows
    assert batches(run([extra], [extra])) == [
        (31, 1, sealed_rows, sealed_rows * size), (31, 2, remaining, remaining * size)]

    # Multiple workers and shards share the same global partition.
    both = run([a, b], [a, b])
    assert "batches_before_final_flush=1" in both
    first, tail = batches(both)
    assert first[:2] == (31, 1) and tail[:2] == (31, 2)
    assert tail[3] < 210 * MIB <= first[3]
    assert first[2] + tail[2] == total_rows
    assert first[3] + tail[3] == total_rows * size

with tempfile.TemporaryDirectory() as directory:
    work = Path(directory)
    payload = work / "payload.gz"
    # Keep the gzip member larger than the compressed read buffer.
    name = "".join(random.Random(0).choices(string.ascii_letters, k=2 * MIB))
    payload.write_bytes(gzip.compress((event("abc", name) + "\n").encode()))
    # Enough decoded rows to seal a batch while the GCS pipe is still open.
    large_payload = work / "large.gz"
    large_row = (event("abc", "x" * MIB) + "\n").encode()
    large_rows = 280
    with gzip.open(large_payload, "wb", compresslevel=1) as output:
        for _ in range(large_rows):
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
    payload = payload[:-8]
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
    stream_slots = 20
    names = [f"events_{i:012d}.gz" for i in range(2, stream_slots + 4)]
    env = dict(os.environ, PATH=f"{work}:{os.environ['PATH']}", COLONY_GCP_CREDENTIAL=str(fake),
               TEST_GZIP_PAYLOAD=str(payload), LARGE_GZIP_PAYLOAD=str(large_payload), TMPDIR=str(work))
    for stage, error in (("download", "gcloud download failed"), ("gunzip", "Truncated gzip stream")):
        case = work / stage
        case.mkdir()
        failed = subprocess.run([APP, "colony", "2026-12-08", names[0]], cwd=case, env=env,
                                capture_output=True, text=True, timeout=15)
        assert failed.returncode != 0 and error in failed.stderr, failed.stderr
        assert not next(case.glob("merged-*.txt")).read_text()
        assert "total_s=" not in failed.stdout
        assert not list(work.rglob("*.jsonl"))

    case = work / "slots"
    case.mkdir()

    def wait_for(condition):
        deadline = time.monotonic() + 10
        while not condition():
            assert time.monotonic() < deadline, "Timed out waiting for shard progress"
            time.sleep(0.01)

    def started():
        return sorted(marker.stem for marker in case.glob("*.started"))

    def release(index):
        (case / (names[index] + ".release")).touch()

    run_log = case / "run.log"
    with run_log.open("w") as output, subprocess.Popen(
        ["stdbuf", "-oL", APP, "colony", "2026-12-08", *names], cwd=case, env=env,
        stdout=output, stderr=subprocess.STDOUT
    ) as process:
        try:
            wait_for(lambda: len(started()) >= stream_slots)
            assert started() == names[:stream_slots]
            # Compression must begin while all GCS writers are still held open.
            wait_for(lambda: re.search(r"^partition=", run_log.read_text(), re.M))
            assert not next(case.glob("merged-*.txt")).read_text()
            assert not list(work.rglob("*.jsonl"))
            # Out-of-order download completions each start one new download.
            release(1)
            wait_for(lambda: len(started()) >= stream_slots + 1)
            assert started() == names[:stream_slots + 1]
            release(2)
            wait_for(lambda: started() == names)
        finally:
            (case / "release-all").touch()
        assert process.wait(timeout=30) == 0, run_log.read_text()
        log = run_log.read_text()
        rows = len(names) - 1 + large_rows
        assert f"rows={rows} converted={rows} failed=0" in log
        assert "batches_before_final_flush=1" in log
        peak = re.search(r"raw_queue_peak_bytes=(\d+)", log)
        assert int(peak[1]) >= 210 * MIB
        peak_batches = re.search(r"raw_queue_peak_batches=(\d+)", log)
        assert 1 <= int(peak_batches[1]) <= 16
        stages = {}
        for line in log.splitlines():
            if line.startswith(("source=", "merged_source=")):
                source = line.split()[0].split("=", 1)[1]
                stages.setdefault(Path(source).name, {}).update(
                    (key, float(value)) for key, value in re.findall(r"(\w+_offset_s)=([\d.]+)", line))
        assert set(stages) == set(names)
        assert all(shard["stream_start_offset_s"] <= shard["first_row_offset_s"]
                   <= shard["stream_eof_offset_s"] <= shard["merge_done_offset_s"]
                   for shard in stages.values())
        intervals = [(s["stream_start_offset_s"], s["merge_done_offset_s"]) for s in stages.values()]
        assert max(sum(begin <= t < finish for begin, finish in intervals) for t, _ in intervals) == stream_slots

print("Passed 20 concurrent streams, conversion before EOF, stream failures, 16 MiB merges and whole 210 MiB batches.")
