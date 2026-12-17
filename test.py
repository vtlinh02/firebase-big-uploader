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
COLONY_DATASET = "com.abi.colony.flow"
MIB = 1024 * 1024
LOCAL_MERGE_BYTES = 32 * MIB
BATCH_BYTES = 500 * MIB


def event(user, name="start"):
    return json.dumps({"event_timestamp": "1700000000000000", "event_name": name,
                       "event_params": [], "user_properties": [], "user_pseudo_id": user})


def run(archives, merged=None, success=True):
    result = subprocess.run([APP, COLONY_DATASET, "--local-gz", *archives],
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

    # Input whitespace makes the batch boundaries distinguish 32 MiB merges from 16 MiB merges.
    row = (event("abc", "x" * MIB) + " " * (MIB // 10) + "\n").encode()
    rows_per_shard = 272
    total_rows = 2 * rows_per_shard
    for archive, count in ((a, rows_per_shard), (b, rows_per_shard), (extra, total_rows)):
        with gzip.open(archive, "wb", compresslevel=1) as output:
            for _ in range(count):
                output.write(row)
    one, = batches(run([a], [a]))
    size, remainder = divmod(one[3], rows_per_shard)
    assert one[:3] == (31, 1, rows_per_shard) and remainder == 0

    merge_rows = [offset // len(row) for offset in range(LOCAL_MERGE_BYTES, total_rows * len(row), LOCAL_MERGE_BYTES)]
    sealed_rows = next(count for count in merge_rows if count * size >= BATCH_BYTES)
    assert sealed_rows * size > BATCH_BYTES
    remaining = total_rows - sealed_rows
    assert batches(run([extra], [extra])) == [
        (31, 1, sealed_rows, sealed_rows * size), (31, 2, remaining, remaining * size)]

    # Multiple workers and shards share the same global partition.
    both = run([a, b], [a, b])
    assert "batches_before_final_flush=1" in both
    first, tail = batches(both)
    assert first[:2] == (31, 1) and tail[:2] == (31, 2)
    assert tail[3] < BATCH_BYTES <= first[3]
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
    large_rows = 560
    with gzip.open(large_payload, "wb", compresslevel=1) as output:
        for _ in range(large_rows):
            output.write(large_row)
    resume_payload = work / "resume.gz"
    resume_rows = 19
    with gzip.open(resume_payload, "wb", compresslevel=1) as output:
        for _ in range(resume_rows - 1):
            output.write(large_row)
        output.write((event("different-user", name) + "\n").encode())
    resume_reference = run([resume_payload], [resume_payload])
    assert f"rows={resume_rows} converted={resume_rows} failed=0" in resume_reference

    auth = work / "gcloud"
    auth.write_text("""#!/bin/sh
test "$*" = 'auth print-access-token --quiet' || exit 2
test -f "$CLOUDSDK_AUTH_CREDENTIAL_FILE_OVERRIDE" || exit 3
printf '%s\\n' fake-token
""")
    auth.chmod(0o700)
    fake = work / "curl"
    fake.write_text(r"""#!/usr/bin/env python3
import json, os, sys, time
from pathlib import Path
from urllib.parse import parse_qs, unquote, urlsplit

url = urlsplit(sys.argv[-1])
query = parse_qs(url.query)
assert sys.stdin.read() == "Authorization: Bearer fake-token\n"
if "prefix" in query:
    prefix, = query["prefix"]
    export_case = os.getenv("FAKE_EXPORT_CASE")
    if prefix.startswith("2026-12-07/") and export_case:
        with Path("export-trace").open("a") as trace:
            print("list", file=trace)
        exported = Path("export-complete").exists()
        if export_case == "list-error" or (export_case == "relist-error" and exported):
            sys.stdout.buffer.write(b"HTTP/2 403 \r\nContent-Length: 0\r\n\r\n")
            sys.exit(0)
        result = {"items": [{"name": prefix + "000000000002.gz"}]} if (
            exported and export_case != "empty-output"
        ) else {"items": [{"name": prefix + "invalid.gz"}]}
    elif prefix.startswith("2026-12-08/"):
        items = {
            "": {"nextPageToken": "p=2+", "items": [{"name": prefix + "000000000004.gz"}]},
            "p=2+": {"nextPageToken": "p3"},
            "p3": {"items": [{"name": prefix + "000000000002.gz"},
                             {"name": prefix + "archive/000000000012.gz"},
                             {"name": prefix + "invalid.gz"}]},
        }
        result = items[query.get("pageToken", [""])[0]]
    else:
        result = {}
    body = json.dumps(result).encode()
    sys.stdout.buffer.write(f"HTTP/2 200 \r\nContent-Length: {len(body)}\r\n\r\n".encode() + body)
    sys.exit(0)
assert query.get("alt") == ["media"]
assert "Accept-Encoding: gzip" in sys.argv and "--compressed" not in sys.argv
name = Path(unquote(url.path)).name
scenario = Path.cwd().name
if scenario in ("resume", "wrong-range", "wrong-generation", "range-ignored", "changed"):
    payload_file = "RESUME_GZIP_PAYLOAD"
elif scenario == "slots" and name == "events_000000000003.gz":
    payload_file = "LARGE_GZIP_PAYLOAD"
else:
    payload_file = "TEST_GZIP_PAYLOAD"
payload = Path(os.environ[payload_file]).read_bytes()
if scenario == "gunzip":
    payload = payload[:-8]
if scenario == "bad-crc":
    payload = payload[:-8] + bytes([payload[-8] ^ 1]) + payload[-7:]
start = int(sys.argv[sys.argv.index("--range") + 1][:-1]) if "--range" in sys.argv else 0
if start:
    assert query.get("ifGenerationMatch") == ["1234"]
if scenario in ("resume", "wrong-range", "wrong-generation", "range-ignored", "changed"):
    with Path("requests").open("a") as requests:
        print(start, file=requests)
if scenario == "changed" and start:
    sys.stdout.buffer.write(b"HTTP/2 412 \r\nContent-Length: 0\r\n\r\n")
    sys.exit(0)
status = 206 if start and scenario != "range-ignored" else 200
generation = 4321 if scenario == "wrong-generation" and start else 1234
headers = f"HTTP/2 {status} \r\nx-goog-generation: {generation}\r\nContent-Length: {len(payload) - start}\r\n"
if start:
    range_start = start + (scenario == "wrong-range")
    headers += f"Content-Range: bytes {range_start}-{len(payload) - 1}/{len(payload)}\r\n"
sys.stdout.buffer.write((headers + "\r\n").encode())
if scenario in ("resume", "wrong-range", "wrong-generation", "range-ignored", "changed") and start == 0:
    sys.stdout.buffer.write(payload[:256003])
    sys.exit(18)
if scenario == "resume" and start == 256003:
    sys.stdout.buffer.write(payload[start:400007])
    sys.exit(0)  # A short stream can look like clean EOF to the caller.
if scenario == "retry-exhausted":
    if start == 0:
        sys.stdout.buffer.write(payload[:256003])
    sys.exit(56)
sys.stdout.buffer.write(payload[start:])
sys.stdout.buffer.flush()
if scenario == "download":
    # The gzip payload is valid, but the downloader still reports failure.
    sys.exit(56)
if scenario == "slots":
    Path(name + ".started").touch()
    for _ in range(1500):
        if Path(name + ".release").exists() or Path("release-all").exists():
            sys.exit(0)
        time.sleep(0.01)
    sys.exit(2)
""")
    fake.chmod(0o700)
    (work / "boto3.py").write_text("""
import os
from pathlib import Path

class DynamoDB:
    def query(self, **request):
        assert request["TableName"] == "FirebaseImportTracking"
        assert request["ConsistentRead"] is True
        if os.getenv("FAKE_EXPORT_CASE"):
            assert request["ExpressionAttributeValues"] == {
                ":folder": {"S": "export-data-buckets-colony-flow/2026-12-07/com.abi.colony.flow/"},
            }
            with Path("export-trace").open("a") as trace:
                print("tracking", file=trace)
            return {"Items": [{"fileName": {"S": "events_000000000002.gz"}}]}
        assert request["ExpressionAttributeValues"] == {
            ":folder": {"S": "export-data-buckets-colony-flow/2026-12-08/com.abi.colony.flow/"},
        }
        if os.getenv("FAKE_QUERY_ERROR"):
            raise RuntimeError("fixture query failed")
        if "ExclusiveStartKey" in request:
            assert request["ExclusiveStartKey"] == {"fileName": {"S": "events_000000000002.gz"}}
            return {"Items": [{"fileName": {"S": "events_000000000004.gz"}}]}
        return {"Items": [{"fileName": {"S": "events_000000000002.gz"}}],
                "LastEvaluatedKey": {"fileName": {"S": "events_000000000002.gz"}}}

    def batch_write_item(self, **request):
        raise AssertionError("These fixtures allow Query only")

def client(service, *, region_name, config):
    assert service == "dynamodb" and region_name == "eu-west-1"
    return DynamoDB()
""")
    botocore = work / "botocore"
    botocore.mkdir()
    (botocore / "__init__.py").touch()
    (botocore / "config.py").write_text("class Config:\n    def __init__(self, **kwargs): pass\n")
    google = work / "google"
    (google / "api_core").mkdir(parents=True)
    (google / "cloud").mkdir()
    for package in (google, google / "api_core", google / "cloud"):
        (package / "__init__.py").touch()
    (google / "api_core" / "exceptions.py").write_text("class NotFound(Exception): pass\n")
    (google / "cloud" / "bigquery.py").write_text("""
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from google.api_core.exceptions import NotFound

DestinationFormat = SimpleNamespace(NEWLINE_DELIMITED_JSON="NEWLINE_DELIMITED_JSON")
Compression = SimpleNamespace(GZIP="GZIP")
ExtractJobConfig = SimpleNamespace
table_id = "colony-flow.analytics_541300390.events_intraday_20261207"
scenario = os.environ["FAKE_EXPORT_CASE"]

def record(step):
    with Path("export-trace").open("a") as trace:
        print(step, file=trace)

def finish():
    record("wait")
    if scenario == "export-error":
        raise RuntimeError("fixture export failed")
    Path("export-complete").touch()

class Client:
    @classmethod
    def from_service_account_json(cls, path, *, project):
        assert Path(path) == Path("credentials/colony.json") and project == "colony-flow"
        return cls()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        pass

    def get_table(self, table):
        assert table == table_id
        record("table")
        if scenario == "missing-table":
            raise NotFound()
        if scenario == "table-error":
            raise PermissionError("fixture get_table denied")
        hours = 27 if scenario == "young-table" else 29
        return SimpleNamespace(created=datetime.now(timezone.utc) - timedelta(hours=hours), location="US")

    def extract_table(self, table, destination, *, job_config, location):
        assert table == table_id and location == "US"
        assert destination == "gs://export-data-buckets-colony-flow/2026-12-07/com.abi.colony.flow/events_*.gz"
        assert job_config.destination_format == "NEWLINE_DELIMITED_JSON" and job_config.compression == "GZIP"
        record("export")
        return SimpleNamespace(job_id="fixture-job", result=finish)
""")
    stream_slots = 20
    names = [f"events_{i:012d}.gz" for i in range(2, stream_slots + 4)]
    credentials = work / "credentials"
    credentials.mkdir()
    (credentials / "colony.json").touch()
    env = dict(os.environ, PATH=f"{work}:{os.environ['PATH']}",
               TEST_GZIP_PAYLOAD=str(payload), LARGE_GZIP_PAYLOAD=str(large_payload),
               RESUME_GZIP_PAYLOAD=str(resume_payload), TMPDIR=str(work), PYTHONPATH=str(work))
    env.pop("S3_BUCKET", None)
    env.pop("FIREBASE_TRACKING", None)

    listed = subprocess.run([APP, COLONY_DATASET, "2026-12-08", "--list"], cwd=work, env=env,
                            capture_output=True, text=True, timeout=10, check=True)
    assert "gcs_list_pages=3 gcs_list_shards=2" in listed.stdout
    assert [Path(uri).name for uri in listed.stdout.splitlines() if uri.startswith("gs://")] == [names[0], names[2]]
    missing_bucket = subprocess.run([APP, COLONY_DATASET, "2026-12-08", "--upload", names[0]], cwd=work, env=env,
                                    capture_output=True, text=True, timeout=10)
    assert missing_bucket.returncode != 0 and "Set S3_BUCKET in .env" in missing_bucket.stderr
    assert "gcs_list_pages=" not in missing_bucket.stdout
    (work / ".env").write_text('S3_BUCKET = "fixture-bucket" # test configuration\n')
    invalid_bucket = subprocess.run([APP, COLONY_DATASET, "2026-12-08", "--upload", names[0]], cwd=work,
                                    env=dict(env, S3_BUCKET="s3://fixture-bucket"),
                                    capture_output=True, text=True, timeout=10)
    assert invalid_bucket.returncode != 0 and "S3_BUCKET must be a bucket name" in invalid_bucket.stderr
    for args, error in ((["2026-12-08", "--upload", names[1]], "Requested shard is missing"),
                        (["2026-12-07", "--upload", names[0]], "Requested shard is missing")):
        result = subprocess.run([APP, COLONY_DATASET, *args], cwd=work, env=env,
                                capture_output=True, text=True, timeout=10)
        assert result.returncode != 0 and error in result.stderr and "s3_run=" not in result.stdout

    for args in (["2026-12-08"], ["2026-12-08", "--upload", names[0], names[2]]):
        result = subprocess.run([APP, COLONY_DATASET, *args], cwd=work, env=env, capture_output=True,
                                text=True, timeout=10, check=True)
        assert "tracking_mode=read tracking_candidates=2 tracking_skipped=2 tracking_to_process=0" in result.stdout
        assert "s3_run=" not in result.stdout
    result = subprocess.run([APP, COLONY_DATASET, "2026-12-08"], cwd=work, env=dict(env, FAKE_QUERY_ERROR="1"),
                            capture_output=True, text=True, timeout=10)
    assert result.returncode != 0 and "fixture query failed" in result.stderr
    assert "s3_run=" not in result.stdout

    for scenario, steps, stdout, stderr, exit_code in (
        ("list-only", "list", "gcs_list_shards=0", "", 0),
        ("success", "list table export wait list tracking", "tracking_skipped=1 tracking_to_process=0", "", 0),
        ("missing-table", "list table", "", "day_skipped=bigquery_table_missing", 0),
        ("young-table", "list table", "day_skipped=bigquery_table_too_young", "", 0),
        ("empty-output", "list table export wait list", "", "day_skipped=bigquery_export_no_shards", 0),
        ("list-error", "list", "", "GCS list failed", 1),
        ("invalid-tracking", "list", "", "FIREBASE_TRACKING must be read or write", 1),
        ("table-error", "list table", "", "fixture get_table denied", 1),
        ("export-error", "list table export wait", "", "job_id=fixture-job error=fixture export failed", 1),
        ("relist-error", "list table export wait list", "", "GCS listing after BigQuery export failed", 1),
    ):
        case = work / scenario
        case.mkdir()
        (case / "credentials").symlink_to(credentials, target_is_directory=True)
        args = [APP, COLONY_DATASET, "2026-12-07"]
        if scenario == "list-only":
            args.append("--list")
        case_env = dict(env, S3_BUCKET="fixture-bucket", FAKE_EXPORT_CASE=scenario)
        if scenario == "invalid-tracking":
            case_env["FIREBASE_TRACKING"] = "invalid"
        result = subprocess.run(args, cwd=case, env=case_env,
                                capture_output=True, text=True, timeout=10)
        assert result.returncode == exit_code, result.stderr + result.stdout
        assert stdout in result.stdout and (stderr in result.stderr if stderr else not result.stderr), result
        assert (case / "export-trace").read_text().split() == steps.split()
        assert "s3_run=" not in result.stdout

    for stage, expected_error in (("download", "GCS curl exit 56"), ("gunzip", "Truncated gzip stream"),
                                  ("bad-crc", "incorrect data check"),
                                  ("retry-exhausted", "GCS retries exhausted"),
                                  ("resume", None), ("wrong-range", "Unexpected GCS Content-Range"),
                                  ("wrong-generation", "GCS generation changed"),
                                  ("range-ignored", "Unexpected GCS HTTP 200"),
                                  ("changed", "Unexpected GCS HTTP 412")):
        case = work / stage
        case.mkdir()
        (case / "credentials").symlink_to(credentials, target_is_directory=True)
        result = subprocess.run([APP, COLONY_DATASET, "2026-12-08", names[0]], cwd=case, env=env,
                                capture_output=True, text=True, timeout=25)
        merged = next(case.glob("merged-*.txt")).read_text()
        if expected_error is None:
            assert result.returncode == 0, result.stderr + result.stdout
            assert (case / "requests").read_text().split() == ["0", "256003", "400007"]
            assert batches(result.stdout) == batches(resume_reference)
            assert "gcs_retry " in result.stdout and merged.count("merged\t") == 1
            assert not list(case.glob("failed-*.jsonl"))
        else:
            assert result.returncode != 0 and expected_error in result.stderr, result.stderr
            assert not merged and "total_s=" not in result.stdout
            failure_log, = case.glob("failed-*.jsonl")
            shard_error, run_error = map(json.loads, failure_log.read_text().splitlines())
            assert shard_error["source"].endswith("/" + names[0])
            assert shard_error["merged_log"] == next(case.glob("merged-*.txt")).name
            assert expected_error in shard_error["error"] and run_error["stage"] == "run"
            assert shard_error["generation"] == "1234"
            if stage == "retry-exhausted":
                assert shard_error["stage"] == "read_gzip" and shard_error["retries"] == 4
                assert shard_error["compressed_received_bytes"] == shard_error["compressed_consumed_bytes"] == 256003
                assert shard_error["compressed_size_bytes"] == payload.stat().st_size
            if stage == "bad-crc":
                assert shard_error["stage"] == "gzip_decode" and shard_error["retries"] == 0
                assert shard_error["compressed_received_bytes"] == payload.stat().st_size
                assert 0 < shard_error["compressed_consumed_bytes"] <= shard_error["compressed_received_bytes"]
            if (case / "requests").exists():
                assert (case / "requests").read_text().split() == ["0", "256003"]
        assert all(path.name.startswith("failed-") for path in work.rglob("*.jsonl"))

    case = work / "slots"
    case.mkdir()
    (case / "credentials").symlink_to(credentials, target_is_directory=True)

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
        ["stdbuf", "-oL", APP, COLONY_DATASET, "2026-12-08", *names], cwd=case, env=env,
        stdout=output, stderr=subprocess.STDOUT
    ) as process:
        try:
            wait_for(lambda: len(started()) >= stream_slots)
            assert started() == names[:stream_slots]
            # Compression must begin while all GCS writers are still held open.
            wait_for(lambda: re.search(r"^partition=", run_log.read_text(), re.M))
            assert not next(case.glob("merged-*.txt")).read_text()
            assert not list(case.glob("*.jsonl"))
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
        assert int(peak[1]) >= BATCH_BYTES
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

print("Passed BigQuery export fallback, paginated listing, 20 concurrent streams, range recovery, "
      "failure logs, 32 MiB merges and whole 500 MiB batches.")
