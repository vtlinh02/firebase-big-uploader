"""DynamoDB tracking helper for firebase-big-uploader."""

import argparse
import json
import random
import re
import sys
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor

TABLE = "FirebaseImportTracking"
REGION = "eu-west-1"
BATCH_SIZE = 25
MAX_IN_FLIGHT = 16
MAX_BATCH_ATTEMPTS = 5
TTL_SECONDS = 7 * 24 * 60 * 60
SHARD_NAME = re.compile(r"events_[0-9]{12}\.gz")


def list_tracked(client, folder):
    request = {
        "TableName": TABLE,
        "ConsistentRead": True,
        "KeyConditionExpression": "#folder = :folder",
        "ProjectionExpression": "#file",
        "ExpressionAttributeNames": {"#folder": "folder", "#file": "fileName"},
        "ExpressionAttributeValues": {":folder": {"S": folder}},
    }
    while True:
        result = client.query(**request)
        for item in result.get("Items", []):
            name = item["fileName"]["S"]
            if SHARD_NAME.fullmatch(name):
                yield name
        start_key = result.get("LastEvaluatedKey")
        if not start_key:
            return
        if start_key == request.get("ExclusiveStartKey"):
            raise RuntimeError("DynamoDB repeated the tracking query page key")
        request["ExclusiveStartKey"] = start_key


def write_batch(client, requests):
    for attempt in range(MAX_BATCH_ATTEMPTS):
        try:
            result = client.batch_write_item(RequestItems={TABLE: requests})
        except Exception as error:
            # The SDK already retries transport failures and throttling errors.
            return requests, str(error)
        requests = result.get("UnprocessedItems", {}).get(TABLE, [])
        if not requests:
            return [], None
        if attempt + 1 < MAX_BATCH_ATTEMPTS:
            time.sleep(0.1 * 2**attempt * (1 + random.random()))
    return requests, "DynamoDB still returned UnprocessedItems after retries"


def write_tracked(client, folder, names):
    if not names:
        return []
    if len(set(names)) != len(names) or any(not SHARD_NAME.fullmatch(name) for name in names):
        raise ValueError("Expected distinct events_<12 digits>.gz file names")

    expires = str(int(time.time()) + TTL_SECONDS)
    requests = [
        {"PutRequest": {"Item": {
            "folder": {"S": folder}, "fileName": {"S": name}, "timeToLive": {"N": expires},
        }}}
        for name in names
    ]
    batches = [requests[i:i + BATCH_SIZE] for i in range(0, len(requests), BATCH_SIZE)]
    unconfirmed = []
    with ThreadPoolExecutor(max_workers=min(MAX_IN_FLIGHT, len(batches))) as pool:
        for pending, error in pool.map(lambda batch: write_batch(client, batch), batches):
            unconfirmed.extend(
                {"item": request["PutRequest"]["Item"], "error": error} for request in pending
            )
    return unconfirmed


def make_client():
    import boto3
    from botocore.config import Config

    config = Config(
        max_pool_connections=MAX_IN_FLIGHT,
        connect_timeout=5,
        read_timeout=30,
        retries={"mode": "standard", "total_max_attempts": 5},
    )
    return boto3.client("dynamodb", region_name=REGION, config=config)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("operation", choices=("query", "write"))
    parser.add_argument("folder")
    args = parser.parse_args()

    client = make_client()
    if args.operation == "query":
        for name in list_tracked(client, args.folder):
            print(name)
        return 0

    names = sys.stdin.read().splitlines()
    unconfirmed = write_tracked(client, args.folder, names)
    print(f"tracking_written={len(names) - len(unconfirmed)} tracking_unconfirmed={len(unconfirmed)}", flush=True)
    if unconfirmed:
        with tempfile.NamedTemporaryFile(
            mode="w", encoding="utf-8", dir=".", prefix="tracking-pending-", suffix=".jsonl", delete=False
        ) as log:
            for item in unconfirmed:
                log.write(json.dumps(item) + "\n")
        print(f"tracking_pending_log={log.name}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception as error:
        print(f"DynamoDB tracking: {error}", file=sys.stderr)
        sys.exit(1)
