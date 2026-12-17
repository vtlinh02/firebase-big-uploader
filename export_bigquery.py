"""Export one Firebase source table as gzip-compressed JSONL."""

import argparse
import sys
from datetime import datetime, timedelta, timezone


# The uploader treats this exit status as a skipped day.
DAY_SKIPPED = 3
MIN_TABLE_AGE = timedelta(hours=28)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("dataset")
    parser.add_argument("date")
    parser.add_argument("project_id")
    parser.add_argument("table")
    parser.add_argument("destination")
    parser.add_argument("creds_path")
    args = parser.parse_args()

    context = f"dataset={args.dataset} date={args.date} table={args.table}"
    job_id = None
    try:
        from google.api_core.exceptions import NotFound
        from google.cloud import bigquery

        with bigquery.Client.from_service_account_json(args.creds_path, project=args.project_id) as client:
            try:
                table = client.get_table(args.table)
            except NotFound:
                print(f"day_skipped=bigquery_table_missing {context}", file=sys.stderr)
                return DAY_SKIPPED

            age = datetime.now(timezone.utc) - table.created
            if age < MIN_TABLE_AGE:
                hours = age.total_seconds() / 3600
                print(f"day_skipped=bigquery_table_too_young {context} table_age_hours={hours:.2f}")
                return DAY_SKIPPED

            config = bigquery.ExtractJobConfig(
                destination_format=bigquery.DestinationFormat.NEWLINE_DELIMITED_JSON,
                compression=bigquery.Compression.GZIP,
            )
            job = client.extract_table(args.table, args.destination, job_config=config, location=table.location)
            job_id = job.job_id
            print(f"bigquery_export_started {context} job_id={job_id} destination={args.destination}", flush=True)
            job.result()
            print(f"bigquery_export_succeeded {context} job_id={job_id}")
    except Exception as error:
        job_context = f" job_id={job_id}" if job_id else ""
        print(f"bigquery_export_failed {context}{job_context} error={error}", file=sys.stderr)
        return 1

    return 0


if __name__ == "__main__":
    sys.exit(main())
