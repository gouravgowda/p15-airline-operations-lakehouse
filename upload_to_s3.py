"""PyCharm + boto3 automation for P15 (sir's Topic 7).

NEVER hard-code AWS keys in code. Credentials are picked up in this order:
  1. AWS Toolkit for PyCharm / VS Code (shared config)
  2. Environment variables AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY
  3. ~/.aws/credentials  (aws configure)

Usage (PyCharm terminal, in the project folder):
  pip install boto3

  python upload_to_s3.py --bucket YOUR_BUCKET                 # upload raw/ (Bronze)
  python upload_to_s3.py --bucket YOUR_BUCKET --list-only
  python upload_to_s3.py --bucket YOUR_BUCKET --start-crawler airline-raw-crawler
  python upload_to_s3.py --bucket YOUR_BUCKET --job 1         # Bronze -> Silver
  python upload_to_s3.py --bucket YOUR_BUCKET --job 2         # Silver -> Gold
  python upload_to_s3.py --bucket YOUR_BUCKET --job-state airline-etl-bronze-to-silver
  python upload_to_s3.py --bucket YOUR_BUCKET --break-job 1   # FAIL A RUN ON PURPOSE

--break-job exists for one reason: the EventBridge -> SNS email only fires on a
FAILED Glue run. It starts the job with a non-existent output path so the run
genuinely fails, which is what you screenshot for Topic 6.

The bucket must already exist (Topic 1: create it in the Console first, in the
SAME region, ap-southeast-2 -- every service must match).
"""
import argparse
import sys
from pathlib import Path

try:
    import boto3
    from botocore.exceptions import ClientError, NoCredentialsError
except ImportError:
    sys.exit("boto3 not installed. Run: pip install boto3   (in your PyCharm venv)")

REGION = "ap-southeast-2"

# Local sample file -> S3 key. raw/ is the BRONZE layer: files land as-is.
UPLOAD_MAP = {
    "airports/airports.json": "raw/airports/airports.json",
    "airlines/airlines.csv": "raw/airlines/airlines.csv",
    "aircraft/aircraft.xml": "raw/aircraft/aircraft.xml",
    "schedules/schedules.csv": "raw/schedules/schedules.csv",
    "flight_events/flight_events.csv": "raw/flight_events/flight_events.csv",
    "manifests/manifests.jsonl": "raw/manifests/manifests.jsonl",
}

# Queryable copies produced by convert_reference_files.py. These do NOT replace
# the Bronze originals; they exist because JsonSerDe cannot read a pretty-printed
# JSON array, and neither the Glue crawler nor Athena can parse XML at all.
CONVERTED_MAP = {
    "airports/airports.jsonl": "raw/airports_jsonl/airports.jsonl",
    "aircraft/aircraft.csv": "raw/aircraft_csv/aircraft.csv",
}

JOB_NAMES = {
    "1": "airline-etl-bronze-to-silver",
    "2": "airline-etl-silver-to-gold",
}


def list_bucket(s3, bucket):
    print(f"\nObjects in s3://{bucket}/")
    paginator = s3.get_paginator("list_objects_v2")
    n = 0
    for page in paginator.paginate(Bucket=bucket):
        for obj in page.get("Contents", []):
            print(f"  {obj['Key']:55s} {obj['Size']:>10,} bytes")
            n += 1
    if n == 0:
        print("  (empty)")


def main():
    ap = argparse.ArgumentParser(description="P15 boto3 helper: upload / list / trigger AWS jobs")
    ap.add_argument("--bucket", required=True, help="your S3 bucket name (globally unique)")
    ap.add_argument("--region", default=REGION, help=f"default {REGION} (must match everything else)")
    ap.add_argument("--sample-dir", default="sample_data")
    ap.add_argument("--list-only", action="store_true", help="just list the bucket, upload nothing")
    ap.add_argument("--start-crawler", metavar="CRAWLER_NAME")
    ap.add_argument("--job", choices=["1", "2"], help="start Glue job 1 (Bronze->Silver) or 2 (Silver->Gold)")
    ap.add_argument("--job-name", help="override the Glue job name from JOB_NAMES")
    ap.add_argument("--job-state", metavar="JOB_NAME", help="print the latest run state of a Glue job")
    ap.add_argument("--break-job", choices=["1", "2"], help="start a job that WILL fail (EventBridge/SNS demo)")
    args = ap.parse_args()

    session = boto3.Session(region_name=args.region)
    try:
        identity = session.client("sts").get_caller_identity()
    except NoCredentialsError:
        sys.exit("No AWS credentials found. Configure the AWS Toolkit in PyCharm, or run: aws configure")
    print(f"Connected as : {identity['Arn']}")
    print(f"Region       : {args.region}")

    s3 = session.client("s3")
    try:
        s3.head_bucket(Bucket=args.bucket)
    except ClientError:
        sys.exit(f"Bucket '{args.bucket}' not found / wrong region. "
                 f"Create it first in {args.region} (Topic 1).")

    # ------------------------------------------------------------ upload Bronze
    if not args.list_only:
        base = Path(args.sample_dir)
        for local_rel, s3_key in {**UPLOAD_MAP, **CONVERTED_MAP}.items():
            local = base / local_rel
            if not local.exists():
                if local_rel in CONVERTED_MAP:
                    print(f"SKIP  {local}  (run convert_reference_files.py first)")
                    continue
                sys.exit(f"Missing file: {local}   (run this from the project folder)")
            print(f"Upload {local_rel:32s} -> s3://{args.bucket}/{s3_key}")
            s3.upload_file(str(local), args.bucket, s3_key)
        print("\nBronze upload complete. raw/ holds the originals; the _jsonl/ and "
              "_csv/ copies are what Athena/SQL can actually read.")

    list_bucket(s3, args.bucket)

    # --------------------------------------------------------------- crawler
    if args.start_crawler:
        glue = session.client("glue")
        glue.start_crawler(Name=args.start_crawler)
        print(f"\nCrawler started: {args.start_crawler}   (Glue > Crawlers for state)")

    # ---------------------------------------------------------------- Glue jobs
    def start(number, output_base):
        name = args.job_name or JOB_NAMES[number]
        if number == "1":
            argv = {
                "--input_base": f"s3://{args.bucket}/raw",
                "--output_base": output_base,
                "--aircraft_csv": f"s3://{args.bucket}/raw/aircraft_csv/aircraft.csv",
            }
        else:
            argv = {
                "--input_base": f"s3://{args.bucket}/processed/silver",
                "--output_base": output_base,
            }
        run = glue.start_job_run(JobName=name, Arguments=argv)
        print(f"\nGlue job '{name}' started. RunId: {run['JobRunId']}")
        print(f"  output_base = {output_base}")
        return run["JobRunId"]

    glue = session.client("glue")

    if args.job == "1":
        start("1", f"s3://{args.bucket}/processed/silver")
        print("\nNext: --job-state airline-etl-bronze-to-silver, then --job 2.")
    elif args.job == "2":
        start("2", f"s3://{args.bucket}/processed/gold")
        print("\nNext: open Athena and run aws/athena_queries.sql Step 6.")

    if args.break_job:
        # A real Glue failure, not a simulation. An unwritable location makes the
        # Spark write throw, the run goes to FAILED, and EventBridge fires the
        # rule that mails the SNS topic. This is the Topic 6 screenshot.
        print("\n--- DELIBERATE FAILURE MODE (EventBridge -> SNS demo) ---")
        start(args.break_job, "s3://this-bucket-does-not-exist-p15/processed/out")
        print("Expect state FAILED within a few minutes, then an email from SNS.")
        print("Check the subscription first: an unconfirmed SNS email receives nothing.")

    if args.job_state:
        runs = glue.get_job_runs(JobName=args.job_state, MaxResults=1).get("JobRuns", [])
        if not runs:
            print(f"\nNo runs yet for '{args.job_state}'.")
        else:
            r = runs[0]
            print(f"\n{r['JobName']} latest run {r['Id']}")
            print(f"  state      = {r.get('JobRunState')}")
            print(f"  started    = {r.get('StartedOn')}")
            print(f"  execution  = {r.get('ExecutionTime')} s")
            if r.get("ErrorMessage"):
                print(f"  error      = {r['ErrorMessage']}")


if __name__ == "__main__":
    try:
        main()
    except NoCredentialsError:
        sys.exit("No AWS credentials found. Configure the AWS Toolkit in PyCharm, or run: aws configure")
    except ClientError as e:
        sys.exit(f"AWS error: {e.response['Error']['Code']} - {e.response['Error']['Message']}")
