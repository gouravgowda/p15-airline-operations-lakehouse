"""Create the two Glue ETL jobs via the classic Glue API (boto3).

Why this file exists: the new Glue Studio (dagless) editor refuses to save
jobs in this account -- "createJob: AccessDeniedException: Account ...
is denied access" from gluestudio-service. The classic Glue API
(glue:CreateJob) is a different door and works with the student's IAM user.
The script itself is identical -- only the way the empty job shell is created
differs. Uploading the .py to the bucket's scripts/ prefix first is exactly
what the classic console does behind the scenes.

Run from the project folder:
  py -3.10 create_glue_jobs.py --bucket p15-airline-lakehouse-gourav --job 1
  py -3.10 create_glue_jobs.py --bucket p15-airline-lakehouse-gourav --job 2
  py -3.10 create_glue_jobs.py --bucket p15-airline-lakehouse-gourav --job both

Then start a run with upload_to_s3.py --job 1 / --job 2 (that script already
passes --input_base / --output_base / --aircraft_csv).
"""
import argparse
import sys
from pathlib import Path

try:
    import boto3
    from botocore.exceptions import ClientError, NoCredentialsError
except ImportError:
    sys.exit("boto3 not installed. Run: py -3.10 -m pip install boto3")

REGION = "ap-southeast-2"
ROLE_NAME = "AWSGluePowerUserRoleGG"   # exact role name created in Step 2B

JOBS = {
    "1": {
        "name": "airline-etl-bronze-to-silver",
        "script": "glue_job_1_bronze_to_silver.py",
        "args": {
            "--input_base": "s3://{bucket}/raw",
            "--output_base": "s3://{bucket}/processed/silver",
            "--aircraft_csv": "s3://{bucket}/raw/aircraft_csv/aircraft.csv",
        },
    },
    "2": {
        "name": "airline-etl-silver-to-gold",
        "script": "glue_job_2_silver_to_gold.py",
        "args": {
            "--input_base": "s3://{bucket}/processed/silver",
            "--output_base": "s3://{bucket}/processed/gold",
        },
    },
}


def create_one(session, bucket, number):
    cfg = JOBS[number]
    here = Path(__file__).resolve().parent
    local_script = here / "aws" / cfg["script"]
    if not local_script.exists():
        sys.exit(f"Missing {local_script}")

    account = session.client("sts").get_caller_identity()["Account"]
    role_arn = f"arn:aws:iam::{account}:role/{ROLE_NAME}"
    s3_key = f"scripts/{cfg['script']}"
    script_location = f"s3://{bucket}/{s3_key}"

    print(f"[{number}] Upload script -> {script_location}")
    session.client("s3").upload_file(str(local_script), bucket, s3_key)

    glue = session.client("glue")
    default_args = {k: v.format(bucket=bucket) for k, v in cfg["args"].items()}
    default_args["--job-language"] = "python"

    try:
        resp = glue.create_job(
            Name=cfg["name"],
            Role=role_arn,
            Command={
                "Name": "glueetl",
                "ScriptLocation": script_location,
                "PythonVersion": "3",
            },
            DefaultArguments=default_args,
            NumberOfWorkers=5,
            WorkerType="G.1X",
            GlueVersion="4.0",
            Timeout=60,
            MaxRetries=0,
            Description="P15 Airline Operations Lakehouse",
        )
        print(f"[{number}] Created job '{cfg['name']}'  -> {resp['Name']}")
    except ClientError as e:
        code = e.response["Error"]["Code"]
        if code == "AlreadyExistsException":
            print(f"[{number}] Job '{cfg['name']}' already exists -- reusing it.")
        else:
            raise
    print(f"[{number}] Role used: {role_arn}")
    print(f"[{number}] Default arguments: {default_args}")


def main():
    ap = argparse.ArgumentParser(description="Create P15 Glue jobs via classic Glue API")
    ap.add_argument("--bucket", required=True, help="your S3 bucket name")
    ap.add_argument("--region", default=REGION)
    ap.add_argument("--job", choices=["1", "2", "both"], default="both")
    args = ap.parse_args()

    session = boto3.Session(region_name=args.region)
    try:
        identity = session.client("sts").get_caller_identity()
    except NoCredentialsError:
        sys.exit("No credentials found. Run: py -3.10 -m awscli configure")
    print(f"Connected as {identity['Arn']}  region={args.region}\n")

    numbers = ["1", "2"] if args.job == "both" else [args.job]
    for n in numbers:
        create_one(session, args.bucket, n)
        print()

    print("Jobs ready. Start Job 1:")
    print(f"  py -3.10 upload_to_s3.py --bucket {args.bucket} --job 1")
    print("Wait for SUCCEEDED in Glue console, then:")
    print(f"  py -3.10 upload_to_s3.py --bucket {args.bucket} --job 2")


if __name__ == "__main__":
    main()
