"""
GLUE JOB 0 - RAW -> BRONZE  (first of the three Sri-pattern jobs)
=================================================================
bronze: copy raw/ objects verbatim to bronze/ (no cleaning, no transform).
This keeps the exact file layout (airports/airports.json, airlines/airlines.csv,
aircraft_csv/aircraft.csv, schedules/schedules.csv, flight_events/flight_events.csv,
manifests/manifests.jsonl) so the Silver job (glue_job_1) can read from
bronze/ with the same paths it used for raw/.

Job arguments:
  --JOB_NAME     (auto)
  --input_base   s3://<BUCKET>/raw
  --output_base  s3://<BUCKET>/bronze
"""
import sys

import boto3
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext

args = getResolvedOptions(sys.argv, ["JOB_NAME", "input_base", "output_base"])
SRC_BUCKET = args["input_base"].split("/")[2]
SRC_PREFIX = args["input_base"].split("/", 3)[3].strip("/") + "/"
DST_BUCKET = args["output_base"].split("/")[2]
DST_PREFIX = args["output_base"].split("/", 3)[3].strip("/") + "/"

sc = SparkContext()
glueContext = GlueContext(sc)
job = Job(glueContext)
job.init(args["JOB_NAME"], args)

s3 = boto3.client("s3")
copied = 0
paginator = s3.get_paginator("list_objects_v2")
for page in paginator.paginate(Bucket=SRC_BUCKET, Prefix=SRC_PREFIX):
    for obj in page.get("Contents", []):
        key = obj["Key"]
        if key.endswith("/"):
            continue
        dst_key = DST_PREFIX + key[len(SRC_PREFIX):]
        s3.copy_object(
            CopySource={"Bucket": SRC_BUCKET, "Key": key},
            Bucket=DST_BUCKET,
            Key=dst_key,
        )
        print(f"copied s3://{SRC_BUCKET}/{key} -> s3://{DST_BUCKET}/{dst_key}")
        copied += 1

job.commit()
print(f"BRONZE job complete. {copied} objects copied to s3://{DST_BUCKET}/{DST_PREFIX}")
