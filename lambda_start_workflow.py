"""Lambda starter: S3 ObjectCreated (raw/ only) -> Glue workflow 'airlines'.

EventBridge rule (default bus) matches:
  source        = aws.s3
  detail-type   = Object Created
  bucket        = p15-airline-team-6010
  object key    = prefix raw/

This Lambda receives that event and starts the Glue workflow, whose graph is
airlines_start -> airline_bronze -> ANY -> airline_silver -> ANY -> airline_gold.
The raw/ guard in code is a second safety net so writes into processed/ by the
jobs themselves can never retrigger the workflow in a loop.
"""
import json

import boto3

glue = boto3.client("glue", region_name="ap-southeast-2")
WORKFLOW_NAME = "airlines"


def lambda_handler(event, context):
    detail = event.get("detail", {}) if isinstance(event, dict) else {}
    key = detail.get("object", {}).get("key", "")
    if key and not key.startswith("raw/"):
        return {"statusCode": 200, "body": f"ignored non-raw upload: {key}"}

    resp = glue.start_workflow_run(Name=WORKFLOW_NAME)
    run_id = resp.get("WorkflowRunId", "")
    print(f"Started workflow {WORKFLOW_NAME} run {run_id} for key {key}")
    return {"statusCode": 200, "body": json.dumps({"WorkflowRunId": run_id})}
