"""Send ONE simulated Glue Job State Change (FAILED) event to EventBridge.

Why simulated: this sandbox account denies glue:CreateJob at the account
level ("Account ... is denied access"), so no real Glue job can run and fail.
This script puts a single test event with source=aws.glue onto the bus,
which is exactly the event shape the real Glue service emits on a FAILED run.
The rule -> Input Transformer -> SNS -> Gmail chain under test is identical.
The run id is clearly marked simulated so nobody mistakes it for a real run.

Run from the project folder:
  py -3.10 send_test_event.py
"""
import json
import sys

try:
    import boto3
    from botocore.exceptions import ClientError, NoCredentialsError
except ImportError:
    sys.exit("boto3 not installed. Run: py -3.10 -m pip install boto3")

REGION = "ap-southeast-2"


def main():
    session = boto3.Session(region_name=REGION)
    events = session.client("events")
    detail = {
        "jobName": "airline-etl-bronze-to-silver",
        "jobRunId": "jr_simulated_001",
        "state": "FAILED",
        "stateChangeTime": "2026-12-11T15:58:00Z",
    }
    entry = {
        "Source": "aws.glue",
        "DetailType": "Glue Job State Change",
        "Detail": json.dumps(detail),
        "EventBusName": "default",
    }
    try:
        resp = events.put_events(Entries=[entry])
    except ClientError as e:
        sys.exit(f"PutEvents API error: {e.response['Error']['Code']} - "
                 f"{e.response['Error']['Message']}")

    failed = resp.get("FailedEntryCount", 0)
    result = resp.get("Entries", [{}])[0]
    if failed or "ErrorCode" in result:
        print("Event REJECTED by EventBridge:")
        print(f"  ErrorCode : {result.get('ErrorCode')}")
        print(f"  ErrorMessage: {result.get('ErrorMessage')}")
        print("\nExpected reason: the default bus accepts events only from AWS")
        print("services; custom PutEvents entries are rejected there. Next step")
        print("would be a custom bus + identical rule (see README sandbox note).")
        sys.exit(1)

    print(f"Event accepted. EventId: {result.get('EventId')}")
    print("Rule airline-glue-job-failed should now fire -> SNS -> Gmail.")
    print("Check Gmail in 1-2 minutes for the P15 ALERT email.")


if __name__ == "__main__":
    main()
