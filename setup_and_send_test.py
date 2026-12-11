"""End-to-end alert test: custom bus + identical rule + simulated FAILED event.

Why a custom bus: the default event bus only accepts events emitted by AWS
services. This sandbox account denies glue:CreateJob at the account level,
so no real Glue job can run and emit a FAILED event. This script therefore
1. creates a custom bus  p15-test-bus
2. puts the SAME rule pattern + Input Transformer on it (SNS topic target)
3. allows events.amazonaws.com to publish to the topic
4. sends ONE simulated Glue Job State Change FAILED event (marked simulated)

Everything downstream of the event -- pattern match, transformer, SNS,
confirmed Gmail subscription -- is the real production wiring.

Run:  py -3.10 setup_and_send_test.py
"""
import json
import sys

try:
    import boto3
    from botocore.exceptions import ClientError, NoCredentialsError
except ImportError:
    sys.exit("boto3 not installed. Run: py -3.10 -m pip install boto3")

REGION = "ap-southeast-2"
BUS = "p15-test-bus"
RULE = "airline-glue-job-failed-test"

PATTERN = {
    "source": ["com.p15.airline"],
    "detail-type": ["Glue Job State Change"],
    "detail": {"state": ["FAILED", "TIMEOUT", "STOPPED"]},
}
INPUT_PATHS = {
    "job": "$.detail.jobName",
    "state": "$.detail.state",
    "runid": "$.detail.jobRunId",
    "time": "$.detail.stateChangeTime",
}
TEMPLATE = (
    '"P15 ALERT - Glue job <job> is <state>. Job run: <runid>. '
    'Changed at (UTC): <time>. Next: AWS Console > Glue > Jobs > <job> > '
    'Runs tab > open the CloudWatch log for this run ID '
    '(region ap-southeast-2)."'
)


def allow_eventbridge_publish(sns, topic_arn):
    """Ensure the topic policy lets EventBridge publish (needed when the
    target is attached via API without an execution role)."""
    attrs = sns.get_topic_attributes(TopicArn=topic_arn).get("Attributes", {})
    raw = attrs.get("Policy")
    if raw:
        policy = json.loads(raw)
        statements = policy.get("Statement", [])
    else:
        policy = {"Version": "2012-10-17", "Statement": []}
        statements = policy["Statement"]
    for st in statements:
        principal = st.get("Principal", {})
        if principal.get("Service") == "events.amazonaws.com":
            print("Topic policy already allows events.amazonaws.com")
            return
    statements.append({
        "Sid": "AllowEventBridgePublishP15",
        "Effect": "Allow",
        "Principal": {"Service": "events.amazonaws.com"},
        "Action": "sns:Publish",
        "Resource": topic_arn,
    })
    sns.set_topic_attributes(
        TopicArn=topic_arn,
        AttributeName="Policy",
        AttributeValue=json.dumps(policy),
    )
    print("Topic policy updated: events.amazonaws.com may publish")


def main():
    session = boto3.Session(region_name=REGION)
    try:
        account = session.client("sts").get_caller_identity()["Account"]
    except NoCredentialsError:
        sys.exit("No credentials. Run: py -3.10 -m awscli configure")
    topic_arn = f"arn:aws:sns:{REGION}:{account}:airline-glue-alerts"
    events = session.client("events")
    sns = session.client("sns")

    # 1. custom bus ------------------------------------------------------------
    try:
        events.create_event_bus(Name=BUS)
        print(f"Created event bus: {BUS}")
    except ClientError as e:
        if e.response["Error"]["Code"] == "ResourceAlreadyExistsException":
            print(f"Event bus already exists: {BUS}")
        else:
            sys.exit(f"CreateEventBus failed: {e.response['Error']['Message']}")

    # 2. topic policy ----------------------------------------------------------
    allow_eventbridge_publish(sns, topic_arn)

    # 3. identical rule on the custom bus --------------------------------------
    events.put_rule(
        Name=RULE,
        EventBusName=BUS,
        EventPattern=json.dumps(PATTERN),
        State="ENABLED",
        Description="P15 sandbox test twin of airline-glue-job-failed (default bus)",
    )
    print(f"Rule ready on {BUS}: {RULE}")

    events.put_targets(
        Rule=RULE,
        EventBusName=BUS,
        Targets=[{
            "Id": "1",
            "Arn": topic_arn,
            "InputTransformer": {
                "InputPathsMap": INPUT_PATHS,
                "InputTemplate": TEMPLATE,
            },
        }],
    )
    print(f"Target attached: {topic_arn} with Input Transformer")

    # 4. simulated FAILED event --------------------------------------------------
    detail = {
        "jobName": "airline-etl-bronze-to-silver",
        "jobRunId": "jr_simulated_001",
        "state": "FAILED",
        "stateChangeTime": "2026-12-11T15:58:00Z",
    }
    resp = events.put_events(Entries=[{
        "Source": "com.p15.airline",
        "DetailType": "Glue Job State Change",
        "Detail": json.dumps(detail),
        "EventBusName": BUS,
    }])
    entry = resp.get("Entries", [{}])[0]
    if resp.get("FailedEntryCount", 0) or "ErrorCode" in entry:
        sys.exit(f"Event rejected: {entry.get('ErrorCode')} - "
                 f"{entry.get('ErrorMessage')}")

    print(f"Event accepted. EventId: {entry.get('EventId')}")
    print("Check Gmail in 1-2 minutes: subject/body should start with P15 ALERT.")


if __name__ == "__main__":
    main()
