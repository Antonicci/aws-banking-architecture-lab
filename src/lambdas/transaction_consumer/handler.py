import json
import os
import re

def process(record, table):
    data = json.loads(record["body"])
    key = data["reference"]
    if not isinstance(key, str) or not re.fullmatch(r"[A-Za-z0-9_-]{1,64}", key):
        raise ValueError("invalid reference")
    if data.get("simulateFailure"):
        raise RuntimeError("synthetic failure")
    try:
        table.put_item(Item={"reference": key, "status": "COMPLETED"},
                       ConditionExpression="attribute_not_exists(reference)")
    except table.meta.client.exceptions.ConditionalCheckFailedException:
        pass

def handle_batch(event, table):
    failures = []
    for record in event["Records"]:
        try:
            process(record, table)
        except Exception as exc:
            print(json.dumps({"messageId": record["messageId"], "error": type(exc).__name__}))
            failures.append({"itemIdentifier": record["messageId"]})
    return {"batchItemFailures": failures}

def handler(event, context):
    import boto3
    table = boto3.resource("dynamodb", endpoint_url=os.environ.get("AWS_ENDPOINT_URL")).Table(os.environ["TABLE_NAME"])
    return handle_batch(event, table)
