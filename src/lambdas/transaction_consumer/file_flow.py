import json
import re
from pipeline import transform

def process_file(message, s3, db, stage):
    trace = message["traceId"]
    if not re.fullmatch(r"[a-f0-9]{32}", trace):
        raise ValueError("invalid trace")
    bucket = "banking-orders-raw"
    raw = s3.get_object(Bucket=bucket, Key=f"raw/{trace}.json")["Body"].read()
    stage("validation.started")
    try:
        clean = transform(raw)
        if clean["reference"] != trace:
            raise ValueError("REFERENCE_MISMATCH")
    except (ValueError, UnicodeError, RecursionError):
        s3.put_object(Bucket=bucket, Key=f"quarantine/{trace}.json", Body=raw)
        stage("order.quarantined")
        return
    stage("validation.completed")
    if message.get("simulateFailure"):
        raise RuntimeError("synthetic failure")
    stage("privacy.completed")
    stage("enrichment.started")
    clean["traceId"] = trace
    stage("enrichment.completed")
    stage("routing." + clean["color"])
    s3.put_object(Bucket=bucket, Key=f"processed/{trace}.json", Body=json.dumps(clean).encode(), ContentType="application/json")
    stage("persistence.started")
    table = db.Table("banking-" + clean["color"])
    try:
        table.put_item(Item=clean, ConditionExpression="attribute_not_exists(#ref)", ExpressionAttributeNames={"#ref":"reference"})
    except table.meta.client.exceptions.ConditionalCheckFailedException:
        stage("order.duplicate")
        return
    stage("order.completed")
