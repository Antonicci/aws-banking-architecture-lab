import json
import os
import re
from pipeline import transform

def handler(event, context):
    import boto3
    endpoint = os.environ.get("AWS_ENDPOINT_URL")
    s3 = boto3.client("s3", endpoint_url=endpoint)
    db = boto3.resource("dynamodb", endpoint_url=endpoint)
    op, data = event["operation"], event["data"]
    trace = data["traceId"]
    if not re.fullmatch(r"[a-f0-9]{32}", trace):
        raise ValueError("invalid trace")
    bucket = "banking-orders-raw"
    def log(name):
        print(json.dumps({"event": name, "traceId": trace}), flush=True)
    if op == "validate":
        log("validation.started")
        raw = s3.get_object(Bucket=bucket, Key=f"raw/{trace}.json")["Body"].read()
        try:
            clean = transform(raw)
            if clean["reference"] != trace:
                raise ValueError("REFERENCE_MISMATCH")
        except (ValueError, UnicodeError, RecursionError):
            return {"traceId": trace, "valid": False}
        log("validation.completed")
        return {**clean, "traceId": trace, "valid": True, "simulateFailure": bool(data.get("simulateFailure"))}
    if op == "quarantine":
        s3.copy_object(Bucket=bucket, Key=f"quarantine/{trace}.json", CopySource={"Bucket": bucket, "Key": f"raw/{trace}.json"})
        log("order.quarantined")
        return {"traceId": trace, "status": "QUARANTINED"}
    if op == "protect":
        if data.get("simulateFailure"):
            raise RuntimeError("synthetic failure")
        data = {k: data[k] for k in ("reference", "color", "amount", "currency", "status", "traceId")}
        log("privacy.completed")
    elif op == "enrich":
        log("enrichment.started")
        log("enrichment.completed")
    elif op == "archive":
        s3.put_object(Bucket=bucket, Key=f"processed/{trace}.json", Body=json.dumps(data).encode(), ContentType="application/json")
    elif op in ("persist_blue", "persist_purple"):
        color = op.removeprefix("persist_")
        if data["color"] != color:
            raise ValueError("routing mismatch")
        log("routing." + color)
        log("persistence.started")
        table = db.Table("banking-" + color)
        try:
            table.put_item(Item=data, ConditionExpression="attribute_not_exists(#ref)", ExpressionAttributeNames={"#ref": "reference"})
        except table.meta.client.exceptions.ConditionalCheckFailedException:
            log("order.duplicate")
            return data
        log("order.completed")
    else:
        raise ValueError("unknown operation")
    return data
