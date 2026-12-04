import json
import os
import re
import time
from decimal import Decimal, InvalidOperation

def enrich(data):
    amount = Decimal(str(data.get('amount', '150.00')))
    if not amount.is_finite() or amount <= 0 or amount > 1000000 or amount != amount.quantize(Decimal('0.01')):
        raise ValueError('invalid amount')
    return {'amount': str(amount.quantize(Decimal('0.01'))), 'currency': 'BRL', 'riskBand': 'REVIEW' if amount >= 10000 else 'STANDARD'}

def process(record, table):
    data = json.loads(record["body"])
    if data.get("fileVersion") != 2:
        return process_inner(record, table)
    import boto3
    import uuid
    trace = data["traceId"]
    if not re.fullmatch(r"[a-f0-9]{32}", trace):
        raise ValueError("invalid trace")
    guard = boto3.resource("dynamodb", endpoint_url=os.environ.get("AWS_ENDPOINT_URL")).Table("banking-idempotency")
    owner = uuid.uuid4().hex
    now = int(time.time())
    def log(event):
        print(json.dumps({"event":event,"traceId":trace,"attempt":int(record.get("attributes",{}).get("ApproximateReceiveCount","1"))}),flush=True)
    try:
        guard.put_item(Item={"reference":trace,"status":"IN_PROGRESS","owner":owner,"lockExpiresAt":now+300,"createdAt":now},ConditionExpression="attribute_not_exists(#r) OR #s = :failed OR (#s = :running AND lockExpiresAt <= :now)",ExpressionAttributeNames={"#r":"reference","#s":"status"},ExpressionAttributeValues={":failed":"FAILED",":running":"IN_PROGRESS",":now":now})
    except guard.meta.client.exceptions.ConditionalCheckFailedException:
        existing = guard.get_item(Key={"reference":trace},ConsistentRead=True).get("Item",{})
        if existing.get("status") == "COMPLETED":
            log("order.duplicate")
            return
        log("idempotency.busy")
        raise RuntimeError("idempotency reservation busy")
    log("idempotency.acquired")
    try:
        process_inner(record, table)
    except Exception:
        guard.update_item(Key={"reference":trace},UpdateExpression="SET #s = :failed",ConditionExpression="#o = :owner",ExpressionAttributeNames={"#s":"status","#o":"owner"},ExpressionAttributeValues={":failed":"FAILED",":owner":owner})
        raise
    guard.update_item(Key={"reference":trace},UpdateExpression="SET #s = :done, #ttl = :ttl",ConditionExpression="#o = :owner",ExpressionAttributeNames={"#s":"status","#o":"owner","#ttl":"ttl"},ExpressionAttributeValues={":done":"COMPLETED",":owner":owner,":ttl":int(time.time())+604800})
    log("idempotency.completed")

def process_inner(record, table):
    data = json.loads(record["body"])
    key = data["reference"]
    trace = data.get("traceId", key)
    started = time.monotonic()
    attempt = int(record.get("attributes", {}).get("ApproximateReceiveCount", "1"))
    def stage(event):
        print(json.dumps({"event":event,"traceId":trace,"attempt":attempt,"durationMs":round((time.monotonic()-started)*1000,2)}), flush=True)
    stage("consumer.received")
    if attempt > 1:
        stage("retry.started")
    if data.get("fileVersion") == 2:
        import boto3
        if os.environ.get("WORKFLOW_ARN"):
            stage("workflow.started")
            from botocore.config import Config
            endpoint = os.environ.get("AWS_ENDPOINT_URL")
            result = boto3.client("stepfunctions", endpoint_url=endpoint, config=Config(inject_host_prefix=not bool(endpoint))).start_sync_execution(stateMachineArn=os.environ["WORKFLOW_ARN"], input=json.dumps({"traceId":trace,"simulateFailure":bool(data.get("simulateFailure"))}))
            if result["status"] != "SUCCEEDED":
                raise RuntimeError("workflow failed")
            stage("workflow.completed")
            return
        from file_flow import process_file
        endpoint = os.environ.get("AWS_ENDPOINT_URL")
        return process_file(data, boto3.client("s3", endpoint_url=endpoint), boto3.resource("dynamodb", endpoint_url=endpoint), stage)
    print(json.dumps({"event":"validation.started","traceId":trace,"reference":key}), flush=True)
    if not isinstance(key, str) or not re.fullmatch(r"[A-Za-z0-9_-]{1,64}", key):
        raise ValueError("invalid reference")
    if data.get("simulateFailure"):
        raise RuntimeError("synthetic failure")
    stage("validation.completed")
    stage("enrichment.started")
    enriched = enrich(data)
    stage("enrichment.completed")
    stage("persistence.started")
    try:
        table.put_item(Item={"reference": key, "status": "COMPLETED", "traceId": trace, **enriched},
                       ConditionExpression="attribute_not_exists(#ref)",
                       ExpressionAttributeNames={"#ref": "reference"})
    except table.meta.client.exceptions.ConditionalCheckFailedException:
        print(json.dumps({"event":"order.duplicate","traceId":trace}), flush=True)
        return
    print(json.dumps({"event":"order.completed","traceId":trace,"durationMs":round((time.monotonic()-started)*1000,2)}), flush=True)

def handle_batch(event, table):
    failures = []
    for record in event["Records"]:
        try:
            process(record, table)
        except Exception as exc:
            try:
                data = json.loads(record["body"])
                trace = data.get("traceId", data.get("reference"))
            except Exception:
                trace = None
            print(json.dumps({"event":"order.failed","traceId":trace,"messageId":record["messageId"],"attempt":record.get("attributes",{}).get("ApproximateReceiveCount"),"error":type(exc).__name__,"errorDetail":"Processing failed; inspect restricted diagnostics"}), flush=True)
            if os.environ.get("WORKFLOW_ARN") and os.environ.get("AWS_ENDPOINT_URL"):
                try:
                    import boto3
                    sqs = boto3.client("sqs", endpoint_url=os.environ["AWS_ENDPOINT_URL"])
                    url = sqs.get_queue_url(QueueName="banking-transactions")["QueueUrl"]
                    sqs.change_message_visibility(QueueUrl=url, ReceiptHandle=record["receiptHandle"], VisibilityTimeout=5)
                    print(json.dumps({"event":"retry.waiting","traceId":trace,"attempt":record.get("attributes",{}).get("ApproximateReceiveCount")}),flush=True)
                except Exception:
                    pass
            failures.append({"itemIdentifier": record["messageId"]})
    return {"batchItemFailures": failures}

def handler(event, context):
    import boto3
    table = boto3.resource("dynamodb", endpoint_url=os.environ.get("AWS_ENDPOINT_URL")).Table(os.environ["TABLE_NAME"])
    request_id = context.aws_request_id
    traces = []
    for record in event["Records"]:
        try:
            data = json.loads(record["body"])
            traces.append(data.get("traceId", data.get("reference")))
        except (ValueError, TypeError):
            pass
    print(json.dumps({"event":"batch.started","invocationId":request_id,"traceIds":traces,"size":len(event["Records"]),"atMs":time.time()*1000}),flush=True)
    try:
        return handle_batch(event, table)
    finally:
        print(json.dumps({"event":"batch.finished","invocationId":request_id,"traceIds":traces,"size":len(event["Records"]),"atMs":time.time()*1000}),flush=True)
