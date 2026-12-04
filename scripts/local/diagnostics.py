import json
import re
import time
from scripts.local.setup import client

NAME = "banking-consumer"
def mappings():
    return client("lambda").list_event_source_mappings(FunctionName=NAME)["EventSourceMappings"]

def diagnostic():
    result = {}
    def collect(name, fn):
        try:
            result[name] = fn()
        except Exception as exc:
            result[name] = {"error": str(exc)}
    collect("mappings", mappings)
    collect("function", lambda: {k:v for k,v in client("lambda").get_function_configuration(FunctionName=NAME).items() if k in ("State","LastUpdateStatus","LastUpdateStatusReason","CodeSha256","Timeout","MemorySize","Runtime")})
    def queues():
        sqs = client("sqs")
        return {name:sqs.get_queue_attributes(QueueUrl=sqs.get_queue_url(QueueName=name)["QueueUrl"],AttributeNames=["All"])["Attributes"] for name in ("banking-transactions","banking-dlq")}
    collect("queues", queues)
    collect("logs", recent_logs)
    return result

def recent_logs(trace=None):
    args = {"logGroupName":"/aws/lambda/"+NAME,"startTime":int((time.time()-3600)*1000),"limit":100}
    if trace:
        args["filterPattern"] = '"' + trace + '"'
    try:
        return client("logs").filter_log_events(**args).get("events",[])
    except client("logs").exceptions.ResourceNotFoundException:
        return []

def inspect_order(trace):
    if not re.fullmatch(r"[A-Za-z0-9_-]{1,64}",trace):
        raise ValueError("Invalid trace ID")
    result = {"traceId":trace,"logs":recent_logs(trace)}
    result["files"] = {}
    s3=client("s3")
    for prefix in ("orders","raw","processed","quarantine"):
        try:
            raw=s3.get_object(Bucket="banking-orders-raw",Key=prefix+"/"+trace+".json")["Body"].read().decode("utf-8",errors="replace")
            try: result["files"][prefix]=json.loads(raw)
            except ValueError: result["files"][prefix]={"invalidJson":raw}
        except s3.exceptions.NoSuchKey: pass
    result["file"]=result["files"].get("raw",result["files"].get("orders"))
    result["records"]={}
    for table in ("banking-transactions","banking-blue","banking-purple","banking-idempotency"):
        item=client("dynamodb").get_item(TableName=table,Key={"reference":{"S":trace}},ConsistentRead=True).get("Item")
        if item: result["records"][table]=item
    result["idempotency"]=result["records"].pop("banking-idempotency",None)
    result["record"]=next(iter(result["records"].values()),None)
    return result

def action(data):
    kind = data["action"]
    if kind in ("pause","resume","concurrency"):
        ms = mappings()
        if len(ms)!=1:
            raise ValueError("Expected exactly one mapping")
        args = {"UUID":ms[0]["UUID"]}
        if kind=="concurrency":
            n = int(data["value"])
            if not 2<=n<=20:
                raise ValueError("Lab concurrency must be 2..20")
            args["ScalingConfig"]={"MaximumConcurrency":n}
        else:
            args["Enabled"]=kind=="resume"
        return client("lambda").update_event_source_mapping(**args)
    if kind=="reset":
        if data.get("confirm") != "RESET_LOCAL":
            raise ValueError("Explicit reset confirmation required")
        lam=client("lambda")
        ms=mappings()
        if len(ms)!=1:
            raise ValueError("Expected exactly one mapping")
        uid=ms[0]["UUID"]
        lam.update_event_source_mapping(UUID=uid,Enabled=False)
        deadline=time.monotonic()+45
        while lam.get_event_source_mapping(UUID=uid)["State"]!="Disabled":
            if time.monotonic()>deadline: raise RuntimeError("Consumer not disabled; no data deleted")
            time.sleep(1)
        time.sleep(12)
        sqs=client("sqs")
        for name in ("banking-transactions","banking-dlq"):
            sqs.purge_queue(QueueUrl=sqs.get_queue_url(QueueName=name)["QueueUrl"])
        s3=client("s3")
        bucket="banking-orders-raw"
        for prefix in ("orders/","raw/","processed/","quarantine/"):
            for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket,Prefix=prefix):
                keys=[{"Key":o["Key"]} for o in page.get("Contents",[])]
                if keys:
                    result=s3.delete_objects(Bucket=bucket,Delete={"Objects":keys})
                    if result.get("Errors"): raise RuntimeError(str(result["Errors"]))
        db=client("dynamodb")
        for table in ("banking-transactions","banking-blue","banking-purple","banking-idempotency"):
            for page in db.get_paginator("scan").paginate(TableName=table,ProjectionExpression="#r",ExpressionAttributeNames={"#r":"reference"}):
                for item in page["Items"]: db.delete_item(TableName=table,Key=item)
        return {"reset":True,"consumer":"paused","note":"Wait 60 seconds before resuming consumption or submitting new orders. Historical logs retained."}
    if kind=="redrive":
        sqs=client("sqs")
        source=sqs.get_queue_url(QueueName="banking-dlq")["QueueUrl"]
        target=sqs.get_queue_url(QueueName="banking-transactions")["QueueUrl"]
        moved=0
        for _ in range(10):
            messages=sqs.receive_message(QueueUrl=source,MaxNumberOfMessages=10,VisibilityTimeout=60).get("Messages",[])
            if not messages:
                break
            for msg in messages:
                sqs.send_message(QueueUrl=target,MessageBody=msg["Body"])
                sqs.delete_message(QueueUrl=source,ReceiptHandle=msg["ReceiptHandle"])
                moved+=1
        return {"moved":moved,"limit":100,"note":"Local manual replay; duplicates possible; no new S3 files."}
    raise ValueError("Unknown action")
