"""Local operations API. Explicit emulator endpoint; no real AWS calls."""
import json
import uuid
import time
from threading import Lock
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlsplit
from scripts.local.setup import client
from scripts.local.diagnostics import diagnostic, inspect_order, action

WRITE_LOCK = Lock()
BUCKET = "banking-orders-raw"
def submit(failure=False, color="mixed", invalid=False, duplicate=False):
    trace = uuid.uuid4().hex
    order = {"reference": trace, "traceId": trace, "amount": "150.00", "createdAt": time.time(), "simulateFailure": failure}
    order.update(color=("blue" if int(trace[-1],16)%2==0 else "purple") if color=="mixed" else color, customerName="Synthetic Customer", email="test@example.invalid", customerId="TEST-"+trace[:8])
    raw = b'{"broken":' if invalid else json.dumps(order).encode()
    client("s3").put_object(Bucket=BUCKET, Key=f"raw/{trace}.json", Body=raw, ContentType="application/json")
    sns = client("sns")
    sns.publish(TopicArn="arn:aws:sns:us-east-1:000000000000:banking-ingestion", Message=json.dumps({"reference":trace,"traceId":trace,"fileVersion":2,"simulateFailure":failure}))
    if duplicate:
        sns.publish(TopicArn="arn:aws:sns:us-east-1:000000000000:banking-ingestion", Message=json.dumps({"reference":trace,"traceId":trace,"fileVersion":2,"simulateFailure":failure}))
    print(json.dumps({"event":"order.accepted","traceId":trace,"timestamp":time.time()}), flush=True)
    return trace

def metrics():
    sqs = client("sqs")
    queues = {}
    for name in ("banking-transactions","banking-dlq"):
        url = sqs.get_queue_url(QueueName=name)["QueueUrl"]
        queues[name] = sqs.get_queue_attributes(QueueUrl=url, AttributeNames=["ApproximateNumberOfMessages","ApproximateNumberOfMessagesNotVisible"])["Attributes"]
    db = client("dynamodb")
    count = 0
    for page in db.get_paginator("scan").paginate(TableName="banking-transactions", Select="COUNT"):
        count += page["Count"]
    colors = {}
    for color in ("blue","purple"):
        colors[color] = sum(p["Count"] for p in db.get_paginator("scan").paginate(TableName="banking-"+color, Select="COUNT"))
    def objects(prefix):
        return sum(p.get("KeyCount",0) for p in client("s3").get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=prefix))
    return {"queues":queues,"completed":count+sum(colors.values()),"files":objects("orders/")+objects("raw/"),"colors":colors,"quarantine":objects("quarantine/"),"processed":objects("processed/")}

def security_checks():
    checks = []
    def check(name, fn):
        try:
            ok, evidence = fn()
            checks.append(dict(name=name, status="pass" if ok else "fail", evidence=evidence))
        except Exception as exc:
            checks.append(dict(name=name, status="unknown", evidence=type(exc).__name__))
    def public():
        d = client("s3").get_public_access_block(Bucket=BUCKET)["PublicAccessBlockConfiguration"]
        return all(d.get(k) is True for k in ("BlockPublicAcls","IgnorePublicAcls","BlockPublicPolicy","RestrictPublicBuckets")), d
    def encryption():
        d = client("s3").get_bucket_encryption(Bucket=BUCKET)["ServerSideEncryptionConfiguration"]
        return any(r.get("ApplyServerSideEncryptionByDefault", {}).get("SSEAlgorithm") in ("AES256","aws:kms") for r in d["Rules"]), d
    def attrs(name):
        sqs = client("sqs")
        return sqs.get_queue_attributes(QueueUrl=sqs.get_queue_url(QueueName=name)["QueueUrl"], AttributeNames=["All"])["Attributes"]
    def sse(name):
        d = attrs(name)
        return d.get("SqsManagedSseEnabled") == "true" or bool(d.get("KmsMasterKeyId")), {k:d[k] for k in ("SqsManagedSseEnabled","KmsMasterKeyId") if k in d}
    def policy():
        d = attrs("banking-transactions")
        p = json.loads(d.get("Policy","{}"))
        expected = "arn:aws:sns:us-east-1:000000000000:banking-ingestion"
        ok = any(s.get("Effect")=="Allow" and s.get("Principal")=={"Service":"sns.amazonaws.com"} and s.get("Action")=="sqs:SendMessage" and s.get("Resource")==d["QueueArn"] and s.get("Condition",{}).get("ArnEquals",{}).get("aws:SourceArn")==expected for s in p.get("Statement",[]))
        return ok, p
    def redrive():
        d = json.loads(attrs("banking-transactions").get("RedrivePolicy","{}"))
        return d.get("deadLetterTargetArn")==attrs("banking-dlq")["QueueArn"] and int(d.get("maxReceiveCount",0))==3, d
    check("S3 Public Access", public)
    check("S3 Encryption", encryption)
    check("SQS Encryption", lambda: sse("banking-transactions"))
    check("DLQ Encryption", lambda: sse("banking-dlq"))
    check("SNS SourceArn", policy)
    check("DLQ Redrive", redrive)
    checks.append(dict(name="IAM Enforcement",status="unknown",evidence="AWS real não validada"))
    return {"checks":checks,"scope":"LocalStack configuration only","checkedAt":time.time()}

class Handler(BaseHTTPRequestHandler):
    def reply(self, data, status=200):
        body = json.dumps(data, default=str).encode()
        self.send_response(status)
        self.send_header("Content-Type","application/json")
        self.send_header("Content-Length",str(len(body)))
        self.end_headers()
        self.wfile.write(body)
    def do_GET(self):
        try:
            if urlsplit(self.path).path in ("/", "/scaling", "/operations"):
                body = Path("frontend/index.html" if urlsplit(self.path).path == "/operations" else "frontend/scaling.html").read_bytes()
                self.send_response(200)
                self.send_header("Content-Type","text/html; charset=utf-8")
                self.send_header("Content-Length",str(len(body)))
                self.end_headers()
                self.wfile.write(body)
            elif urlsplit(self.path).path == "/consumer":
                from scripts.local.container_status import status
                self.reply(status())
            elif urlsplit(self.path).path == "/workflow":
                config = client("lambda").get_function_configuration(FunctionName="banking-consumer")
                arn = config.get("Environment",{}).get("Variables",{}).get("WORKFLOW_ARN")
                self.reply({"enabled":bool(arn),"arn":arn,"type":client("stepfunctions").describe_state_machine(stateMachineArn=arn)["type"] if arn else None})
            elif urlsplit(self.path).path == "/security":
                self.reply(security_checks())
            elif urlsplit(self.path).path == "/metrics":
                self.reply(metrics())
            elif urlsplit(self.path).path == "/live":
                from scripts.local.live import snapshot
                self.reply(snapshot())
            elif urlsplit(self.path).path == "/diagnostics":
                self.reply(diagnostic())
            elif urlsplit(self.path).path.startswith("/trace/"):
                self.reply(inspect_order(urlsplit(self.path).path.split("/")[-1]))
            else:
                self.reply({"error":"not found"},404)
        except Exception as exc:
            self.reply({"error":str(exc)},500)
    def do_POST(self):
        if urlsplit(self.path).path not in ("/orders","/actions"):
            return self.reply({"error":"not found"},404)
        try:
            length = int(self.headers.get("Content-Length","0"))
            if not 0 < length <= 4096:
                raise ValueError("invalid body length")
            data = json.loads(self.rfile.read(length))
            if urlsplit(self.path).path == "/actions":
                if self.headers.get("Content-Type") != "application/json":
                    return self.reply({"error":"JSON required"},415)
                with WRITE_LOCK:
                    if data.get('action') == 'consumer':
                        from scripts.local.container_status import switch
                        return self.reply(switch(data.get('mode')))
                    return self.reply(action(data))
            count = int(data["count"])
            if not 1 <= count <= 1000:
                raise ValueError("count must be 1..1000")
            with WRITE_LOCK:
                with ThreadPoolExecutor(max_workers=8) as pool:
                    traces = list(pool.map(lambda _:submit(data.get("simulateFailure") is True, data.get("color","mixed"), data.get("invalid") is True, data.get("duplicate") is True), range(count)))
            self.reply({"accepted":len(traces),"sampleTraceIds":traces[:5],"traceIds":traces},202)
        except Exception as exc:
            self.reply({"error":str(exc)},500)

if __name__ == "__main__":
    s3 = client("s3")
    if BUCKET not in [b["Name"] for b in s3.list_buckets()["Buckets"]]:
        s3.create_bucket(Bucket=BUCKET)
    print("Operations Center: http://127.0.0.1:18081",flush=True)
    ThreadingHTTPServer(("127.0.0.1",18081),Handler).serve_forever()
