"""Local operations API. Explicit emulator endpoint; no real AWS calls."""
import json
import uuid
import time
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlsplit
from scripts.local.setup import client

BUCKET = "banking-orders-raw"
def submit():
    trace = uuid.uuid4().hex
    order = {"reference": trace, "traceId": trace, "amount": "150.00", "createdAt": time.time()}
    client("s3").put_object(Bucket=BUCKET, Key=f"orders/{trace}.json", Body=json.dumps(order).encode(), ContentType="application/json")
    sqs = client("sqs")
    sqs.send_message(QueueUrl=sqs.get_queue_url(QueueName="banking-transactions")["QueueUrl"], MessageBody=json.dumps(order))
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
    files = sum(p.get("KeyCount",0) for p in client("s3").get_paginator("list_objects_v2").paginate(Bucket=BUCKET))
    return {"queues":queues,"completed":count,"files":files}

class Handler(BaseHTTPRequestHandler):
    def reply(self, data, status=200):
        body = json.dumps(data).encode()
        self.send_response(status)
        self.send_header("Content-Type","application/json")
        self.send_header("Content-Length",str(len(body)))
        self.end_headers()
        self.wfile.write(body)
    def do_GET(self):
        try:
            if urlsplit(self.path).path == "/":
                body = Path("frontend/index.html").read_bytes()
                self.send_response(200)
                self.send_header("Content-Type","text/html; charset=utf-8")
                self.send_header("Content-Length",str(len(body)))
                self.end_headers()
                self.wfile.write(body)
            elif urlsplit(self.path).path == "/metrics":
                self.reply(metrics())
            else:
                self.reply({"error":"not found"},404)
        except Exception as exc:
            self.reply({"error":str(exc)},500)
    def do_POST(self):
        if urlsplit(self.path).path != "/orders":
            return self.reply({"error":"not found"},404)
        try:
            length = int(self.headers.get("Content-Length","0"))
            if not 0 < length <= 4096:
                raise ValueError("invalid body length")
            count = int(json.loads(self.rfile.read(length))["count"])
            if not 1 <= count <= 1000:
                raise ValueError("count must be 1..1000")
            with ThreadPoolExecutor(max_workers=8) as pool:
                traces = list(pool.map(lambda _:submit(), range(count)))
            self.reply({"accepted":len(traces),"sampleTraceIds":traces[:5]},202)
        except Exception as exc:
            self.reply({"error":str(exc)},500)

if __name__ == "__main__":
    s3 = client("s3")
    if BUCKET not in [b["Name"] for b in s3.list_buckets()["Buckets"]]:
        s3.create_bucket(Bucket=BUCKET)
    print("Operations Center: http://127.0.0.1:18081",flush=True)
    ThreadingHTTPServer(("127.0.0.1",18081),Handler).serve_forever()
