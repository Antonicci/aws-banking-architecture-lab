import os
import json
import signal
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import boto3
from botocore.config import Config
from handler import handle_batch

stop = threading.Event()
ready = threading.Event()
class Health(BaseHTTPRequestHandler):
    def do_GET(self):
        ok = self.path == "/health" and ready.is_set() and not stop.is_set()
        self.send_response(200 if ok else 503)
        self.end_headers()
        self.wfile.write(b"ok" if ok else b"unavailable")

def main():
    endpoint = os.getenv("AWS_ENDPOINT_URL")
    sqs = boto3.client("sqs", endpoint_url=endpoint, config=Config(inject_host_prefix=False, read_timeout=30))
    table = boto3.resource("dynamodb", endpoint_url=endpoint).Table(os.getenv("TABLE_NAME","banking-transactions"))
    queue = sqs.get_queue_url(QueueName="banking-transactions")["QueueUrl"]
    for sig in (signal.SIGTERM, signal.SIGINT):
        signal.signal(sig, lambda *_: stop.set())
    server = ThreadingHTTPServer(("0.0.0.0",8080),Health)
    threading.Thread(target=server.serve_forever,daemon=True).start()
    ready.set()
    try:
        while not stop.is_set():
            try:
                messages = sqs.receive_message(QueueUrl=queue, MaxNumberOfMessages=1, WaitTimeSeconds=10, MessageSystemAttributeNames=["ApproximateReceiveCount"]).get("Messages",[])
                ready.set()
                for m in messages:
                    record = {"body":m["Body"],"messageId":m["MessageId"],"receiptHandle":m["ReceiptHandle"],"attributes":m.get("Attributes",{})}
                    result = handle_batch({"Records":[record]},table)
                    if not result["batchItemFailures"]:
                        sqs.delete_message(QueueUrl=queue,ReceiptHandle=m["ReceiptHandle"])
            except Exception as exc:
                ready.clear()
                print(json.dumps({"event":"worker.error","error":type(exc).__name__}),flush=True)
                stop.wait(2)
    finally:
        ready.clear()
        server.shutdown()
        server.server_close()

if __name__ == "__main__":
    main()
