"""Send synthetic messages and inspect backlog using local endpoints."""
import argparse
import json
import uuid
from scripts.local.setup import client

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--count", type=int, default=100)
    parser.add_argument("--failure", action="store_true")
    args = parser.parse_args()
    if not 1 <= args.count <= 10000:
        parser.error("count must be between 1 and 10000")
    sqs = client("sqs")
    url = sqs.get_queue_url(QueueName="banking-transactions")["QueueUrl"]
    prefix = uuid.uuid4().hex
    for start in range(0,args.count,10):
        entries = [{"Id":str(i),"MessageBody":json.dumps({"reference":f"{prefix}-{i}","simulateFailure":args.failure})}
                   for i in range(start,min(start+10,args.count))]
        result = sqs.send_message_batch(QueueUrl=url,Entries=entries)
        if result.get("Failed"):
            raise RuntimeError(result["Failed"])
    print(sqs.get_queue_attributes(QueueUrl=url,AttributeNames=["All"])["Attributes"])

if __name__ == "__main__":
    main()
