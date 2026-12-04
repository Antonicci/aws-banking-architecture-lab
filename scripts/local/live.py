import json
import time
from scripts.local.setup import client

def snapshot():
    s3 = client("s3")
    objects = []
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket="banking-orders-raw", Prefix="orders/"):
        objects.extend(page.get("Contents", []))
    objects.sort(key=lambda o:o["LastModified"], reverse=True)
    orders = {o["Key"].split("/")[-1].removesuffix(".json"):{"state":"unknown"} for o in objects[:60]}
    timeline = []
    logs = client("logs")
    try:
        for page in logs.get_paginator("filter_log_events").paginate(logGroupName="/aws/lambda/banking-consumer",startTime=int((time.time()-3600)*1000)):
            for event in page.get("events",[]):
                try:
                    d=json.loads(event["message"])
                except (ValueError,TypeError):
                    continue
                if not isinstance(d, dict):
                    continue
                key=d.get("traceId")
                if key not in orders:
                    continue
                timeline.append({"timestamp":event["timestamp"], **d})
                state={"consumer.received":"run","retry.started":"retry","validation.completed":"run","persistence.started":"run","validation.started":"run","order.failed":"error","order.completed":"ok","order.duplicate":"ok"}.get(d.get("event"))
                if state and event["timestamp"]>=orders[key].get("timestamp",0):
                    orders[key]={"state":state,"timestamp":event["timestamp"],"attempt":d.get("attempt")}
    except logs.exceptions.ResourceNotFoundException:
        pass
    db=client("dynamodb")
    keys=list(orders)
    if keys:
        result=db.batch_get_item(RequestItems={"banking-transactions":{"Keys":[{"reference":{"S":k}} for k in keys],"ConsistentRead":True}})
        for item in result.get("Responses",{}).get("banking-transactions",[]):
            orders[item["reference"]["S"]]["state"]="ok"
    from scripts.local.operations import metrics
    return {"orders":[{"id":k,**v} for k,v in orders.items()],"metrics":metrics(),"events":sorted(timeline,key=lambda e:e["timestamp"])[-300:],"note":"Unknown means file exists but individual queue membership is not observed. Error is last logged failure, not proof of DLQ membership."}
