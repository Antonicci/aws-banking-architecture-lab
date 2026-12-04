import json
import time
from scripts.local.setup import client

def snapshot():
    s3 = client("s3")
    objects = []
    for prefix in ("orders/","raw/"):
        for page in s3.get_paginator("list_objects_v2").paginate(Bucket="banking-orders-raw", Prefix=prefix):
            objects.extend(page.get("Contents", []))
    objects.sort(key=lambda o:o["LastModified"], reverse=True)
    orders = {o["Key"].split("/")[-1].removesuffix(".json"):{"state":"unknown"} for o in objects[:60]}
    timeline = []
    batches = {}
    logs = client("logs")
    for group in ("/aws/lambda/banking-consumer", "/aws/lambda/banking-workflow-worker"):
        try:
            for page in logs.get_paginator("filter_log_events").paginate(logGroupName=group,startTime=int((time.time()-3600)*1000)):
                for event in page.get("events",[]):
                    try:
                        d=json.loads(event["message"])
                    except (ValueError,TypeError):
                        continue
                    if not isinstance(d, dict):
                        continue
                    if d.get("event") in ("batch.started","batch.finished") and d.get("invocationId"):
                        batch=batches.setdefault(d["invocationId"],{"id":d["invocationId"],"size":d["size"],"traceIds":d["traceIds"]})
                        batch["start" if d["event"]=="batch.started" else "end"]=d["atMs"]
                    key=d.get("traceId")
                    if key not in orders:
                        continue
                    timeline.append({"timestamp":event["timestamp"], **d})
                    state={"consumer.received":"run","retry.started":"retry","validation.completed":"run","persistence.started":"run","validation.started":"run","order.quarantined":"quarantine","order.failed":"error","order.completed":"ok","order.duplicate":"ok"}.get(d.get("event"))
                    if state and event["timestamp"]>=orders[key].get("timestamp",0):
                        orders[key]={"state":state,"timestamp":event["timestamp"],"attempt":d.get("attempt")}
        except logs.exceptions.ResourceNotFoundException:
            pass
    from scripts.local.container_status import events
    for d in events():
        if d["traceId"] in orders:
            timeline.append(d)
    db=client("dynamodb")
    keys=list(orders)
    if keys:
        for table in ("banking-transactions","banking-blue","banking-purple"):
            pending={table:{"Keys":[{"reference":{"S":k}} for k in keys],"ConsistentRead":True}}
            for _ in range(3):
                result=db.batch_get_item(RequestItems=pending)
                for item in result.get("Responses",{}).get(table,[]):
                    orders[item["reference"]["S"]].update(state="ok",color=item.get("color",{}).get("S"),table=table)
                pending=result.get("UnprocessedKeys",{})
                if not pending: break
                time.sleep(0.05)
        for page in s3.get_paginator("list_objects_v2").paginate(Bucket="banking-orders-raw",Prefix="quarantine/"):
            for obj in page.get("Contents",[]):
                key=obj["Key"].split("/")[-1].removesuffix(".json")
                if key in orders: orders[key]["state"]="quarantine"
    from scripts.local.operations import metrics
    mappings=client("lambda").list_event_source_mappings(FunctionName="banking-consumer")["EventSourceMappings"]
    mapping=mappings[0] if mappings else {}
    return {"scaling":{"batchSize":mapping.get("BatchSize"),"maximumConcurrency":mapping.get("ScalingConfig",{}).get("MaximumConcurrency"),"batches":sorted((v for v in batches.values() if "start" in v),key=lambda v:v["start"])[-120:]},"orders":[{"id":k,**v} for k,v in orders.items()],"metrics":metrics(),"events":sorted(timeline,key=lambda e:e["timestamp"])[-300:],"note":"Unknown means file exists but individual queue membership is not observed. Error is last logged failure, not proof of DLQ membership."}
