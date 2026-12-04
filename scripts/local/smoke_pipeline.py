"""Run after setup and operations startup. Creates three synthetic orders."""
import json
import time
from urllib.request import Request, urlopen
from scripts.local.setup import client

def main():
    cases = [("blue",False),("purple",False),("blue",True)]
    traces = []
    for color, invalid in cases:
        req = Request("http://127.0.0.1:18081/orders", data=json.dumps({"count":1,"color":color,"invalid":invalid}).encode(), headers={"Content-Type":"application/json"})
        with urlopen(req,timeout=30) as response:
            traces.append(json.load(response)["traceIds"][0])
    db,s3 = client("dynamodb"),client("s3")
    deadline=time.monotonic()+120
    while time.monotonic()<deadline:
        records=[db.get_item(TableName="banking-"+color,Key={"reference":{"S":trace}},ConsistentRead=True).get("Item") for (color,_),trace in zip(cases[:2],traces[:2])]
        quarantine=s3.list_objects_v2(Bucket="banking-orders-raw",Prefix="quarantine/"+traces[2]+".json").get("KeyCount",0)
        if all(records) and quarantine:
            for record in records:
                assert not {"customerName","customerId","email"}.intersection(record)
            for trace in traces[:2]:
                clean=json.loads(s3.get_object(Bucket="banking-orders-raw",Key="processed/"+trace+".json")["Body"].read())
                assert not {"customerName","customerId","email"}.intersection(clean)
            print("PASS: SNS/SQS, blue and purple routing, privacy, quarantine",traces)
            return
        time.sleep(2)
    raise RuntimeError("Pipeline did not complete within 120 seconds: "+str(traces))

if __name__=="__main__":
    main()
