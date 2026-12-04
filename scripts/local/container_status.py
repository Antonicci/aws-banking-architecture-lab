import subprocess
import shutil
import os
import json
from datetime import datetime
from scripts.local.setup import client

def docker(*args):
    exe = shutil.which("docker") or os.path.join(os.environ.get("ProgramFiles",r"C:\Program Files"),"Docker","Docker","resources","bin","docker.exe")
    p = subprocess.run([exe,*args],capture_output=True,text=True,encoding="utf-8",errors="replace",timeout=10,check=True)
    return p.stdout + ("\n"+p.stderr if args[0]=="logs" else "")

def status():
    mappings = client("lambda").list_event_source_mappings(FunctionName="banking-consumer")["EventSourceMappings"]
    states = [m["State"] for m in mappings]
    try:
        state = json.loads(docker("inspect","--format","{{json .State}}","banking-worker"))
        running = state["Running"]
        health = state.get("Health",{}).get("Status","unknown")
    except (OSError, subprocess.SubprocessError, ValueError):
        running, health = False, "unavailable"
    return {"dockerRunning":running,"health":health,"lambdaStates":states,"mode":"docker" if running and all(s=="Disabled" for s in states) else "mixed" if running else "lambda" if "Enabled" in states else "paused"}

def events():
    try:
        lines = docker("logs","--timestamps","--tail","1500","banking-worker").splitlines()
    except (OSError,subprocess.SubprocessError):
        return []
    result=[]
    for line in lines:
        try:
            stamp, body = line.split(" ",1)
            data=json.loads(body)
            if isinstance(data,dict) and data.get("traceId"):
                result.append({**data,"timestamp":int(datetime.fromisoformat(stamp.replace("Z","+00:00")).timestamp()*1000),"source":"docker"})
        except (ValueError,TypeError):
            continue
    return result

def switch(mode):
    import time
    if mode not in ("lambda","docker"):
        raise ValueError("invalid consumer")
    lam=client("lambda")
    mappings=lam.list_event_source_mappings(FunctionName="banking-consumer")["EventSourceMappings"]
    if not mappings:
        raise RuntimeError("Lambda mapping missing")
    if mode=="lambda":
        if status()["dockerRunning"]:
            docker("stop","-t","15","banking-worker")
        config=lam.get_function_configuration(FunctionName="banking-consumer")
        if config["Timeout"]<280:
            lam.update_function_configuration(FunctionName="banking-consumer",Timeout=280)
            lam.get_waiter("function_updated_v2").wait(FunctionName="banking-consumer")
        sqs=client("sqs")
        sqs.set_queue_attributes(QueueUrl=sqs.get_queue_url(QueueName="banking-transactions")["QueueUrl"],Attributes={"VisibilityTimeout":"1680"})
    for m in mappings:
        args={"UUID":m["UUID"],"Enabled":mode=="lambda"}
        if mode=="lambda":
            args["BatchSize"]=10
        lam.update_event_source_mapping(**args)
    for _ in range(60):
        states=[lam.get_event_source_mapping(UUID=m["UUID"])["State"] for m in mappings]
        if all(s==("Enabled" if mode=="lambda" else "Disabled") for s in states):
            break
        time.sleep(1)
    else:
        raise RuntimeError("Mapping transition timed out")
    if mode=="docker":
        if not status()["dockerRunning"]:
            docker("start","banking-worker")
    return status()
