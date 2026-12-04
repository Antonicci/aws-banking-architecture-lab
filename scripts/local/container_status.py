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
