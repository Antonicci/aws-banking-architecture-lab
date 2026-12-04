import io
import json
import zipfile
from pathlib import Path
from scripts.local.setup import client

def enable(role, source):
    iam, lam, sf, sqs = [client(x) for x in ("iam","lambda","stepfunctions","sqs")]
    name = "banking-workflow-worker"
    package = io.BytesIO()
    with zipfile.ZipFile(package, "w") as z:
        for module in ("workflow.py","pipeline.py"):
            z.write("src/lambdas/transaction_consumer/"+module,module)
    try:
        lam.create_function(FunctionName=name,Runtime="python3.12",Role=role,Handler="workflow.handler",Code={"ZipFile":package.getvalue()},Timeout=10)
    except lam.exceptions.ResourceConflictException:
        lam.update_function_code(FunctionName=name,ZipFile=package.getvalue())
    lam.get_waiter("function_active_v2").wait(FunctionName=name)
    lam.get_waiter("function_updated_v2").wait(FunctionName=name)
    worker = lam.get_function_configuration(FunctionName=name)["FunctionArn"]
    trust = json.dumps({"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Service":"states.amazonaws.com"},"Action":"sts:AssumeRole"}]})
    try:
        execution_role = iam.create_role(RoleName="banking-workflow",AssumeRolePolicyDocument=trust)["Role"]["Arn"]
    except iam.exceptions.EntityAlreadyExistsException:
        execution_role = iam.get_role(RoleName="banking-workflow")["Role"]["Arn"]
    iam.put_role_policy(RoleName="banking-workflow",PolicyName="invoke-worker",PolicyDocument=json.dumps({"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"lambda:InvokeFunction","Resource":worker}]}))
    definition = json.loads(Path("infrastructure/workflows/banking-pipeline.asl.json").read_text().replace("${WorkerArn}",worker))
    definition["TimeoutSeconds"] = 25
    arn = "arn:aws:states:us-east-1:000000000000:stateMachine:banking-pipeline"
    try:
        sf.describe_state_machine(stateMachineArn=arn)
    except sf.exceptions.StateMachineDoesNotExist:
        arn = sf.create_state_machine(name="banking-pipeline",definition=json.dumps(definition),roleArn=execution_role,type="EXPRESS")["stateMachineArn"]
    else:
        sf.update_state_machine(stateMachineArn=arn,definition=json.dumps(definition),roleArn=execution_role)
    # Probe synchronous execution support before changing the consumer.
    import uuid
    trace = uuid.uuid4().hex
    s3 = client("s3")
    s3.put_object(Bucket="banking-orders-raw",Key=f"raw/{trace}.json",Body=b"{broken")
    try:
        probe = sf.start_sync_execution(stateMachineArn=arn,input=json.dumps({"traceId":trace}))
        if probe.get("status") != "SUCCEEDED" or json.loads(probe.get("output","{}")).get("status") != "QUARANTINED":
            raise RuntimeError("Express workflow quarantine probe failed")
    finally:
        for prefix in ("raw","quarantine"):
            s3.delete_object(Bucket="banking-orders-raw",Key=f"{prefix}/{trace}.json")
    iam.put_role_policy(RoleName="banking-consumer",PolicyName="workflow-start",PolicyDocument=json.dumps({"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"states:StartSyncExecution","Resource":arn}]}))
    queue = sqs.get_queue_url(QueueName="banking-transactions")["QueueUrl"]
    sqs.set_queue_attributes(QueueUrl=queue,Attributes={"VisibilityTimeout":"1800"})
    for mapping in lam.list_event_source_mappings(FunctionName="banking-consumer",EventSourceArn=source)["EventSourceMappings"]:
        lam.update_event_source_mapping(UUID=mapping["UUID"],BatchSize=10)
    lam.update_function_configuration(FunctionName="banking-consumer",Timeout=300,Environment={"Variables":{"TABLE_NAME":"banking-transactions","WORKFLOW_ARN":arn}})
    lam.get_waiter("function_updated_v2").wait(FunctionName="banking-consumer")
    print("Express workflow enabled:",arn)
