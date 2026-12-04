"""Provision disposable local AWS resources only. Run from repository root."""
import json
import os
import time
import zipfile
import io
import boto3
from botocore.exceptions import ClientError

SESSION = boto3.Session(aws_access_key_id="test", aws_secret_access_key="test", region_name="us-east-1")
def client(service):
    from botocore.config import Config
    return SESSION.client(service, endpoint_url="http://127.0.0.1:4566", config=Config(inject_host_prefix=False))

def main():
    sqs, db, iam, lam = [client(s) for s in ("sqs", "dynamodb", "iam", "lambda")]
    dlq = sqs.create_queue(QueueName="banking-dlq")["QueueUrl"]
    arn = sqs.get_queue_attributes(QueueUrl=dlq, AttributeNames=["QueueArn"])["Attributes"]["QueueArn"]
    try:
        queue = sqs.get_queue_url(QueueName="banking-transactions")["QueueUrl"]
    except sqs.exceptions.QueueDoesNotExist:
        queue = sqs.create_queue(QueueName="banking-transactions", Attributes={"VisibilityTimeout":"60"})["QueueUrl"]
    sqs.set_queue_attributes(QueueUrl=queue, Attributes={"RedrivePolicy":json.dumps({"deadLetterTargetArn":arn,"maxReceiveCount":3})})
    source = sqs.get_queue_attributes(QueueUrl=queue, AttributeNames=["QueueArn"])["Attributes"]["QueueArn"]
    sns = client("sns")
    topic = sns.create_topic(Name="banking-ingestion")["TopicArn"]
    sqs.set_queue_attributes(QueueUrl=queue, Attributes={"Policy":json.dumps({"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Service":"sns.amazonaws.com"},"Action":"sqs:SendMessage","Resource":source,"Condition":{"ArnEquals":{"aws:SourceArn":topic}}}]})})
    sns.subscribe(TopicArn=topic, Protocol="sqs", Endpoint=source, Attributes={"RawMessageDelivery":"true"})
    if "banking-transactions" not in db.list_tables()["TableNames"]:
        db.create_table(TableName="banking-transactions", KeySchema=[{"AttributeName":"reference","KeyType":"HASH"}],
                        AttributeDefinitions=[{"AttributeName":"reference","AttributeType":"S"}], BillingMode="PAY_PER_REQUEST")
    db.get_waiter("table_exists").wait(TableName="banking-transactions")
    for name in ("banking-blue", "banking-purple", "banking-idempotency"):
        if name not in db.list_tables()["TableNames"]:
            db.create_table(TableName=name, KeySchema=[{"AttributeName":"reference","KeyType":"HASH"}], AttributeDefinitions=[{"AttributeName":"reference","AttributeType":"S"}], BillingMode="PAY_PER_REQUEST")
        db.get_waiter("table_exists").wait(TableName=name)
    db.update_time_to_live(TableName="banking-idempotency", TimeToLiveSpecification={"Enabled":True,"AttributeName":"ttl"}) if db.describe_time_to_live(TableName="banking-idempotency")["TimeToLiveDescription"]["TimeToLiveStatus"] == "DISABLED" else None
    try:
        role = iam.create_role(RoleName="banking-consumer", AssumeRolePolicyDocument=json.dumps({
            "Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Service":"lambda.amazonaws.com"},"Action":"sts:AssumeRole"}]}))["Role"]["Arn"]
    except iam.exceptions.EntityAlreadyExistsException:
        role = iam.get_role(RoleName="banking-consumer")["Role"]["Arn"]
    iam.put_role_policy(RoleName="banking-consumer", PolicyName="local-consumer", PolicyDocument=json.dumps({
        "Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["sqs:ReceiveMessage","sqs:DeleteMessage","sqs:GetQueueAttributes","sqs:GetQueueUrl","sqs:ChangeMessageVisibility"],"Resource":source},
        {"Effect":"Allow","Action":["dynamodb:PutItem","dynamodb:GetItem","dynamodb:UpdateItem"],"Resource":["arn:aws:dynamodb:us-east-1:000000000000:table/"+n for n in ("banking-transactions","banking-blue","banking-purple","banking-idempotency")]},
        {"Effect":"Allow","Action":"s3:GetObject","Resource":"arn:aws:s3:::banking-orders-raw/raw/*"},
        {"Effect":"Allow","Action":"s3:PutObject","Resource":["arn:aws:s3:::banking-orders-raw/processed/*","arn:aws:s3:::banking-orders-raw/quarantine/*"]},
        {"Effect":"Allow","Action":["logs:CreateLogGroup","logs:CreateLogStream","logs:PutLogEvents"],"Resource":"*"}]}))
    # Explicit local security configuration; emulator enforcement may differ from AWS.
    s3 = client("s3")
    bucket = "banking-orders-raw"
    if bucket not in [b["Name"] for b in s3.list_buckets()["Buckets"]]:
        s3.create_bucket(Bucket=bucket)
    s3.put_public_access_block(Bucket=bucket, PublicAccessBlockConfiguration={
        "BlockPublicAcls": True, "IgnorePublicAcls": True,
        "BlockPublicPolicy": True, "RestrictPublicBuckets": True})
    s3.put_bucket_encryption(Bucket=bucket, ServerSideEncryptionConfiguration={
        "Rules": [{"ApplyServerSideEncryptionByDefault": {"SSEAlgorithm": "AES256"}}]})
    for url in (queue, dlq):
        sqs.set_queue_attributes(QueueUrl=url, Attributes={"SqsManagedSseEnabled": "true"})
    package = io.BytesIO()
    with zipfile.ZipFile(package,"w") as z:
        for module in ("handler.py","pipeline.py","file_flow.py"):
            z.write("src/lambdas/transaction_consumer/"+module,module)
    name = "banking-consumer"
    try:
        lam.create_function(FunctionName=name, Runtime="python3.12", Role=role, Handler="handler.handler",
                            Code={"ZipFile":package.getvalue()}, Timeout=10, Environment={"Variables":{"TABLE_NAME":"banking-transactions"}})
    except lam.exceptions.ResourceConflictException:
        lam.update_function_code(FunctionName=name, ZipFile=package.getvalue())
    lam.get_waiter("function_active_v2").wait(FunctionName=name)
    lam.get_waiter("function_updated_v2").wait(FunctionName=name)
    print("Deployed code SHA:", lam.get_function_configuration(FunctionName=name)["CodeSha256"])
    mappings = lam.list_event_source_mappings(FunctionName=name, EventSourceArn=source)["EventSourceMappings"]
    if not mappings:
        lam.create_event_source_mapping(FunctionName=name, EventSourceArn=source, BatchSize=10,
            ScalingConfig={"MaximumConcurrency":5}, FunctionResponseTypes=["ReportBatchItemFailures"])
    if os.environ.get("BANKING_WORKFLOW") == "1":
        from scripts.local.workflow_setup import enable
        enable(role, source)
    print("Queue:", queue, "\nDLQ:", dlq)

if __name__ == "__main__":
    main()
