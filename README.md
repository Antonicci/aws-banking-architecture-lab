# AWS Banking Architecture Lab

**Event-driven financial processing | AWS serverless & container architecture**

Independent reference architecture demonstrating resilient asynchronous processing, workflow orchestration, security configuration and operational observability. All orders are synthetic. No financial institution affiliation or production deployment is implied.

## Architecture

```mermaid
flowchart LR
 A[S3 Raw] --> B[SNS] --> Q[SQS]
 Q --> L[Lambda consumer]
 Q --> C[Docker worker - alternative]
 L --> I[(Idempotency guard)]
 C --> I
 I -->|Completed duplicate| ACK[Acknowledge]
 I -->|New or retry - Lambda| F[Step Functions Express]
 F --> V{Validation}
 I -->|New or retry - Docker| V
 V -->|Invalid| X[S3 Quarantine]
 V -->|Valid| P[PII protection and enrichment]
 P --> S[S3 Processed]
 S --> R{Routing}
 R --> D[(DynamoDB Blue)]
 R --> E[(DynamoDB Purple)]
 Q -. Redrive .-> DLQ[Dead-letter queue]
```

The local intake adapter writes raw JSON to S3 and explicitly publishes a pointer to SNS. Choose **one consumer at a time** in the dashboard. Lambda uses synchronous Express orchestration; Docker runs the processing logic directly.

## Component status

| Component | Environment | Status |
|---|---|---|
| S3 | LocalStack | Functional |
| SNS | LocalStack | Functional |
| SQS | LocalStack | Functional |
| Lambda | LocalStack | Functional |
| Step Functions Express | LocalStack | Functional |
| DynamoDB | LocalStack | Functional |
| DLQ and retry | LocalStack | Functional |
| CloudWatch Logs | LocalStack | Functional |
| Early idempotency | LocalStack | Normal processing observed; duplicate test pending |
| Container worker | Docker | Previous version validated; updated image pending |
| API Gateway | Contract and reference | Not integrated into ingestion |
| ECS Fargate | Infrastructure reference | Not deployed |
| IAM | LocalStack | Configured; enforcement not validated |
| Auto Scaling | LocalStack | Configured; parallel scaling not demonstrated |
| ALB / Target Groups | AWS | Not deployed |

## Demonstrated capabilities

| Capability | Evidence / scope |
|---|---|
| Event-driven ingestion | LocalStack S3, SNS, SQS |
| Workflow orchestration | Express execution with validation and routing |
| Lambda batching | Observed 15 orders in two invocations: 10 + 5; configured maximum concurrency 5, observed peak 1 in that test |
| Container alternative | Docker image, health endpoint, long polling and explicit acknowledgement |
| Reliability | Early idempotency reservation, conditional persistence, partial batch failure reporting, retry and DLQ |
| Data protection | Synthetic PII sanitization, quarantine, encryption and public-access configuration |
| Observability | Structured trace IDs, observed invocation batches, replay and operational diagnostics |
| API design | OpenAPI contract and separate Lambda-compatible HTTP baseline |
| Cloud deployment | ECS task definition and baseline infrastructure references; not deployed |

The local smoke test passed routing, privacy and quarantine. Docker build and health checks passed. The dashboard replay slows observed events for readability; it is not a latency benchmark. Lambda invocation counts are not proof of parallel scaling. ECS/Fargate autoscaling and AWS IAM enforcement have not been validated.

## Run locally

Requirements: Python 3.12, Docker Desktop, Git. From the repository root:

```powershell
python -m pip install -r requirements-dev.txt
python -m pip install -r requirements-local.txt
docker compose up -d
python -m pytest -q
$env:BANKING_WORKFLOW="1"
python -m scripts.local.setup
python -m scripts.local.operations
```

Wait for LocalStack readiness before setup. Open **http://127.0.0.1:18081/scaling**. Select Lambda + SFN and submit 15 orders. In another terminal:

```powershell
python -m scripts.local.smoke_pipeline
```

### Optional Docker consumer

Pause Lambda consumption and provision the worker once:

```powershell
docker build -t banking-consumer:local -f src/containers/consumer/Dockerfile .
docker run -d --name banking-worker -p 127.0.0.1:18082:8080 -e AWS_ENDPOINT_URL=http://host.docker.internal:4566 -e AWS_ACCESS_KEY_ID=test -e AWS_SECRET_ACCESS_KEY=test -e AWS_DEFAULT_REGION=us-east-1 banking-consumer:local
curl.exe http://localhost:18082/health
```

Use the dashboard consumer selector to switch between the existing Docker container and Lambda. Switch with an empty queue and no in-flight orders. Setup configures batch size 10. Rebuild the Docker image and recreate the worker after consumer code changes. Stop the worker and run `docker compose down` when finished.

## Architecture decisions

| Decision | Trade-off |
|---|---|
| Lambda vs ECS | Event-driven managed execution vs explicit runtime and polling control |
| Express vs Standard | Short synchronous workflow with failure feedback to SQS vs durable long-running orchestration |
| SQS Standard | At-least-once delivery requires idempotency |
| Backpressure | Queue buffering and maximum concurrency protect downstream systems |
| Retry and DLQ | Three receives configured; local failure visibility override accelerates demonstrations, not production guidance |
| Security | Scoped permissions, synthetic data and encryption configuration; real enforcement requires cloud testing |
| Local-first | Repeatable low-cost experiments without claiming production equivalence |

## Engineering references

- [OpenAPI contract](contracts/openapi.yaml)
- [Express state machine](infrastructure/workflows/banking-pipeline.asl.json)
- [ECS task definition](infrastructure/ecs/consumer-task.json)
- [Container worker](src/containers/consumer/worker.py)
- [Scaling decisions](docs/architecture/scaling.md)
- [Architecture decision record](docs/architecture/adr-001-serverless.md)
- [CI workflow](.github/workflows/ci.yml)

## Production considerations

Future cloud validation: API Gateway authentication and throttling, ECS Fargate service and queue-driven autoscaling, ALB health checks for HTTP services, CloudWatch alarms, multi-AZ resilience, IAM enforcement, cost and load testing. SQS workers do not inherently require an ALB. Review visibility timeout, workflow duration, retry policy, idempotency and graceful shutdown before deployment. The separate API baseline is not wired to the dashboard ingestion path.

This is an educational lab, not a production banking system. No real credentials, money or personal data should be used.

## Idempotency

Both local consumers reserve the trace reference atomically in `banking-idempotency` before reading raw data or starting Express. Completed duplicates are acknowledged, active reservations are retried, failed reservations can be reacquired, and abandoned locks expire after 300 seconds. Completed records have a seven-day TTL. Final conditional writes remain a second line of defense. This uses the lab trace as the business key; production requires a stable client/business key, lease sizing and reconciliation of partial side effects. Normal Lambda processing with the guard was observed locally. To test duplicates, select **Mensagem duplicada** and submit 15 orders: expect 30 message deliveries, 15 new business records and duplicate acknowledgements in the logs. Duplicate and updated Docker integration tests remain pending.
