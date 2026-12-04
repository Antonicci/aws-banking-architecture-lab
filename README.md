# AWS Banking Architecture Lab

**Cloud-native reference architecture for resilient, event-driven financial workflows.**

![Python](https://img.shields.io/badge/Python-3.12-3776AB)
![AWS](https://img.shields.io/badge/AWS-Serverless-FF9900)
![Architecture](https://img.shields.io/badge/Architecture-Event--Driven-6554C0)
![Status](https://img.shields.io/badge/Status-Work%20in%20progress-blue)

An independent engineering lab exploring transaction intake, asynchronous processing, workflow orchestration, containerized services and operational resilience. All transactions are fictional. No affiliation with a financial institution is implied.

**Current milestone:** executable local architecture lab, validated with LocalStack 4.3 and Docker Desktop. No AWS deployment or production performance claims.

## Quick demo — validated local pipeline

```mermaid
flowchart LR
 S3[S3 Raw] --> SNS --> SQS
 SQS --> L[Lambda consumer]
 SQS --> C[Docker worker - alternative]
 L --> SF[Step Functions Express]
 SF --> P[Validate / sanitize / enrich / route]
 C --> P
 P --> B[(DynamoDB Blue)]
 P --> U[(DynamoDB Purple)]
 P --> S[S3 Processed / Quarantine]
 SQS -. redrive .-> D[DLQ]
```

Choose one consumer at a time. The dashboard detects the active consumer, displays real trace events with a slowed visual replay, and checks local security configuration.

```powershell
python -m pytest -q
$env:BANKING_WORKFLOW="1"
python -m scripts.local.setup
python -m scripts.local.operations
```

Open http://127.0.0.1:18081/scaling. In a separate terminal run `python -m scripts.local.smoke_pipeline`. For Docker, pause Lambda consumption before starting the worker:

```powershell
docker build -t banking-consumer:local -f src/containers/consumer/Dockerfile .
docker run -d --name banking-worker -p 127.0.0.1:18082:8080 -e AWS_ENDPOINT_URL=http://host.docker.internal:4566 -e AWS_ACCESS_KEY_ID=test -e AWS_SECRET_ACCESS_KEY=test -e AWS_DEFAULT_REGION=us-east-1 banking-consumer:local
curl.exe http://localhost:18082/health
```

Stop the worker before resuming Lambda consumption (`docker stop banking-worker`).

**Observed validation:** 10 unit tests passed; local smoke test passed SNS/SQS, Blue/Purple routing, privacy and quarantine; Express workflow executed; three failed deliveries and DLQ observed; Docker build, HTTP health and real SQS processing confirmed. Local security configuration checks are not proof of AWS IAM enforcement.

**Trade-offs:** synchronous Express preserves SQS failure feedback; conditional persistence protects against duplicate delivery. Docker uses long polling and explicit acknowledgement, with direct business processing rather than Express. Five-second failure visibility is a local demonstration optimization, not production guidance. ECS task definition is a deployment reference; ALB, cloud autoscaling and production API security remain target designs. The diagrams below describe the original baseline and future target, not the current deployed topology.

## 1. Target architecture

```mermaid
flowchart LR
    C[API client] --> G[API Gateway]
    subgraph Intake
        G --> L[Lambda intake]
        L --> Q[SQS transaction queue]
        Q --> W[Lambda consumer]
        Q -. redrive .-> D[Dead-letter queue]
    end
    subgraph Processing
        W --> S[Step Functions Standard]
        S --> R[Risk analysis service]
        S --> P[Lambda processing]
        P --> DB[(DynamoDB)]
        S --> E[EventBridge]
        E --> A[Audit consumer]
        A --> B[(S3 audit records)]
    end
    subgraph Containers
        R --> ALB[Application Load Balancer]
        ALB --> ECS[ECS Fargate service]
    end
    L -. telemetry .-> O[CloudWatch]
    W -. telemetry .-> O
    S -. telemetry .-> O
    ECS -. telemetry .-> O
    classDef compute fill:#ff9900,color:#111,stroke:#b76b00
    classDef messaging fill:#c64b88,color:#fff,stroke:#93305f
    classDef storage fill:#367b57,color:#fff,stroke:#255a40
    class L,W,P,ECS compute
    class Q,D,S,E messaging
    class DB,B storage
```

The target design separates synchronous request acceptance from asynchronous business processing. A durable queue absorbs bursts, workflow orchestration makes business state explicit, and independent consumers isolate downstream failures.

## 2. Implemented baseline — v0.1

```mermaid
flowchart LR
    C[HTTP client] --> H[Local Python HTTP adapter]
    H --> L[Lambda-compatible Python handler]
    L --> V[Input validation]
    V --> R[HTTP 202 simulated acknowledgment]
    L --> O[Structured JSON logs]
    T[Pytest] --> L
```

The same handler is designed for API Gateway HTTP API payload format 2.0. The local adapter does not emulate AWS itself. A separate optional infrastructure definition exists for a future isolated cloud experiment; no cloud deployment is required or claimed.

| Capability | Status |
|---|---|
| Transaction intake and health endpoint | Implemented |
| Input validation and structured logs | Implemented |
| OpenAPI contract | Implemented |
| Python unit tests | Implemented; initial CI passed |
| LocalStack / SDK provisioning | Validated locally |
| SQS, DLQ and persistent idempotency | Validated locally |
| Step Functions and compensation | Express validated locally; compensation remains a target |
| ECS Fargate, ALB and scaling | Docker worker validated; Fargate/ALB deployment planned |
| JWT authorization and distributed tracing | Planned |

## 3. Target transaction lifecycle

```mermaid
sequenceDiagram
    participant C as Client
    participant A as API Gateway / Lambda
    participant Q as SQS
    participant W as Consumer
    participant S as Step Functions
    participant D as DynamoDB
    C->>A: POST /transactions + idempotency key
    A->>D: Conditional request registration
    A->>Q: Publish transaction
    A-->>C: 202 Accepted + transaction ID
    Q->>W: Deliver message
    W->>S: Start named workflow
    S->>D: Conditional state transitions
    alt Successful processing
        S->>D: Mark completed
    else Business failure
        S->>D: Record failure or compensation
    end
```

**Design constraint:** database registration and queue publication are separate operations. The target implementation must address the dual-write gap through an outbox or equivalent recovery mechanism. The current baseline does not persist transactions and its HTTP 202 is only a simulated acknowledgment.

## 4. Resilience and failure handling — target design

```mermaid
flowchart TD
    A[Receive message] --> B{Already processed?}
    B -->|Yes| C[Acknowledge duplicate]
    B -->|No| D[Conditional claim]
    D --> E[Execute workflow]
    E --> F{Outcome}
    F -->|Success| G[Persist completion]
    F -->|Transient failure| H[Bounded retry with backoff]
    H --> E
    F -->|Business failure| I[Compensate completed steps]
    F -->|Exhausted retry| J[Record failure and recover]
    K[SQS repeated delivery failures] --> L[DLQ]
    L --> M[Inspect and controlled redrive]
```

| Pattern | Design intent |
|---|---|
| Idempotent consumer | Conditional writes prevent duplicate business effects |
| Backpressure | SQS buffering and Lambda event-source maximum concurrency protect downstream systems |
| Retry with backoff | Retry transient failures only; bound attempts and add jitter where supported |
| DLQ | Isolate repeatedly failing messages; investigate before redrive |
| Saga | Compensate completed business steps; compensation must also be idempotent |
| Observability | Correlation IDs, structured logs, workflow history and alarms |

SQS Standard provides at-least-once delivery. FIFO deduplication alone is not a substitute for business idempotency. Workflow failures after a message has been acknowledged require separate recovery from the queue DLQ.

## 5. Architecture decisions

| Decision | Rationale and trade-off |
|---|---|
| Lambda vs containers | Lambda for short, event-driven tasks; containers for longer-running services and runtime control |
| HTTP API vs REST API | HTTP API for a simple baseline; evaluate REST API when richer gateway features are required |
| Step Functions Standard vs Express | Standard for durable, auditable orchestration; Express for suitable high-volume short workflows |
| ECS vs EKS | ECS Fargate as the simpler initial container platform; EKS when Kubernetes capabilities justify complexity |
| SQS vs EventBridge | Queue for buffering and consumer backpressure; event bus for routing domain events |
| Local-first execution | Fast, inexpensive experiments; managed AWS behavior still requires real-cloud validation |

See [ADR-001](docs/architecture/adr-001-serverless.md) for the baseline decision.

## 6. AWS Well-Architected alignment

These are design objectives, not a completed Well-Architected assessment.

| Pillar | Proposed controls |
|---|---|
| Operational Excellence | CI, runbooks, correlation IDs, repeatable failure experiments |
| Security | Least-privilege IAM, JWT validation, encryption, synthetic data |
| Reliability | Idempotency, bounded retries, DLQ, compensation, recovery procedures |
| Performance Efficiency | Concurrency controls, batching, container scaling and load tests |
| Cost Optimization | Local-first development, resource tagging, short-lived cloud experiments |
| Sustainability | Demand-driven compute and avoidance of idle infrastructure |

## 7. Run the current baseline locally

Requirements: Python 3.12 and Git. No AWS credentials or Docker are needed for this baseline.

```powershell
git clone https://github.com/Antonicci/aws-banking-architecture-lab.git
cd aws-banking-architecture-lab
git checkout feature/v0.1-serverless-foundation
python -m pip install -r requirements-dev.txt
python -m pytest -q
python -m scripts.local_api
```

In another PowerShell terminal:

```powershell
Invoke-RestMethod -Uri http://localhost:8000/health
Invoke-RestMethod -Uri http://localhost:8000/transactions -Method POST -ContentType application/json -Body '{"reference":"demo-001","amount":"150.00"}'
```

Expected: health status OK and a simulated transaction acknowledgment with a generated ID. No money is moved.

- [OpenAPI contract](contracts/openapi.yaml)
- [Lambda handler](src/lambdas/transaction_api/handler.py)
- [Unit tests](tests/unit/test_handler.py)
- [CI workflow](.github/workflows/ci.yml)

## 8. Next milestone — local AWS emulation

```mermaid
flowchart LR
    CLI[AWS CLI with dummy credentials] --> EP[localhost:4566]
    subgraph Docker environment
        EP --> LS[LocalStack]
        LS --> L[Lambda]
        LS --> Q[SQS]
        LS --> D[DynamoDB]
        LS --> S[Step Functions]
    end
```

Available: Python SDK provisioning using explicit local endpoints, synthetic credentials and Docker. Service coverage depends on the selected LocalStack version and edition. Container scaling, IAM enforcement, multi-AZ resilience and managed-service performance cannot be faithfully established by local emulation alone.

## 9. Engineering roadmap

| Milestone | Scope |
|---|---|
| v0.1 | Serverless-compatible API baseline and automated tests |
| v0.2 | Local AWS emulation, SQS, DLQ, DynamoDB idempotency |
| v0.3 | Step Functions, workflow failure handling and compensation |
| v0.4 | Containerized risk service, health checks and scaling experiments |
| v0.5 | API security, observability, load tests and recovery runbooks |

## 10. Scope and safety

This is an educational reference architecture, not a production banking system. No real financial data, credentials or transactions should be used. The optional cloud infrastructure is not required for local execution and must not be deployed without reviewing authentication, permissions and costs.

## Experimental queue lab

Requires Docker Desktop and Python 3.12. LocalStack Community 4.3.0 is pinned for this isolated educational lab; startup and health endpoint were verified on Windows. Service integration remains to be validated. This older image is not recommended for production. Wait for LocalStack readiness before setup.

```powershell
python -m pip install -r requirements-local.txt
docker compose up -d
python -m scripts.local.setup
python -m scripts.local.load --count 100
python -m scripts.local.load --count 3 --failure
python -m src.scaling.model
```

The load generator publishes directly to SQS; the HTTP baseline is not yet connected. Integration testing is pending. No Terraform or real AWS credentials are required.

```mermaid
flowchart LR
 Q[SQS backlog] --> M[Event source mapping]
 M --> L1[Lambda batch]
 M --> L2[Lambda batch]
 L1 --> D[(DynamoDB)]
 L2 --> D
 Q -. metrics .-> CW[CloudWatch]
 CW --> AS[Application Auto Scaling]
 AS -. alternative design .-> ECS[ECS workers]
```

See [scaling decisions](docs/architecture/scaling.md) and [illustrative ASL workflow](workflows/transaction-workflow.asl.json). ECS scaling is a mathematical model only; the workflow uses Pass states and is not integrated. Stop the local environment with docker compose down.

## File-based order processing and Operations Center

The interview-inspired target architecture and current implementation boundaries are documented in [order processing](docs/architecture/order-processing.md).

With LocalStack running and local setup completed, run:

```powershell
python -m scripts.local.operations
````

Open http://127.0.0.1:18081. Generate 1, 100 or 1000 synthetic orders. Each order writes a JSON object to S3 and explicitly sends an SQS message. Dashboard counters query the emulator. Structured ingestion and consumer logs share traceId; this is correlation, not full distributed tracing. The current batch API is a local adapter, not deployed API Gateway. The target hybrid architecture, S3 event notifications, integrated Step Functions and Fargate are not implemented yet. Local integration testing is pending.
