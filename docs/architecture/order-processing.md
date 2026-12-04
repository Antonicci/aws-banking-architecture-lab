# File-based order processing — interview scenario

Target: API Gateway -> ingestion Lambda -> S3 object -> S3 notification -> SQS -> validation Lambda -> Step Functions Standard -> enrichment container on ECS Fargate -> persistence Lambda -> DynamoDB.

Use SQS to absorb bursts, bounded concurrency to protect downstream systems, conditional writes for idempotency, DLQ for poison messages, and trace context propagation across asynchronous boundaries. Use a minimum ECS task count for steady enrichment traffic and backlog-per-task scaling where ECS owns a dedicated enrichment queue. Do not scale ECS based on the validation queue if ECS does not consume it.

Current operations prototype uses a local HTTP adapter, explicit S3 put and SQS send (not S3 notifications), and the existing consumer. This dual write is not atomic; production should use S3 notifications or a recoverable outbox. The dashboard reports observed approximate queue depth, not actual Lambda concurrency. No deployed Fargate, distributed tracing backend or integrated Step Functions yet.

Future telemetry: structured JSON logs with traceId, orderId, stage, duration, outcome, attempt and error category; OpenTelemetry spans and context propagation; CloudWatch metrics for queue age, throttles, errors and duration. Never log customer payloads or secrets.
