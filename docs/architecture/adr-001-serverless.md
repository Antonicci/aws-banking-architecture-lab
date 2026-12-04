# ADR-001 — Serverless foundation

**Status:** Accepted for educational v0.1.

## Decision
Build the first vertical slice using API Gateway HTTP API, Lambda (Python 3.12), CloudWatch and Terraform.

## Trade-offs
- HTTP APIs are simpler and typically cheaper than REST APIs, but offer a different feature set.
- Reserved concurrency caps Lambda execution, not incoming requests or downstream load completely.
- No data store, queue, or idempotency exists in v0.1.
- HTTP 202 only acknowledges the mock request. It does not guarantee durable processing.
- The current HTTP API is unauthenticated and public if deployed. Do not use real or sensitive data.

## Later versions
v0.2 adds SQS, DLQ and DynamoDB idempotency. v0.3 adds Step Functions and compensation. v0.4 explores ECS Fargate, ALB and scaling.
