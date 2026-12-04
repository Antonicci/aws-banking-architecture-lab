# Queue-driven scaling

## Lambda
SQS Standard -> event source mapping -> Lambda. Batch size 10, maximum concurrency 5, function timeout 10 seconds, visibility timeout 60 seconds. The mapping reports individual batch failures. The queue redrives after repeated receives.

Maximum concurrency is a cap, not a throughput guarantee. Reserved concurrency must be compatible with all mappings. LocalStack uses its own poller implementation; it does not prove AWS ramp-up or quotas.

## ECS alternative
Use Application Auto Scaling with a custom backlog-per-running-task metric. For a target queue latency of 10 seconds and average service time of 0.2 seconds, target backlog per task is 50. A backlog of 500 implies 10 tasks, subject to limits and downstream capacity.

The Python model is an illustrative calculation, not a deployed ECS service. Production requires metric publication, cooldowns, graceful termination, scale-in protection and a strategy for zero running tasks.

Run: python -m src.scaling.model

## Failure experiments
- Send repeated references: one DynamoDB record should remain.
- Send synthetic failures: inspect DLQ after visibility timeouts and repeated delivery.
- Compare queue depth and oldest-message age before and after a burst.
- Change mapping concurrency only within the emulator and compare observed behavior.
