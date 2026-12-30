# Architecture

## Runtime model

A queue adapter returns broker messages to a `JobPoller`. The poller selects the registered processor for that queue and passes each message to `JobDispatcher`. The dispatcher records state, invokes business logic, then either acknowledges the message or leaves it available for retry.

| Component | Responsibility | Application-owned implementation |
| --- | --- | --- |
| `JobProcessor` | Defines business work and processor policy. | Yes, one class per job type. |
| `JobProcessorRegistry` | Validates processor keys, queue ownership, dependencies, and cycles. | No. |
| `JobPoller` | Polls queues and manages circuit state. | No. |
| `JobDispatcher` | Implements the job state and acknowledgement lifecycle. | No. |
| `QueueDriver` | Translates queue operations to a broker SDK or HTTP API. | Yes. |
| `JobStateStore` | Persists processing and terminal transitions. | Yes. |
| `JobObservationSink` | Captures non-critical structured events. | Optional. |

## Message envelope

Every broker message body must have this shape:

```ts
{
  jobId: string
  processorKey: string
  payload: unknown
}
```

The envelope must have its own `jobId`, `processorKey`, and `payload` properties. Both identifiers must be non-blank strings. The processor validates `payload` against its application schema. Invalid envelopes are rejected before execution. Returned payload validation failures follow the processor's failure policy.

## State machine

`JobDispatcher` appends `processing` before execution. It then appends exactly one of:

- `completed` when `execute` returns a completed result;
- `retry_pending` when a processor returns a failure and the retry policy still permits another receive;
- `failed` when the policy is terminal, retries are exhausted, or the processor throws or returns an invalid result.

Terminal outcomes are acknowledged through `QueueDriver.deleteMessage`. `retry_pending` leaves the message unacknowledged and optionally calls `changeMessageVisibility` when `delaySeconds` is configured.

## Delivery semantics

The framework assumes at-least-once delivery. A broker may redeliver a message after a timeout, failed acknowledgement, or worker crash. Use `jobId` as an idempotency key in the processor and state store. Do not treat a successful processor call as exactly-once execution.

The order of operations is intentionally state first, queue acknowledgement second. If acknowledgement fails, the job can be delivered again, and idempotency protects external side effects.

## Workflow validation

`dependsOn` expresses a startup dependency graph. The registry allows processors to register in any order, then validates that every referenced processor exists and that the graph is acyclic when `getAll()` is called by `JobPoller.start()`.

Dependencies do not delay individual messages. To create a workflow, a successful processor explicitly publishes the next job through your queue adapter. This model works for linear pipelines, fan-out, and conditional routing without embedding application workflow rules in the framework.
