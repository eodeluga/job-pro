# Operations

## Retry policy

`failurePolicy: { action: 'fail' }` acknowledges the message after a normal failure. Use it for invalid input and business outcomes that cannot improve with time.

`failurePolicy: { action: 'retry', maxRetries }` retains a normal failed message while its approximate receive count is no greater than `maxRetries`. `delaySeconds` asks the adapter to defer the next delivery. The broker remains the source of truth for actual scheduling and dead-letter handling.

An exception thrown by `execute` is terminal by design. Capture expected recoverable errors and return a failed result instead.

## Circuit breaker

Pass `circuitBreaker` to `JobPoller` when a processor can fail repeatedly because of an unhealthy dependency. The breaker tracks failures within `windowMs` separately for each processor.

- At `failureThreshold`, it opens and skips polls until `openMs` has elapsed.
- It then allows a limited half-open probe of `halfOpenMaxMessages`.
- A successful probe closes the circuit and clears failures.
- A failed probe reopens the circuit with exponential backoff, capped by `maxOpenMs`.

Use a circuit breaker for systemic failures, not for ordinary bad messages. A poison message should fail terminally or go to a broker dead-letter queue.

## Observability and health

Supply a `JobObservationSink` to send structured events to your logger, database, or telemetry platform. Observation writes are best effort; a failing sink will not block job processing.

Call `poller.getObservability()` from an authenticated health endpoint. It provides per-processor queue names, execution state, last poll timings, message totals, last error text, and circuit information. Avoid exposing raw errors publicly.

## Graceful shutdown

On process shutdown:

1. Stop accepting new traffic that enqueues work.
2. Call `poller.stop()` to clear intervals.
3. Allow currently executing `pollOnce` calls to finish within your platform grace period.
4. Close broker and state-store connections.

Because messages are acknowledged only after state persistence, a forced shutdown can cause redelivery. That is expected; processors must be idempotent.
