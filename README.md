# @eodeluga/job-pro

`@eodeluga/job-pro` is a broker-agnostic TypeScript framework for building reliable background job processors. It owns dispatching, retries, acknowledgement, polling, circuit breaking, workflow validation, state transitions, and structured observations. You retain ownership of your broker, persistence, payload validation, and business logic.

## Status

This is the initial standalone extraction from a production processor runtime. It is designed as a small framework package rather than a hosted service or a broker implementation.

## Install

`@eodeluga/job-pro` is ESM-only and requires Node.js 22 or newer.

Once published to npm (publication is pending), install it with:

```bash
npm install @eodeluga/job-pro
```

Until then, install it directly from GitHub. npm runs the package's `prepare` hook during this install, which compiles `dist/` from source, so the installed package is immediately usable:

```bash
npm install github:eodeluga/job-pro
```

For an offline install, build a tarball from a checkout of this repository, then install it in your consumer project:

```bash
npm ci
npm pack
```

`npm pack` runs the same clean build through `prepare` and produces `eodeluga-job-pro-0.1.0.tgz` containing `dist/`, `docs/`, `src/`, `README.md`, `LICENSE`, and `package.json`. Install it offline with:

```bash
npm install --offline --no-audit --no-fund ./eodeluga-job-pro-0.1.0.tgz
```

## Quick start

Run the [email digest example](https://github.com/eodeluga/job-pro/tree/main/examples/email-digest) from a repository checkout.

```bash
npm ci
npm run example
```

Create a processor by extending `JobProcessor`. Its `spec` controls its queue, retry policy, polling interval, optional workflow dependencies, and concurrency ceiling. Validate the payload inside `execute` before using it.

```ts
import {
  JobProcessor,
  JobState,
  type JobExecutionResult,
  type JobProcessorContext,
} from '@eodeluga/job-pro'

class EmailDigestProcessor extends JobProcessor {
  public constructor() {
    super(JobProcessor.createSpec({
      failurePolicy: {
        action: 'retry',
        delaySeconds: 30,
        maxRetries: 3,
      },
      pollingMs: 1000,
      processorKey: 'email-digest',
    }))
  }

  public async execute(context: JobProcessorContext): Promise<JobExecutionResult> {
    const payload = parseEmailDigestPayload(context.job.payload)
    await sendDigest(payload)

    return {
      result: {
        status: JobState.completed,
      },
    }
  }
}
```

Register processors, supply the queue adapter and state store, then start the poller.

```ts
const registry = new JobProcessorRegistry()
const dispatcher = new JobDispatcher(registry, queueDriver, stateStore, observationSink)
const poller = new JobPoller(dispatcher, queueDriver, registry, observationSink, {
  circuitBreaker: {
    backoffMultiplier: 2,
    failureThreshold: 3,
    halfOpenMaxMessages: 1,
    maxOpenMs: 60000,
    openMs: 5000,
    windowMs: 30000,
  },
})

registry.register(new EmailDigestProcessor())
poller.start()
```

Call `poller.stop()` during shutdown to clear the polling timers.

Use the envelope below when publishing jobs. `jobId` must be durable and idempotent in your application.

```ts
const job = {
  jobId: 'digest-001',
  payload: {
    recipient: 'developer@example.com',
    reportId: 'weekly-risk-report',
  },
  processorKey: 'email-digest',
}
```

## What @eodeluga/job-pro provides

| Capability | Behaviour |
| --- | --- |
| Processor registry | Enforces unique processor keys and queue ownership; validates dependencies and cycle-free workflows on start. |
| Dispatcher | Validates envelopes, routes by processor key, records processing and terminal states, and acknowledges terminal messages. |
| Retry policy | Leaves expected failures on the queue until the receive-count limit; can change broker visibility for a delay. |
| Poller | Runs one non-overlapping polling loop per processor, limits batches, and exposes status for health endpoints. |
| Circuit breaker | Opens after a rolling failure threshold, probes in half-open mode, and backs off repeat probe failures. |
| Observations | Emits structured lifecycle, queue, and circuit events through a best-effort sink. |
| Queue abstraction | Supports enqueue, receive, acknowledgement, and visibility changes without coupling to a specific broker. |

## Deliberate boundaries

`@eodeluga/job-pro` does not choose your broker, database, schema library, logger, monitoring service, or scheduler. Implement `QueueDriver`, `JobStateStore`, and optionally `JobObservationSink` at your application boundary. Validate each processor payload in `execute` using your preferred validator.

Workflows are declarative validation, not orchestration. A processor can enqueue the next job after successful work; dependencies protect startup from missing stages and invalid graphs.

## Documentation

- `docs/architecture.md` explains the runtime model and delivery guarantees.
- `docs/building-a-processor.md` explains processor contracts, payload safety, and workflow chaining.
- `docs/queue-adapters.md` defines the broker adapter contract.
- `docs/operations.md` covers retries, circuits, observations, and safe shutdown.

## Development

The dev toolchain requires Node.js 22.12+ LTS or Node.js 24+ LTS (the Vite and Rolldown engines pinned in the lockfile enforce this).

```bash
npm ci
npm test
npm run typecheck
npm run lint
npm run build
```

`npm run build` cleans `dist/`, recompiles it, and rewrites the `@/…` source aliases into portable relative imports. For a release dry run, `npm pack` runs the same clean build through `prepare` and produces `eodeluga-job-pro-0.1.0.tgz`.

## Licence

MIT. See `LICENSE`.
