# Building a processor

## Define the payload and processor

Use a narrow payload type for each processor. Keep infrastructure dependencies in the constructor so the processor is straightforward to test.

```ts
type ThumbnailPayload = {
  assetId: string
  sourceUrl: string
}

const isThumbnailPayload = (input: unknown): input is ThumbnailPayload => typeof input === 'object'
  && input !== null
  && 'assetId' in input
  && typeof input.assetId === 'string'
  && 'sourceUrl' in input
  && typeof input.sourceUrl === 'string'

class ThumbnailProcessor extends JobProcessor {
  public constructor(private readonly imageService: ImageService) {
    super(JobProcessor.createSpec({
      failurePolicy: {
        action: 'retry',
        maxRetries: 4,
      },
      maxConcurrentJobs: 4,
      pollingMs: 500,
      processorKey: 'thumbnail',
      visibilityTimeoutSeconds: 60,
    }))
  }

  public async execute(context: JobProcessorContext): Promise<JobExecutionResult> {
    const payload = context.job.payload
    if (!isThumbnailPayload(payload)) {
      return {
        result: {
          errorCode: 'InvalidPayload',
          errorMessage: 'The thumbnail payload must include an asset ID and source URL.',
          errorStack: null,
          status: 'failed',
        },
      }
    }

    const result = await this.imageService.createThumbnail(payload)

    if (!result.ok) {
      return {
        result: {
          errorCode: 'ThumbnailFailed',
          errorMessage: result.reason,
          errorStack: null,
          status: 'failed',
        },
      }
    }

    return {
      result: {
        status: 'completed',
      },
    }
  }
}
```

`JobProcessor.createSpec` derives `thumbnail-queue` from `thumbnail`. If the processor key ends with `-processor`, it removes that suffix before adding `-queue`.

## Return failures, do not throw expected errors

Return a failed result for known business failures such as invalid data, unavailable source content, or a downstream rejection. This makes the failure eligible for the processor's configured retry policy.

Thrown exceptions are treated as unexpected terminal failures. They are recorded and acknowledged so a programming defect does not create an infinite poison-message loop. Use exceptions only for conditions that should be investigated and fixed.

## Validate payloads at the edge of business logic

The processor receives its payload as `unknown` and narrows it with `isThumbnailPayload` before calling the service. A schema parser can perform the same check. If the service fetches the source URL, it also needs to enforce which sources the application allows.

The example's retry policy applies to `InvalidPayload` as well as `ThumbnailFailed`. For a queue whose failures should all be terminal, use `failurePolicy: { action: 'fail' }`.

## Chain a workflow

After success, publish the next job through the queue adapter injected into your processor or application service. Include a shared correlation value in the next payload when the business flow needs cross-stage tracing.

```ts
await queueDriver.enqueueMessage({
  body: {
    jobId: context.job.jobId,
    payload: {
      assetId: context.job.payload.assetId,
    },
    processorKey: 'publish-thumbnail',
  },
  queueName: 'publish-thumbnail-queue',
})
```

Register both processors with dependencies to catch missing stages at startup. Dependencies describe the valid graph; publishing controls runtime progression.
