# Building a processor

## Define the payload and processor

Use a narrow payload type for each processor. Keep infrastructure dependencies in the constructor so the processor is straightforward to test.

```ts
type ThumbnailPayload = {
  assetId: string
  sourceUrl: string
}

class ThumbnailProcessor extends JobProcessor<ThumbnailPayload> {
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

  public async execute(context: JobProcessorContext<ThumbnailPayload>): Promise<JobExecutionResult> {
    const result = await this.imageService.createThumbnail(context.job.payload)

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

The framework validates the outer envelope only. Check payloads before using them. A schema validator is ideal, but a type guard also works:

```ts
const isThumbnailPayload = (input: unknown): input is ThumbnailPayload => typeof input === 'object'
  && input !== null
  && typeof input.assetId === 'string'
  && typeof input.sourceUrl === 'string'
```

If the check fails, return a failed result with a stable error code such as `InvalidPayload`. Configure the processor with `failurePolicy: { action: 'fail' }` when a bad payload can never become valid later.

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
