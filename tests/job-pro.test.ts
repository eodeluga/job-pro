import {
  JobCircuitBreaker,
  JobDispatcher,
  JobPoller,
  JobProcessor,
  JobProcessorRegistry,
  JobState,
  type JobExecutionResult,
  type JobObservationInput,
  type JobObservationSink,
  type JobProcessorContext,
  type JobProcessorSpec,
  type JobStateRecord,
  type JobStateStore,
  type QueueDriver,
  type QueueEnqueueReceipt,
  type QueueMessage,
} from '@/index.js'
import {
  describe,
  expect,
  it,
} from 'vitest'

type TestPayload = {
  reportId: string
}

type ProcessorBehaviour = 'complete' | 'fail' | 'slowComplete'

class RecordedStateStore implements JobStateStore {
  public readonly recordsByJobId = new Map<string, JobStateRecord[]>()

  public append(jobId: string, record: JobStateRecord): Promise<void> {
    const records = this.recordsByJobId.get(jobId) ?? []
    records.push(record)
    this.recordsByJobId.set(jobId, records)

    return Promise.resolve()
  }
}

class RecordedObservationSink implements JobObservationSink {
  public readonly observations: JobObservationInput[] = []

  public append(input: JobObservationInput): Promise<void> {
    this.observations.push(input)

    return Promise.resolve()
  }
}

class RecordedQueueDriver implements QueueDriver {
  public readonly deletedReceiptHandles: string[] = []
  public readonly visibilityChanges: {
    receiptHandle: string
    visibilityTimeoutSeconds: number
  }[] = []

  public changeMessageVisibility(input: {
    receiptHandle: string
    visibilityTimeoutSeconds: number
  }): Promise<void> {
    this.visibilityChanges.push(input)

    return Promise.resolve()
  }

  public deleteMessage(input: { receiptHandle: string }): Promise<void> {
    this.deletedReceiptHandles.push(input.receiptHandle)

    return Promise.resolve()
  }

  public enqueueMessage(input: {
    body: {
      jobId: string
      payload: unknown
      processorKey: string
    }
    queueName: string
  }): Promise<QueueEnqueueReceipt> {
    return Promise.resolve({
      messageId: input.body.jobId,
      queueName: input.queueName,
      visibleAt: new Date(),
    })
  }

  public receiveMessages(input: {
    maxMessages: number
    queueName: string
    visibilityTimeoutSeconds?: number
  }): Promise<QueueMessage[]> {
    return Promise.reject(new Error(`No messages are configured for '${input.queueName}'`))
  }
}

class PollableQueueDriver extends RecordedQueueDriver {
  public readonly messages: QueueMessage<unknown>[]

  public constructor(messages: QueueMessage<unknown>[]) {
    super()
    this.messages = messages
  }

  public receiveMessages(input: {
    maxMessages: number
    queueName: string
    visibilityTimeoutSeconds?: number
  }): Promise<QueueMessage[]> {
    const messages = this.messages.splice(0, input.maxMessages)

    return Promise.resolve(messages)
  }
}

class TestProcessor extends JobProcessor<TestPayload> {
  public executionCount = 0
  public maximumConcurrentExecutions = 0
  private currentExecutionCount = 0

  constructor(
    private readonly behaviour: ProcessorBehaviour,
    spec: JobProcessorSpec
  ) {
    super(spec)
  }

  public execute(context: JobProcessorContext<TestPayload>): Promise<JobExecutionResult> {
    this.executionCount += 1

    if (this.behaviour === 'fail') {
      return Promise.resolve({
        result: {
          errorCode: 'TestFailure',
          errorMessage: `Report ${context.job.payload.reportId} could not be sent`,
          errorStack: null,
          status: JobState.failed,
        },
      })
    }

    if (this.behaviour === 'slowComplete') {
      this.currentExecutionCount += 1
      this.maximumConcurrentExecutions = Math.max(this.currentExecutionCount, this.maximumConcurrentExecutions)

      return new Promise<void>((resolve) => {
        setTimeout(resolve, 10)
      }).then(() => {
        this.currentExecutionCount -= 1

        return {
          result: {
            status: JobState.completed,
          },
        }
      })
    }

    return Promise.resolve({
      result: {
        status: JobState.completed,
      },
    })
  }
}

const createProcessor = (
  behaviour: ProcessorBehaviour,
  partialSpec: Omit<JobProcessorSpec, 'processorKey' | 'queueName'>,
  processorKey = 'email-digest'
): TestProcessor => new TestProcessor(behaviour, JobProcessor.createSpec({
  ...partialSpec,
  processorKey,
}))

const createMessage = (processorKey: string, approximateReceiveCount = 1): QueueMessage<unknown> => ({
  body: {
    jobId: 'job-1',
    payload: {
      reportId: 'weekly-risk-report',
    },
    processorKey,
  },
  delivery: {
    approximateReceiveCount,
    messageId: 'message-1',
    queueName: `${processorKey}-queue`,
    visibilityExpiresAt: null,
  },
  receiptHandle: 'receipt-1',
})

describe('job-pro', () => {
  it('derives a queue name and validates an acyclic workflow when it starts', () => {
    const registry = new JobProcessorRegistry()
    const emailProcessor = createProcessor('complete', {
      dependsOn: [
        'prepare-report',
      ],
      failurePolicy: {
        action: 'fail',
      },
      pollingMs: 1000,
    })
    const reportProcessor = createProcessor('complete', {
      dependsOn: [
        'email-digest',
      ],
      failurePolicy: {
        action: 'fail',
      },
      pollingMs: 1000,
    }, 'prepare-report')

    registry.register(emailProcessor)
    registry.register(reportProcessor)

    expect(emailProcessor.spec.queueName).toBe('email-digest-queue')
    expect(() => registry.getAll()).toThrow('Processor dependency cycle detected')
  })

  it('records completion, deletes the message, and emits lifecycle observations', async () => {
    const processor = createProcessor('complete', {
      failurePolicy: {
        action: 'fail',
      },
      pollingMs: 1000,
    })
    const registry = new JobProcessorRegistry()
    const queueDriver = new RecordedQueueDriver()
    const stateStore = new RecordedStateStore()
    const observationSink = new RecordedObservationSink()
    const dispatcher = new JobDispatcher(registry, queueDriver, stateStore, observationSink)

    registry.register(processor)

    await dispatcher.dispatch(createMessage(processor.spec.processorKey))

    expect(stateStore.recordsByJobId.get('job-1')?.map((record) => record.status)).toEqual([
      JobState.processing,
      JobState.completed,
    ])
    expect(queueDriver.deletedReceiptHandles).toEqual([
      'receipt-1',
    ])
    expect(observationSink.observations.map((observation) => observation.eventKey)).toEqual([
      'dispatch.routed',
      'dispatch.execute.started',
      'dispatch.execute.completed',
      'dispatch.finalise.delete_succeeded',
    ])
  })

  it('retains failed messages for the configured retry attempts and changes visibility', async () => {
    const processor = createProcessor('fail', {
      failurePolicy: {
        action: 'retry',
        delaySeconds: 30,
        maxRetries: 2,
      },
      pollingMs: 1000,
    })
    const registry = new JobProcessorRegistry()
    const queueDriver = new RecordedQueueDriver()
    const stateStore = new RecordedStateStore()
    const dispatcher = new JobDispatcher(registry, queueDriver, stateStore)

    registry.register(processor)

    await dispatcher.dispatch(createMessage(processor.spec.processorKey))

    expect(stateStore.recordsByJobId.get('job-1')?.map((record) => record.status)).toEqual([
      JobState.processing,
      JobState.retryPending,
    ])
    expect(queueDriver.deletedReceiptHandles).toEqual([])
    expect(queueDriver.visibilityChanges).toEqual([
      {
        receiptHandle: 'receipt-1',
        visibilityTimeoutSeconds: 30,
      },
    ])
  })

  it('opens, probes, and closes a circuit for an unhealthy processor', () => {
    let currentTime = new Date('2026-09-13T12:00:00.000Z')
    const circuitBreaker = new JobCircuitBreaker({
      backoffMultiplier: 2,
      failureThreshold: 1,
      halfOpenMaxMessages: 1,
      maxOpenMs: 120,
      openMs: 20,
      windowMs: 1000,
    }, () => currentTime)

    expect(circuitBreaker.beforePoll('email-digest').shouldPoll).toBe(true)
    expect(circuitBreaker.recordFailure('email-digest')).toBe('open')
    expect(circuitBreaker.beforePoll('email-digest').shouldPoll).toBe(false)

    currentTime = new Date('2026-09-13T12:00:00.021Z')

    expect(circuitBreaker.beforePoll('email-digest').transition).toBe('half_open')
    expect(circuitBreaker.recordSuccess('email-digest')).toBe('closed')
    expect(circuitBreaker.getObservability('email-digest').circuitState).toBe('closed')
  })

  it('polls each registered processor queue through the dispatcher', async () => {
    const processor = createProcessor('complete', {
      failurePolicy: {
        action: 'fail',
      },
      pollingMs: 1000,
    })
    const registry = new JobProcessorRegistry()
    const queueDriver = new PollableQueueDriver([
      createMessage(processor.spec.processorKey),
    ])
    const stateStore = new RecordedStateStore()
    const observationSink = new RecordedObservationSink()
    const dispatcher = new JobDispatcher(registry, queueDriver, stateStore, observationSink)
    const poller = new JobPoller(dispatcher, queueDriver, registry, observationSink)

    registry.register(processor)
    poller.start()

    await poller.pollOnce(processor.spec.processorKey)

    poller.stop()

    expect(processor.executionCount).toBe(1)
    expect(poller.getObservability().pollers[0]?.totalMessagesReceived).toBe(1)
    expect(observationSink.observations[0]?.eventKey).toBe('queue.receive.message_received')
  })

  it('executes a received batch up to the processor concurrency limit', async () => {
    const processor = createProcessor('slowComplete', {
      failurePolicy: {
        action: 'fail',
      },
      maxConcurrentJobs: 2,
      pollingMs: 1000,
    })
    const registry = new JobProcessorRegistry()
    const queueDriver = new PollableQueueDriver([
      createMessage(processor.spec.processorKey),
      createMessage(processor.spec.processorKey),
    ])
    const stateStore = new RecordedStateStore()
    const dispatcher = new JobDispatcher(registry, queueDriver, stateStore)
    const poller = new JobPoller(dispatcher, queueDriver, registry, undefined, {
      maxMessages: 2,
    })

    registry.register(processor)
    poller.start()

    await poller.pollOnce(processor.spec.processorKey)

    poller.stop()

    expect(processor.maximumConcurrentExecutions).toBe(2)
  })

  it('validates the broker message shape before executing a processor', async () => {
    const processor = createProcessor('complete', {
      failurePolicy: {
        action: 'fail',
      },
      pollingMs: 1000,
    })
    const registry = new JobProcessorRegistry()
    const dispatcher = new JobDispatcher(registry, new RecordedQueueDriver(), new RecordedStateStore())

    registry.register(processor)

    const invalidMessage = {
      processorKey: processor.spec.processorKey,
      payload: {
        reportId: 'weekly-risk-report',
      },
    }

    await expect(dispatcher.dispatch({
      ...createMessage(processor.spec.processorKey),
      body: invalidMessage,
    })).rejects.toThrow('jobId')
    expect(processor.executionCount).toBe(0)
  })
})
