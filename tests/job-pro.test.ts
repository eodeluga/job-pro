import {
  JobCircuitBreaker,
  JobDispatchError,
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
  afterEach,
  describe,
  expect,
  it,
  vi,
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
  afterEach(() => {
    vi.unstubAllEnvs()
  })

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

  it('waits for the whole batch after a dispatch rejection, including across a restart', async () => {
    const processor = createProcessor('complete', { failurePolicy: { action: 'fail' }, pollingMs: 1000 })
    const registry = new JobProcessorRegistry()
    const message = createMessage(processor.spec.processorKey)
    const queueDriver = new PollableQueueDriver([{ ...message, body: null }, message, message])
    const receive = vi.spyOn(queueDriver, 'receiveMessages')
    const dispatcher = new JobDispatcher(registry, queueDriver, new RecordedStateStore())
    const poller = new JobPoller(dispatcher, queueDriver, registry, undefined, { maxMessages: 2 })
    let finish: (result: JobExecutionResult) => void = () => {}
    const pending = new Promise<JobExecutionResult>((resolve) => {
      finish = resolve
    })
    const completedResult = { result: { status: JobState.completed } }
    vi.spyOn(processor, 'execute').mockReturnValueOnce(pending).mockResolvedValue(completedResult)
    registry.register(processor)
    poller.start()

    const firstPoll = expect(poller.pollOnce(processor.spec.processorKey)).rejects.toThrow('Queue receive or dispatch failed.')
    try {
      await new Promise<void>((resolve) => { setImmediate(resolve) })
      expect(poller.getObservability().pollers[0]?.isExecuting).toBe(true)

      poller.start()
      await poller.pollOnce(processor.spec.processorKey)

      expect(receive).toHaveBeenCalledTimes(1)
    } finally {
      finish(completedResult)
      poller.stop()
      await firstPoll
    }

    await poller.pollOnce(processor.spec.processorKey)
    expect(receive).toHaveBeenCalledTimes(2)
  })

  it('reopens a half-open circuit when a batch contains a success and a failure', async () => {
    const processor = createProcessor('complete', { failurePolicy: { action: 'fail' }, pollingMs: 1000 })
    const registry = new JobProcessorRegistry()
    const message = createMessage(processor.spec.processorKey)
    const queueDriver = new PollableQueueDriver([message])
    const dispatcher = new JobDispatcher(registry, queueDriver, new RecordedStateStore())
    const poller = new JobPoller(dispatcher, queueDriver, registry, undefined, {
      circuitBreaker: {
        backoffMultiplier: 2,
        failureThreshold: 1,
        halfOpenMaxMessages: 2,
        maxOpenMs: 1000,
        openMs: 10,
        windowMs: 1000,
      },
      maxMessages: 2,
    })
    const failedResult = {
      result: {
        errorCode: 'TestFailure',
        errorMessage: 'Test processor failed',
        errorStack: null,
        status: JobState.failed,
      },
    }
    vi.spyOn(processor, 'execute')
      .mockResolvedValueOnce(failedResult)
      .mockResolvedValueOnce({ result: { status: JobState.completed } })
      .mockResolvedValueOnce(failedResult)
    registry.register(processor)
    vi.useFakeTimers()
    vi.setSystemTime(0)
    poller.start()

    try {
      await poller.pollOnce(processor.spec.processorKey)
      expect(poller.getObservability().pollers[0]?.circuitState).toBe('open')

      queueDriver.messages.push(message, message)
      vi.setSystemTime(10)
      await poller.pollOnce(processor.spec.processorKey)

      expect(poller.getObservability().pollers[0]).toMatchObject({
        circuitNextRetryAt: new Date(30),
        circuitState: 'open',
      })
    } finally {
      poller.stop()
      vi.useRealTimers()
    }
  })

  it.each([0, 1.5, Number.NaN, Number.POSITIVE_INFINITY])('rejects an invalid receive count of %s', async (receiveCount) => {
    const processor = createProcessor('complete', { failurePolicy: { action: 'fail' }, pollingMs: 1000 })
    const registry = new JobProcessorRegistry()
    const queueDriver = new RecordedQueueDriver()
    const stateStore = new RecordedStateStore()
    const dispatcher = new JobDispatcher(registry, queueDriver, stateStore)

    registry.register(processor)

    await expect(dispatcher.dispatch(createMessage(processor.spec.processorKey, receiveCount)))
      .rejects.toThrow('approximateReceiveCount')
    expect(processor.executionCount).toBe(0)
    expect(stateStore.recordsByJobId.size).toBe(0)
    expect(queueDriver.deletedReceiptHandles).toEqual([])
  })

  it('makes an invalid processor result terminal under a retry policy', async () => {
    const processor = createProcessor('complete', {
      failurePolicy: { action: 'retry', maxRetries: 3 },
      pollingMs: 1000,
    })
    const registry = new JobProcessorRegistry()
    const queueDriver = new RecordedQueueDriver()
    const stateStore = new RecordedStateStore()
    const dispatcher = new JobDispatcher(registry, queueDriver, stateStore)

    // JavaScript processors can return values outside the TypeScript contract.
    vi.spyOn(processor, 'execute').mockResolvedValue({ result: null } as unknown as JobExecutionResult)
    registry.register(processor)

    await expect(dispatcher.dispatch(createMessage(processor.spec.processorKey))).resolves.toEqual({ status: JobState.failed })
    expect(stateStore.recordsByJobId.get('job-1')?.map((record) => record.status)).toEqual([
      JobState.processing,
      JobState.failed,
    ])
    expect(queueDriver.deletedReceiptHandles).toEqual(['receipt-1'])
  })

  it.each([Number.NaN, 0.5, 2_147_483_648])('rejects an unusable polling interval of %s ms', (pollingMs) => {
    const processor = createProcessor('complete', { failurePolicy: { action: 'fail' }, pollingMs })
    const registry = new JobProcessorRegistry()

    expect(() => registry.register(processor)).toThrow('pollingMs')
  })

  it.each([undefined, '1', 'TRUE'])('keeps full processor failure telemetry with verbose errors set to %s', async (setting) => {
    vi.stubEnv('JOBPRO_VERBOSE_ERRORS', setting)
    const processor = createProcessor('complete', { failurePolicy: { action: 'fail' }, pollingMs: 1000 })
    const registry = new JobProcessorRegistry()
    const queueDriver = new RecordedQueueDriver()
    const observationSink = new RecordedObservationSink()
    const stateStore = new RecordedStateStore()
    const dispatcher = new JobDispatcher(registry, queueDriver, stateStore, observationSink)
    const error = new Error('Full processor diagnostics')
    vi.spyOn(processor, 'execute').mockRejectedValue(error)
    registry.register(processor)

    await expect(dispatcher.dispatch(createMessage(processor.spec.processorKey))).resolves.toEqual({ status: JobState.failed })

    const state = stateStore.recordsByJobId.get('job-1')?.at(-1)
    expect(state?.metadata.errorMessage).toBe(setting === undefined ? 'Job execution failed' : error.message)
    expect(state?.metadata.errorStack).toBe(setting === undefined ? null : error.stack)
    expect(observationSink.observations.find((event) => event.eventKey === 'dispatch.execute.threw')?.data).toMatchObject({
      errorMessage: error.message,
      errorStack: error.stack,
    })
  })

  it.each([undefined, 'true'])('exposes the state-store error cause only with verbose errors set to %s', async (setting) => {
    vi.stubEnv('JOBPRO_VERBOSE_ERRORS', setting)
    const processor = createProcessor('complete', { failurePolicy: { action: 'fail' }, pollingMs: 1000 })
    const registry = new JobProcessorRegistry()
    const observationSink = new RecordedObservationSink()
    const stateStore = new RecordedStateStore()
    const error = new Error('Full state-store diagnostics')
    vi.spyOn(stateStore, 'append').mockRejectedValue(error)
    registry.register(processor)

    const dispatcher = new JobDispatcher(registry, new RecordedQueueDriver(), stateStore, observationSink)
    const failure = await dispatcher.dispatch(createMessage(processor.spec.processorKey)).catch((reason: unknown) => reason)

    expect(failure).toBeInstanceOf(JobDispatchError)
    if (setting === undefined) {
      expect(failure).toMatchObject({ message: 'Unable to mark job as processing' })
      expect(failure).not.toHaveProperty('cause')
    } else {
      expect(failure).toHaveProperty('cause', error)
      expect(failure).toHaveProperty('message', expect.stringContaining(error.message))
    }

    expect(observationSink.observations.find((event) => event.eventKey === 'dispatch.processing.failed')?.data).toMatchObject({
      errorMessage: error.message,
      errorStack: error.stack,
    })
  })

  it('redacts queue receive errors in the polling API and health but sends details to telemetry', async () => {
    vi.stubEnv('JOBPRO_VERBOSE_ERRORS', undefined)
    const processor = createProcessor('complete', { failurePolicy: { action: 'fail' }, pollingMs: 1000 })
    const registry = new JobProcessorRegistry()
    const queueDriver = new RecordedQueueDriver()
    const observationSink = new RecordedObservationSink()
    const dispatcher = new JobDispatcher(registry, queueDriver, new RecordedStateStore(), observationSink)
    const poller = new JobPoller(dispatcher, queueDriver, registry, observationSink)
    const error = new Error('Full queue receive diagnostics')
    vi.spyOn(queueDriver, 'receiveMessages').mockRejectedValue(error)
    registry.register(processor)
    poller.start()

    try {
      await expect(poller.pollOnce(processor.spec.processorKey)).rejects.toThrow('Queue receive or dispatch failed.')
      expect(poller.getObservability().pollers[0]?.lastErrorMessage).toBe('Queue receive or dispatch failed.')
      expect(observationSink.observations.find((event) => event.eventKey === 'queue.receive.failed')?.data).toMatchObject({
        errorMessage: error.message,
        errorStack: error.stack,
      })
    } finally {
      poller.stop()
    }
  })
})
