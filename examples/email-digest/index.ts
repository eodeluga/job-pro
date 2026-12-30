import {
  JobDispatcher,
  JobPoller,
  JobProcessor,
  JobProcessorRegistry,
  JobState,
  type JobExecutionResult,
  type JobMessage,
  type JobObservationInput,
  type JobObservationSink,
  type JobProcessorContext,
  type JobStateRecord,
  type JobStateStore,
  type QueueDriver,
  type QueueEnqueueReceipt,
  type QueueMessage,
} from '@/index.js'

type EmailDigestPayload = {
  recipient: string
  reportId: string
}

const isEmailDigestPayload = (input: unknown): input is EmailDigestPayload => typeof input === 'object'
  && input !== null
  && 'recipient' in input
  && typeof input.recipient === 'string'
  && 'reportId' in input
  && typeof input.reportId === 'string'

class ConsoleObservationSink implements JobObservationSink {
  public append(input: JobObservationInput): Promise<void> {
    console.log(`[${input.level}] ${input.eventKey}: ${input.message}`)

    return Promise.resolve()
  }
}

class InMemoryStateStore implements JobStateStore {
  public append(jobId: string, record: JobStateRecord): Promise<void> {
    console.log(`State for ${jobId}: ${record.status}`)

    return Promise.resolve()
  }
}

class InMemoryQueueDriver implements QueueDriver {
  private readonly inFlight = new Map<string, QueueMessage>()
  private readonly messages: QueueMessage<unknown>[] = []
  private nextMessageNumber = 1

  public changeMessageVisibility(): Promise<void> {
    return Promise.resolve()
  }

  public deleteMessage(input: { receiptHandle: string }): Promise<void> {
    if (!this.inFlight.delete(input.receiptHandle)) {
      return Promise.reject(new Error('Cannot acknowledge an unknown receipt handle'))
    }

    console.log(`Acknowledged ${input.receiptHandle}`)

    return Promise.resolve()
  }

  public enqueueMessage(input: {
    body: JobMessage
    queueName: string
  }): Promise<QueueEnqueueReceipt> {
    const messageId = `message-${this.nextMessageNumber}`
    this.nextMessageNumber += 1

    this.messages.push({
      body: input.body,
      delivery: {
        approximateReceiveCount: 1,
        messageId,
        queueName: input.queueName,
        visibilityExpiresAt: null,
      },
      receiptHandle: `receipt-${messageId}`,
    })

    return Promise.resolve({
      messageId,
      queueName: input.queueName,
      visibleAt: new Date(),
    })
  }

  public receiveMessages(input: {
    maxMessages: number
    queueName: string
  }): Promise<QueueMessage[]> {
    const matchingMessages = this.messages.filter(
      (message) => message.delivery.queueName === input.queueName
    ).slice(0, input.maxMessages)

    for (const message of matchingMessages) {
      const messageIndex = this.messages.indexOf(message)
      this.messages.splice(messageIndex, 1)
      // The example reserves deliveries until acknowledgement and omits timed redelivery.
      this.inFlight.set(message.receiptHandle, message)
    }

    return Promise.resolve(matchingMessages)
  }
}

class EmailDigestProcessor extends JobProcessor {
  public constructor() {
    super(JobProcessor.createSpec({
      failurePolicy: {
        action: 'fail',
      },
      pollingMs: 1000,
      processorKey: 'email-digest',
    }))
  }

  public async execute(context: JobProcessorContext): Promise<JobExecutionResult> {
    const payload = context.job.payload
    if (!isEmailDigestPayload(payload)) {
      return {
        result: {
          errorCode: 'InvalidPayload',
          errorMessage: 'Email digest requires a recipient and report ID.',
          errorStack: null,
          status: JobState.failed,
        },
      }
    }

    await context.observe.info('email.send.started', 'Sending report digest.')
    console.log(`Sent digest for report ${payload.reportId}`)

    return {
      result: {
        status: JobState.completed,
      },
    }
  }
}

const main = async (): Promise<void> => {
  const queueDriver = new InMemoryQueueDriver()
  const stateStore = new InMemoryStateStore()
  const observationSink = new ConsoleObservationSink()
  const registry = new JobProcessorRegistry()
  const processor = new EmailDigestProcessor()
  const dispatcher = new JobDispatcher(registry, queueDriver, stateStore, observationSink)
  const poller = new JobPoller(dispatcher, queueDriver, registry, observationSink)

  registry.register(processor)
  await queueDriver.enqueueMessage({
    body: {
      jobId: 'digest-001',
      payload: {
        recipient: 'developer@example.com',
        reportId: 'weekly-risk-report',
      },
      processorKey: processor.spec.processorKey,
    },
    queueName: processor.spec.queueName,
  })
  poller.start()

  try {
    await poller.pollOnce(processor.spec.processorKey)
  } finally {
    poller.stop()
  }
}

main().catch((error: unknown) => {
  console.error(error)
  process.exitCode = 1
})
