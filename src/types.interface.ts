type JobFailurePolicy = {
  action: 'fail'
} | {
  action: 'retry'
  delaySeconds?: number
  maxRetries: number
}

type JobResult = {
  readonly status: 'completed'
} | {
  readonly errorCode: string
  readonly errorMessage: string
  readonly errorStack: string | null
  readonly status: 'failed'
}

type JobObservationLevel = 'debug' | 'error' | 'info' | 'warn'

interface JobExecutionResult {
  readonly result: JobResult
}

interface JobMessage<TPayload = unknown> {
  readonly jobId: string
  readonly payload: TPayload
  readonly processorKey: string
}

interface QueueDeliveryMetadata {
  readonly approximateReceiveCount: number
  readonly messageId: string
  readonly queueName: string
  readonly visibilityExpiresAt: Date | null
}

interface QueueMessage<TBody = unknown> {
  readonly body: TBody
  readonly delivery: QueueDeliveryMetadata
  readonly receiptHandle: string
}

interface QueueEnqueueReceipt {
  readonly messageId: string
  readonly queueName: string
  readonly visibleAt: Date
}

interface QueueDriver {
  changeMessageVisibility(input: {
    readonly receiptHandle: string
    readonly visibilityTimeoutSeconds: number
  }): Promise<void>
  deleteMessage(input: {
    readonly receiptHandle: string
  }): Promise<void>
  enqueueMessage(input: {
    readonly body: JobMessage
    readonly deadLetterQueueName?: string
    readonly delaySeconds?: number
    readonly maxReceiveCount?: number
    readonly queueName: string
  }): Promise<QueueEnqueueReceipt>
  receiveMessages(input: {
    readonly maxMessages: number
    readonly queueName: string
    readonly visibilityTimeoutSeconds?: number
  }): Promise<QueueMessage[]>
}

interface JobStateMetadata {
  readonly approximateReceiveCount: number
  readonly errorCode: string | null
  readonly errorMessage: string | null
  readonly errorStack: string | null
  readonly processorKey: string
  readonly queueMessageId: string
  readonly queueName: string
  readonly visibilityExpiresAt: Date | null
}

interface JobStateRecord<TStatus extends string = string> {
  readonly metadata: JobStateMetadata
  readonly status: TStatus
  readonly timestamp: number
}

interface JobStateStore<TStatus extends string = string> {
  append(jobId: string, record: JobStateRecord<TStatus>): Promise<void>
}

interface JobObservationInput {
  readonly correlationId: string
  readonly data?: Record<string, unknown>
  readonly eventKey: string
  readonly jobId?: string
  readonly level: JobObservationLevel
  readonly message: string
  readonly processorKey?: string
  readonly queueMessageId?: string
  readonly queueName?: string
}

interface JobObservationSink {
  append(input: JobObservationInput): Promise<void>
}

interface JobObserver {
  debug(eventKey: string, message: string, data?: Record<string, unknown>): Promise<void>
  error(eventKey: string, message: string, data?: Record<string, unknown>): Promise<void>
  info(eventKey: string, message: string, data?: Record<string, unknown>): Promise<void>
  warn(eventKey: string, message: string, data?: Record<string, unknown>): Promise<void>
}

interface JobProcessorSpec {
  readonly dependsOn?: string[]
  readonly failurePolicy: JobFailurePolicy
  readonly maxConcurrentJobs?: number
  readonly pollingMs: number
  readonly processorKey: string
  readonly queueName: string
  readonly visibilityTimeoutSeconds?: number
}

interface JobProcessorContext<TPayload = unknown> {
  readonly delivery: QueueDeliveryMetadata
  readonly job: JobMessage<TPayload>
  readonly observe: JobObserver
  readonly state: JobStateStore
}

export type {
  JobExecutionResult,
  JobFailurePolicy,
  JobMessage,
  JobObservationInput,
  JobObservationLevel,
  JobObservationSink,
  JobObserver,
  JobProcessorContext,
  JobProcessorSpec,
  JobStateMetadata,
  JobStateRecord,
  JobStateStore,
  QueueDeliveryMetadata,
  QueueDriver,
  QueueEnqueueReceipt,
  QueueMessage,
}
