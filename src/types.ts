const JobState = {
  completed: 'completed',
  failed: 'failed',
  pending: 'pending',
  processing: 'processing',
  retryPending: 'retry_pending',
} as const

type JobStatus = typeof JobState[keyof typeof JobState]

export {
  JobState,
  type JobStatus,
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
} from '@/types.interface.js'
