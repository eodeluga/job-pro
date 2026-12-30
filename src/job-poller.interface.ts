import type { JobCircuitBreakerConfig, JobCircuitBreakerObservability } from '@/job-circuit-breaker.js'

interface QueuePollerObservability extends JobCircuitBreakerObservability {
  readonly isExecuting: boolean
  readonly isRunning: boolean
  readonly lastErrorMessage: string | null
  readonly lastFinishedAt: Date | null
  readonly lastPolledAt: Date | null
  readonly lastReceivedMessageCount: number
  readonly pollingMs: number
  readonly processorKey: string
  readonly queueName: string
  readonly totalMessagesReceived: number
  readonly visibilityTimeoutSeconds: number | null
}

interface JobPollingObservability {
  readonly activePollerCount: number
  readonly isRunning: boolean
  readonly pollerCount: number
  readonly pollers: QueuePollerObservability[]
}

interface JobPollerOptions {
  readonly circuitBreaker?: JobCircuitBreakerConfig
  readonly maxMessages?: number
}

export type {
  JobPollerOptions,
  JobPollingObservability,
  QueuePollerObservability,
}
