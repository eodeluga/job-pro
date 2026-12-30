import type {
  JobCircuitBreakerConfig,
  JobCircuitBreakerDecision,
  JobCircuitBreakerObservability,
  JobCircuitBreakerState,
} from '@/job-circuit-breaker.interface.js'

type JobCircuitBreakerRecord = {
  failureTimestamps: number[]
  lastFailureAt: number | null
  nextRetryAt: number | null
  openMs: number
  openedAt: number | null
  probeInFlight: boolean
  state: JobCircuitBreakerState
}

const maximumDateTimestamp = 8_640_000_000_000_000

export class JobCircuitBreaker {
  private readonly recordsByProcessorKey = new Map<string, JobCircuitBreakerRecord>()

  public constructor(
    private readonly config: JobCircuitBreakerConfig,
    private readonly now: () => Date = () => new Date()
  ) {
    if (!Number.isSafeInteger(config.failureThreshold) || config.failureThreshold <= 0) {
      throw new Error('Circuit breaker failureThreshold must be a positive safe integer')
    }

    if (!Number.isSafeInteger(config.halfOpenMaxMessages) || config.halfOpenMaxMessages <= 0) {
      throw new Error('Circuit breaker halfOpenMaxMessages must be a positive safe integer')
    }

    const durations = [config.maxOpenMs, config.openMs, config.windowMs]
    if (durations.some((duration) => !Number.isFinite(duration) || duration <= 0 || duration > maximumDateTimestamp)) {
      throw new Error('Circuit breaker time durations must be positive and valid for date arithmetic')
    }

    if (config.openMs > config.maxOpenMs) {
      throw new Error('Circuit breaker openMs must be less than or equal to maxOpenMs')
    }

    if (!Number.isFinite(config.backoffMultiplier) || config.backoffMultiplier < 1) {
      throw new Error('Circuit breaker backoffMultiplier must be a finite number greater than or equal to 1')
    }
  }

  private buildObservability(record: JobCircuitBreakerRecord): JobCircuitBreakerObservability {
    return {
      circuitEnabled: true,
      circuitFailureCount: record.failureTimestamps.length,
      circuitFailureThreshold: this.config.failureThreshold,
      circuitLastFailureAt: record.lastFailureAt === null ? null : new Date(record.lastFailureAt),
      circuitNextRetryAt: record.nextRetryAt === null ? null : new Date(record.nextRetryAt),
      circuitOpenedAt: record.openedAt === null ? null : new Date(record.openedAt),
      circuitState: record.state,
      circuitWindowMs: this.config.windowMs,
    }
  }

  private getOrCreateRecord(processorKey: string): JobCircuitBreakerRecord {
    const existingRecord = this.recordsByProcessorKey.get(processorKey)

    if (existingRecord !== undefined) {
      return existingRecord
    }

    const record: JobCircuitBreakerRecord = {
      failureTimestamps: [],
      lastFailureAt: null,
      nextRetryAt: null,
      openMs: this.config.openMs,
      openedAt: null,
      probeInFlight: false,
      state: 'closed',
    }

    this.recordsByProcessorKey.set(processorKey, record)

    return record
  }

  private pruneFailures(record: JobCircuitBreakerRecord, timestamp: number): void {
    const lowerBound = timestamp - this.config.windowMs
    record.failureTimestamps = record.failureTimestamps.filter(
      (failureTimestamp) => failureTimestamp >= lowerBound
    )
  }

  private transitionToClosed(record: JobCircuitBreakerRecord): void {
    record.failureTimestamps = []
    record.lastFailureAt = null
    record.nextRetryAt = null
    record.openMs = this.config.openMs
    record.openedAt = null
    record.probeInFlight = false
    record.state = 'closed'
  }

  private transitionToHalfOpen(record: JobCircuitBreakerRecord): void {
    record.nextRetryAt = null
    record.probeInFlight = false
    record.state = 'half_open'
  }

  private transitionToOpen(record: JobCircuitBreakerRecord, timestamp: number, useBackoff: boolean): void {
    const openMs = useBackoff
      ? Math.min(Math.round(record.openMs * this.config.backoffMultiplier), this.config.maxOpenMs)
      : this.config.openMs

    record.nextRetryAt = Math.min(timestamp + openMs, maximumDateTimestamp)
    record.openMs = openMs
    record.openedAt = timestamp
    record.probeInFlight = false
    record.state = 'open'
  }

  public beforePoll(processorKey: string): JobCircuitBreakerDecision {
    const timestamp = this.now().getTime()
    const record = this.getOrCreateRecord(processorKey)

    this.pruneFailures(record, timestamp)

    if (record.state === 'open') {
      if (record.nextRetryAt === null || timestamp < record.nextRetryAt) {
        return {
          observability: this.buildObservability(record),
          shouldPoll: false,
          transition: null,
        }
      }

      this.transitionToHalfOpen(record)
    }

    if (record.state === 'half_open' && record.probeInFlight) {
      return {
        observability: this.buildObservability(record),
        shouldPoll: false,
        transition: null,
      }
    }

    if (record.state === 'half_open') {
      record.probeInFlight = true
    }

    return {
      observability: this.buildObservability(record),
      shouldPoll: true,
      transition: record.state === 'half_open' ? 'half_open' : null,
    }
  }

  public getHalfOpenMaxMessages(): number {
    return this.config.halfOpenMaxMessages
  }

  public getObservability(processorKey: string): JobCircuitBreakerObservability {
    const record = this.getOrCreateRecord(processorKey)

    this.pruneFailures(record, this.now().getTime())

    return this.buildObservability(record)
  }

  public recordEmptyPoll(processorKey: string): JobCircuitBreakerState | null {
    const record = this.getOrCreateRecord(processorKey)

    if (record.state !== 'half_open') {
      return null
    }

    record.probeInFlight = false

    return null
  }

  public recordFailure(processorKey: string): JobCircuitBreakerState | null {
    const timestamp = this.now().getTime()
    const record = this.getOrCreateRecord(processorKey)

    this.pruneFailures(record, timestamp)
    record.failureTimestamps.push(timestamp)
    record.lastFailureAt = timestamp

    if (record.state === 'half_open') {
      this.transitionToOpen(record, timestamp, true)

      return 'open'
    }

    if (record.state === 'closed' && record.failureTimestamps.length >= this.config.failureThreshold) {
      this.transitionToOpen(record, timestamp, false)

      return 'open'
    }

    return null
  }

  public recordSuccess(processorKey: string): JobCircuitBreakerState | null {
    const record = this.getOrCreateRecord(processorKey)

    if (record.state !== 'half_open') {
      return null
    }

    this.transitionToClosed(record)

    return 'closed'
  }
}

export type {
  JobCircuitBreakerConfig,
  JobCircuitBreakerDecision,
  JobCircuitBreakerObservability,
  JobCircuitBreakerState,
} from '@/job-circuit-breaker.interface.js'
