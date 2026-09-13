import {
  JobCircuitBreaker,
  type JobCircuitBreakerConfig,
  type JobCircuitBreakerObservability,
  type JobCircuitBreakerState,
} from '@/job-circuit-breaker.js'
import type { JobDispatchOutcome } from '@/job-dispatcher.js'
import { JobDispatcher } from '@/job-dispatcher.js'
import { appendBestEffort, noopJobObservationSink } from '@/job-observation.js'
import type { JobProcessor } from '@/job-processor.js'
import { JobProcessorRegistry } from '@/job-processor-registry.js'
import {
  JobState,
  type JobObservationSink,
  type QueueDriver,
} from '@/types.js'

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

type QueuePoller = {
  isExecuting: boolean
  intervalRef: ReturnType<typeof setInterval> | undefined
  lastErrorMessage: string | null
  lastFinishedAt: Date | null
  lastPolledAt: Date | null
  lastReceivedMessageCount: number
  processor: JobProcessor
  totalMessagesReceived: number
}

const defaultCircuitObservability: JobCircuitBreakerObservability = {
  circuitEnabled: false,
  circuitFailureCount: 0,
  circuitFailureThreshold: null,
  circuitLastFailureAt: null,
  circuitNextRetryAt: null,
  circuitOpenedAt: null,
  circuitState: 'closed',
  circuitWindowMs: null,
}

class JobPoller {
  private circuitBreaker?: JobCircuitBreaker
  private readonly maxMessages: number
  private readonly pollersByProcessorKey = new Map<string, QueuePoller>()

  public constructor(
    private readonly dispatcher: JobDispatcher,
    private readonly queueDriver: QueueDriver,
    private readonly registry: JobProcessorRegistry,
    private readonly observationSink: JobObservationSink = noopJobObservationSink,
    options: JobPollerOptions = {}
  ) {
    this.maxMessages = options.maxMessages ?? 1

    if (this.maxMessages <= 0) {
      throw new Error('maxMessages must be greater than zero')
    }

    if (options.circuitBreaker !== undefined) {
      this.circuitBreaker = new JobCircuitBreaker(options.circuitBreaker)
    }
  }

  private appendCircuitObservation(
    poller: QueuePoller,
    eventKey: 'circuit.closed' | 'circuit.half_opened' | 'circuit.opened' | 'circuit.poll_skipped',
    message: string
  ): Promise<void> {
    const observability = this.getCircuitObservability(poller.processor.spec.processorKey)

    return appendBestEffort(this.observationSink, {
      correlationId: `processor:${poller.processor.spec.processorKey}`,
      data: {
        circuitFailureCount: observability.circuitFailureCount,
        circuitFailureThreshold: observability.circuitFailureThreshold,
        circuitState: observability.circuitState,
        circuitWindowMs: observability.circuitWindowMs,
      },
      eventKey,
      level: eventKey === 'circuit.poll_skipped' ? 'warn' : 'info',
      message,
      processorKey: poller.processor.spec.processorKey,
      queueName: poller.processor.spec.queueName,
    })
  }

  private createPoller(processor: JobProcessor): QueuePoller {
    return {
      isExecuting: false,
      intervalRef: undefined,
      lastErrorMessage: null,
      lastFinishedAt: null,
      lastPolledAt: null,
      lastReceivedMessageCount: 0,
      processor,
      totalMessagesReceived: 0,
    }
  }

  private getCircuitObservability(processorKey: string): JobCircuitBreakerObservability {
    return this.circuitBreaker?.getObservability(processorKey) ?? defaultCircuitObservability
  }

  private getMaxMessages(poller: QueuePoller, circuitState: JobCircuitBreakerState): number {
    const configuredMaximum = poller.processor.spec.maxConcurrentJobs ?? this.maxMessages
    const maximum = Math.min(this.maxMessages, configuredMaximum)

    if (circuitState !== 'half_open' || this.circuitBreaker === undefined) {
      return maximum
    }

    return Math.min(maximum, this.circuitBreaker.getHalfOpenMaxMessages())
  }

  private async handleCircuitTransition(
    poller: QueuePoller,
    transition: JobCircuitBreakerState | null
  ): Promise<void> {
    if (transition === null) {
      return
    }

    if (transition === 'open') {
      await this.appendCircuitObservation(poller, 'circuit.opened', 'Processor circuit opened after repeated failures.')

      return
    }

    if (transition === 'half_open') {
      await this.appendCircuitObservation(poller, 'circuit.half_opened', 'Processor circuit moved to half-open.')

      return
    }

    await this.appendCircuitObservation(poller, 'circuit.closed', 'Processor circuit closed after a successful probe.')
  }

  private async recordDispatchOutcome(poller: QueuePoller, outcome: JobDispatchOutcome): Promise<void> {
    if (this.circuitBreaker === undefined) {
      return
    }

    const transition = outcome.status === JobState.completed
      ? this.circuitBreaker.recordSuccess(poller.processor.spec.processorKey)
      : this.circuitBreaker.recordFailure(poller.processor.spec.processorKey)

    await this.handleCircuitTransition(poller, transition)
  }

  private async dispatchMessages(poller: QueuePoller, maxMessages: number): Promise<void> {
    const messages = await this.queueDriver.receiveMessages({
      maxMessages,
      queueName: poller.processor.spec.queueName,
      ...(poller.processor.spec.visibilityTimeoutSeconds === undefined
        ? {}
        : { visibilityTimeoutSeconds: poller.processor.spec.visibilityTimeoutSeconds }),
    })

    poller.lastErrorMessage = null
    poller.lastPolledAt = new Date()
    poller.lastReceivedMessageCount = messages.length
    poller.totalMessagesReceived += messages.length

    if (messages.length === 0 && this.circuitBreaker !== undefined) {
      await this.handleCircuitTransition(
        poller,
        this.circuitBreaker.recordEmptyPoll(poller.processor.spec.processorKey)
      )

      return
    }

    await Promise.all(messages.map(async (message) => {
      await appendBestEffort(this.observationSink, {
        correlationId: message.delivery.messageId,
        eventKey: 'queue.receive.message_received',
        level: 'info',
        message: 'Queue message received.',
        queueMessageId: message.delivery.messageId,
        queueName: message.delivery.queueName,
      })
      const outcome = await this.dispatcher.dispatch(message)

      await this.recordDispatchOutcome(poller, outcome)
    }))
  }

  private getPoller(processorKey: string): QueuePoller {
    const poller = this.pollersByProcessorKey.get(processorKey)

    if (poller === undefined) {
      throw new Error(`No poller found for processor '${processorKey}'`)
    }

    return poller
  }

  public getObservability(): JobPollingObservability {
    const pollers = Array.from(this.pollersByProcessorKey.values()).map((poller) => {
      const circuitObservability = this.getCircuitObservability(poller.processor.spec.processorKey)

      return {
        ...circuitObservability,
        isExecuting: poller.isExecuting,
        isRunning: poller.intervalRef !== undefined,
        lastErrorMessage: poller.lastErrorMessage,
        lastFinishedAt: poller.lastFinishedAt,
        lastPolledAt: poller.lastPolledAt,
        lastReceivedMessageCount: poller.lastReceivedMessageCount,
        pollingMs: poller.processor.spec.pollingMs,
        processorKey: poller.processor.spec.processorKey,
        queueName: poller.processor.spec.queueName,
        totalMessagesReceived: poller.totalMessagesReceived,
        visibilityTimeoutSeconds: poller.processor.spec.visibilityTimeoutSeconds ?? null,
      }
    })

    return {
      activePollerCount: pollers.filter((poller) => poller.isRunning).length,
      isRunning: pollers.some((poller) => poller.isRunning),
      pollerCount: pollers.length,
      pollers,
    }
  }

  public async pollOnce(processorKey: string): Promise<void> {
    const poller = this.getPoller(processorKey)

    if (poller.isExecuting) {
      return
    }

    poller.isExecuting = true

    try {
      const decision = this.circuitBreaker?.beforePoll(processorKey)

      if (decision !== undefined) {
        await this.handleCircuitTransition(poller, decision.transition)

        if (!decision.shouldPoll) {
          await this.appendCircuitObservation(poller, 'circuit.poll_skipped', 'Processor circuit is open, skipping queue poll.')

          return
        }
      }

      await this.dispatchMessages(
        poller,
        this.getMaxMessages(poller, decision?.observability.circuitState ?? 'closed')
      )
    } catch (error) {
      poller.lastErrorMessage = error instanceof Error ? error.message : 'Unknown polling error'
      const transition = this.circuitBreaker?.recordFailure(processorKey) ?? null

      await this.handleCircuitTransition(poller, transition)
      await appendBestEffort(this.observationSink, {
        correlationId: `queue:${poller.processor.spec.queueName}`,
        eventKey: 'queue.receive.failed',
        level: 'error',
        message: 'Queue receive or dispatch failed.',
        processorKey,
        queueName: poller.processor.spec.queueName,
      })
      throw error
    } finally {
      poller.isExecuting = false
      poller.lastFinishedAt = new Date()
    }
  }

  public start(): JobPollingObservability {
    this.stop()
    this.pollersByProcessorKey.clear()

    for (const processor of this.registry.getAll()) {
      const poller = this.createPoller(processor)

      poller.intervalRef = setInterval(() => {
        this.pollOnce(processor.spec.processorKey).catch((error: unknown) => {
          console.error(`[job-pro] polling failed for '${processor.spec.processorKey}'`, error)
        })
      }, processor.spec.pollingMs)
      poller.intervalRef.unref?.()
      this.pollersByProcessorKey.set(processor.spec.processorKey, poller)
    }

    return this.getObservability()
  }

  public stop(): JobPollingObservability {
    for (const poller of this.pollersByProcessorKey.values()) {
      if (poller.intervalRef !== undefined) {
        clearInterval(poller.intervalRef)
        poller.intervalRef = undefined
      }
    }

    return this.getObservability()
  }
}

export {
  JobPoller,
  type JobPollerOptions,
  type JobPollingObservability,
  type QueuePollerObservability,
}
