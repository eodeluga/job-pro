import {
  InvalidJobMessageError,
  JobDispatchError,
} from '@/errors.js'
import type { JobDispatchOutcome } from '@/job-dispatch-outcome.interface.js'
import { createJobObserver, noopJobObservationSink } from '@/job-observation.js'
import type { JobProcessor } from '@/job-processor.js'
import type { JobProcessorRegistry } from '@/job-processor-registry.js'
import { getJobErrorDetails, hasVerboseErrors } from '@/runtime-errors.js'
import {
  JobState,
  type JobExecutionResult,
  type JobMessage,
  type JobObservationSink,
  type JobObserver,
  type JobProcessorContext,
  type JobStateMetadata,
  type JobStateRecord,
  type JobStateStore,
  type JobStatus,
  type QueueDriver,
  type QueueMessage,
} from '@/types.js'

const isRecord = (input: unknown): input is Record<string, unknown> => typeof input === 'object' && input !== null

const isJobMessage = (input: unknown): input is JobMessage<unknown> => isRecord(input)
  && Object.hasOwn(input, 'jobId')
  && typeof input.jobId === 'string'
  && input.jobId.trim().length > 0
  && Object.hasOwn(input, 'processorKey')
  && typeof input.processorKey === 'string'
  && input.processorKey.trim().length > 0
  && Object.hasOwn(input, 'payload')

const isJobExecutionResult = (input: unknown): input is JobExecutionResult => {
  if (!isRecord(input) || !isRecord(input.result)) {
    return false
  }

  const result = input.result

  return result.status === JobState.completed || (
    result.status === JobState.failed
    && typeof result.errorCode === 'string'
    && typeof result.errorMessage === 'string'
    && (result.errorStack === null || typeof result.errorStack === 'string')
  )
}

export class JobDispatcher {
  public constructor(
    private readonly registry: JobProcessorRegistry,
    private readonly queueDriver: QueueDriver,
    private readonly stateStore: JobStateStore,
    private readonly observationSink: JobObservationSink = noopJobObservationSink
  ) { }

  private buildMetadata(message: QueueMessage<JobMessage<unknown>>): JobStateMetadata {
    return {
      approximateReceiveCount: message.delivery.approximateReceiveCount,
      errorCode: null,
      errorMessage: null,
      errorStack: null,
      processorKey: message.body.processorKey,
      queueMessageId: message.delivery.messageId,
      queueName: message.delivery.queueName,
      visibilityExpiresAt: message.delivery.visibilityExpiresAt,
    }
  }

  private buildProcessorContext(message: QueueMessage<JobMessage<unknown>>): JobProcessorContext {
    return {
      delivery: message.delivery,
      job: message.body,
      observe: createJobObserver(this.observationSink, {
        correlationId: message.body.jobId,
        jobId: message.body.jobId,
        processorKey: message.body.processorKey,
        queueMessageId: message.delivery.messageId,
        queueName: message.delivery.queueName,
      }),
      state: this.stateStore,
    }
  }

  private async failDispatch(observer: JobObserver, eventKey: string, message: string, error: unknown): Promise<never> {
    const details = getJobErrorDetails(error)
    const verbose = hasVerboseErrors()

    await observer.error(eventKey, message, details)
    throw new JobDispatchError(
      verbose ? `${message}: ${details.errorMessage}` : message,
      verbose ? { cause: error } : undefined
    )
  }

  private hasRetriesRemaining(processor: JobProcessor, message: QueueMessage<JobMessage<unknown>>): boolean {
    if (processor.spec.failurePolicy.action === 'fail') {
      return false
    }

    return message.delivery.approximateReceiveCount <= processor.spec.failurePolicy.maxRetries
  }

  public async dispatch(message: QueueMessage<unknown>): Promise<JobDispatchOutcome> {
    if (!isJobMessage(message.body)) {
      throw new InvalidJobMessageError('Queued job message must contain string jobId, processorKey, and payload properties')
    }

    if (!Number.isSafeInteger(message.delivery.approximateReceiveCount) || message.delivery.approximateReceiveCount <= 0) {
      throw new InvalidJobMessageError('Queue delivery approximateReceiveCount must be a positive safe integer')
    }

    const routedMessage: QueueMessage<JobMessage<unknown>> = {
      body: message.body,
      delivery: message.delivery,
      receiptHandle: message.receiptHandle,
    }
    const processor = this.registry.get(routedMessage.body.processorKey)
    const observer = createJobObserver(this.observationSink, {
      correlationId: routedMessage.body.jobId,
      jobId: routedMessage.body.jobId,
      processorKey: routedMessage.body.processorKey,
      queueMessageId: routedMessage.delivery.messageId,
      queueName: routedMessage.delivery.queueName,
    })

    if (processor === undefined || processor.spec.queueName !== routedMessage.delivery.queueName) {
      const detail = processor === undefined
        ? `No registered processor found for key '${routedMessage.body.processorKey}'`
        : `Queue '${routedMessage.delivery.queueName}' is not owned by processor '${processor.spec.processorKey}'`

      return this.failDispatch(observer, 'dispatch.route.failed', 'Unable to route queued job', new JobDispatchError(detail))
    }

    const metadata = this.buildMetadata(routedMessage)
    const processorContext = this.buildProcessorContext(routedMessage)

    await observer.info('dispatch.routed', 'Queued job routed to processor.')

    try {
      await this.stateStore.append(routedMessage.body.jobId, {
        metadata,
        status: JobState.processing,
        timestamp: Date.now(),
      })
    } catch (error) {
      return this.failDispatch(observer, 'dispatch.processing.failed', 'Unable to mark job as processing', error)
    }

    let execution: JobExecutionResult
    let didThrow = false

    try {
      await observer.info('dispatch.execute.started', 'Processor execution started.')
      const result: unknown = await processor.execute(processorContext)
      if (!isJobExecutionResult(result)) {
        throw new JobDispatchError('Processor returned an invalid execution result')
      }

      execution = result
      const resultDetails = result.result.status === JobState.failed
        ? {
          errorCode: result.result.errorCode,
          errorMessage: result.result.errorMessage,
          errorStack: result.result.errorStack,
          status: result.result.status,
        }
        : { status: result.result.status }

      await observer.info('dispatch.execute.completed', 'Processor execution completed.', resultDetails)
    } catch (error) {
      didThrow = true
      const details = getJobErrorDetails(error)

      execution = {
        result: {
          errorCode: details.errorCode,
          errorMessage: details.errorMessage,
          errorStack: details.errorStack,
          status: JobState.failed,
        },
      }
      await observer.error('dispatch.execute.threw', 'Processor execution threw an exception.', details)
    }

    const state = this.getFinalState(execution, didThrow, processor, routedMessage, metadata)

    try {
      await this.stateStore.append(routedMessage.body.jobId, state)

      if (state.status === JobState.retryPending) {
        await this.applyRetryDelay(processor, routedMessage, observer)

        return {
          status: state.status,
        }
      }

      await this.queueDriver.deleteMessage({
        receiptHandle: routedMessage.receiptHandle,
      })
      await observer.info('dispatch.finalise.delete_succeeded', 'Queue message delete succeeded.')

      return {
        status: state.status,
      }
    } catch (error) {
      return this.failDispatch(observer, 'dispatch.finalise.failed', 'Unable to finalise dispatch', error)
    }
  }

  private async applyRetryDelay(
    processor: JobProcessor,
    message: QueueMessage<JobMessage<unknown>>,
    observer: JobObserver
  ): Promise<void> {
    if (processor.spec.failurePolicy.action !== 'retry' || processor.spec.failurePolicy.delaySeconds === undefined) {
      return
    }

    await this.queueDriver.changeMessageVisibility({
      receiptHandle: message.receiptHandle,
      visibilityTimeoutSeconds: processor.spec.failurePolicy.delaySeconds,
    })
    await observer.info('dispatch.finalise.visibility_change_succeeded', 'Retry visibility change succeeded.', {
      visibilityTimeoutSeconds: processor.spec.failurePolicy.delaySeconds,
    })
  }

  private getFinalState(
    execution: JobExecutionResult,
    didThrow: boolean,
    processor: JobProcessor,
    message: QueueMessage<JobMessage<unknown>>,
    metadata: JobStateMetadata
  ): JobStateRecord<JobStatus> {
    if (execution.result.status === JobState.completed) {
      return {
        metadata,
        status: JobState.completed,
        timestamp: Date.now(),
      }
    }

    const status = !didThrow && this.hasRetriesRemaining(processor, message)
      ? JobState.retryPending
      : JobState.failed
    const verbose = hasVerboseErrors()

    return {
      metadata: {
        ...metadata,
        errorCode: execution.result.errorCode,
        errorMessage: verbose ? execution.result.errorMessage : 'Job execution failed',
        errorStack: verbose ? execution.result.errorStack : null,
      },
      status,
      timestamp: Date.now(),
    }
  }
}

export type { JobDispatchOutcome } from '@/job-dispatch-outcome.interface.js'
