import {
  InvalidJobMessageError,
  JobDispatchError,
} from '@/errors.js'
import { createJobObserver, noopJobObservationSink } from '@/job-observation.js'
import type { JobProcessor } from '@/job-processor.js'
import { JobProcessorRegistry } from '@/job-processor-registry.js'
import {
  JobState,
  type JobExecutionResult,
  type JobMessage,
  type JobObservationSink,
  type JobProcessorContext,
  type JobStateMetadata,
  type JobStateRecord,
  type JobStateStore,
  type JobStatus,
  type QueueDriver,
  type QueueMessage,
} from '@/types.js'

interface JobDispatchOutcome {
  readonly status: JobStatus
}

type JobExecutionFailure = {
  readonly errorCode: string
  readonly errorMessage: string
  readonly errorStack: string | null
  readonly status: 'failed'
}

const isRecord = (input: unknown): input is Record<string, unknown> => typeof input === 'object' && input !== null

const isJobMessage = (input: unknown): input is JobMessage<unknown> => isRecord(input)
  && typeof input.jobId === 'string'
  && typeof input.processorKey === 'string'
  && Object.hasOwn(input, 'payload')

class JobDispatcher {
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

  private getProcessor(processorKey: string): JobProcessor {
    const processor = this.registry.get(processorKey)

    if (processor === undefined) {
      throw new JobDispatchError(`No registered processor found for key '${processorKey}'`)
    }

    return processor
  }

  private getExecutionFailure(error: unknown): JobExecutionFailure {
    if (error instanceof Error) {
      return {
        errorCode: error.name,
        errorMessage: error.message,
        errorStack: error.stack ?? null,
        status: JobState.failed,
      }
    }

    return {
      errorCode: 'UnknownError',
      errorMessage: 'Unknown job execution error',
      errorStack: null,
      status: JobState.failed,
    }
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

    const routedMessage: QueueMessage<JobMessage<unknown>> = {
      body: message.body,
      delivery: message.delivery,
      receiptHandle: message.receiptHandle,
    }
    const processor = this.getProcessor(routedMessage.body.processorKey)

    if (processor.spec.queueName !== routedMessage.delivery.queueName) {
      throw new JobDispatchError(
        `Queue '${routedMessage.delivery.queueName}' is not owned by processor '${processor.spec.processorKey}'`
      )
    }

    const observer = createJobObserver(this.observationSink, {
      correlationId: routedMessage.body.jobId,
      jobId: routedMessage.body.jobId,
      processorKey: processor.spec.processorKey,
      queueMessageId: routedMessage.delivery.messageId,
      queueName: routedMessage.delivery.queueName,
    })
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
      throw new JobDispatchError(`Unable to mark job '${routedMessage.body.jobId}' as processing: ${String(error)}`)
    }

    let execution: JobExecutionResult
    let didThrow = false

    try {
      await observer.info('dispatch.execute.started', 'Processor execution started.')
      execution = await processor.execute(processorContext)
      await observer.info('dispatch.execute.completed', 'Processor execution completed.', {
        status: execution.result.status,
      })
    } catch (error) {
      didThrow = true
      const executionFailure = this.getExecutionFailure(error)
      execution = {
        result: executionFailure,
      }
      await observer.error('dispatch.execute.threw', 'Processor execution threw an exception.', {
        errorCode: executionFailure.errorCode,
        errorMessage: executionFailure.errorMessage,
      })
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
      throw new JobDispatchError(`Unable to finalise dispatch for job '${routedMessage.body.jobId}': ${String(error)}`)
    }
  }

  private async applyRetryDelay(
    processor: JobProcessor,
    message: QueueMessage<JobMessage<unknown>>,
    observer: ReturnType<typeof createJobObserver>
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

    return {
      metadata: {
        ...metadata,
        errorCode: execution.result.errorCode,
        errorMessage: execution.result.errorMessage,
        errorStack: execution.result.errorStack,
      },
      status,
      timestamp: Date.now(),
    }
  }
}

export {
  JobDispatcher,
  type JobDispatchOutcome,
}
