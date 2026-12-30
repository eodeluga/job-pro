import { JobProcessorRegistrationError } from '@/errors.js'
import type { JobProcessor } from '@/job-processor.js'

type CycleSearchState = 'visited' | 'visiting'

export class JobProcessorRegistry {
  private readonly processorsByKey = new Map<string, JobProcessor>()

  private validateNoDependencyCycles(processors: JobProcessor[]): void {
    const processorByKey = new Map(processors.map((processor) => [processor.spec.processorKey, processor]))
    const stateByProcessorKey = new Map<string, CycleSearchState>()

    const visitProcessor = (processor: JobProcessor, ancestry: string[]): void => {
      const processorKey = processor.spec.processorKey
      const state = stateByProcessorKey.get(processorKey)

      if (state === 'visited') {
        return
      }

      if (state === 'visiting') {
        throw new JobProcessorRegistrationError(
          `Processor dependency cycle detected: ${[...ancestry, processorKey].join(' -> ')}`
        )
      }

      stateByProcessorKey.set(processorKey, 'visiting')

      for (const dependencyKey of processor.spec.dependsOn ?? []) {
        const dependencyProcessor = processorByKey.get(dependencyKey)

        if (dependencyProcessor !== undefined) {
          visitProcessor(dependencyProcessor, [
            ...ancestry,
            processorKey,
          ])
        }
      }

      stateByProcessorKey.set(processorKey, 'visited')
    }

    for (const processor of processors) {
      visitProcessor(processor, [])
    }
  }

  private validateRegistration(processor: JobProcessor): void {
    const { failurePolicy, maxConcurrentJobs, pollingMs, processorKey, queueName, visibilityTimeoutSeconds } = processor.spec
    if (typeof processorKey !== 'string' || processorKey.trim().length === 0) {
      throw new JobProcessorRegistrationError('Processor key must be a non-blank string')
    }

    if (typeof queueName !== 'string' || queueName.trim().length === 0) {
      throw new JobProcessorRegistrationError('Queue name must be a non-blank string')
    }

    const existingProcessor = this.processorsByKey.get(processor.spec.processorKey)

    if (existingProcessor !== undefined) {
      throw new JobProcessorRegistrationError(`Processor '${processor.spec.processorKey}' is already registered`)
    }

    const queueOwner = Array.from(this.processorsByKey.values()).find(
      (registeredProcessor) => registeredProcessor.spec.queueName === processor.spec.queueName
    )

    if (queueOwner !== undefined) {
      throw new JobProcessorRegistrationError(
        `Queue '${processor.spec.queueName}' is already owned by processor '${queueOwner.spec.processorKey}'`
      )
    }

    if (failurePolicy?.action !== 'fail' && failurePolicy?.action !== 'retry') {
      throw new JobProcessorRegistrationError(`Processor '${processorKey}' has an invalid failure policy`)
    }

    if (failurePolicy.action === 'retry') {
      const { delaySeconds, maxRetries } = failurePolicy
      if (!Number.isSafeInteger(maxRetries) || maxRetries <= 0) {
        throw new JobProcessorRegistrationError(`Processor '${processorKey}' maxRetries must be a positive safe integer`)
      }

      if (delaySeconds !== undefined && (!Number.isSafeInteger(delaySeconds) || delaySeconds < 0)) {
        throw new JobProcessorRegistrationError(`Processor '${processorKey}' delaySeconds must be a non-negative safe integer`)
      }
    }

    if (maxConcurrentJobs !== undefined && (!Number.isSafeInteger(maxConcurrentJobs) || maxConcurrentJobs <= 0)) {
      throw new JobProcessorRegistrationError(`Processor '${processorKey}' maxConcurrentJobs must be a positive safe integer`)
    }

    if (!Number.isInteger(pollingMs) || pollingMs <= 0 || pollingMs > 2_147_483_647) {
      throw new JobProcessorRegistrationError(`Processor '${processorKey}' pollingMs must be an integer from 1 to 2147483647`)
    }

    if (
      visibilityTimeoutSeconds !== undefined
      && (!Number.isSafeInteger(visibilityTimeoutSeconds) || visibilityTimeoutSeconds < 0)
    ) {
      const message = `Processor '${processorKey}' visibilityTimeoutSeconds must be a non-negative safe integer`
      throw new JobProcessorRegistrationError(message)
    }
  }

  private validateWorkflow(processors: JobProcessor[]): void {
    const registeredProcessorKeys = new Set(processors.map((processor) => processor.spec.processorKey))

    for (const processor of processors) {
      for (const dependencyKey of processor.spec.dependsOn ?? []) {
        if (!registeredProcessorKeys.has(dependencyKey)) {
          throw new JobProcessorRegistrationError(
            `Processor '${processor.spec.processorKey}' depends on unregistered processor '${dependencyKey}'`
          )
        }
      }
    }

    this.validateNoDependencyCycles(processors)
  }

  public get(processorKey: string): JobProcessor | undefined {
    return this.processorsByKey.get(processorKey)
  }

  public getAll(): JobProcessor[] {
    const processors = Array.from(this.processorsByKey.values())

    if (processors.length === 0) {
      throw new JobProcessorRegistrationError('No processors are registered')
    }

    this.validateWorkflow(processors)

    return processors
  }

  public register(processor: JobProcessor): JobProcessor {
    this.validateRegistration(processor)
    this.processorsByKey.set(processor.spec.processorKey, processor)

    return processor
  }
}
