import { JobProcessorRegistrationError } from '@/errors.js'
import type { JobProcessor } from '@/job-processor.js'

type CycleSearchState = 'visited' | 'visiting'

class JobProcessorRegistry {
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

    if (processor.spec.failurePolicy.action === 'retry' && processor.spec.failurePolicy.maxRetries <= 0) {
      throw new JobProcessorRegistrationError(
        `Processor '${processor.spec.processorKey}' retry policy maxRetries must be greater than zero`
      )
    }

    if (processor.spec.maxConcurrentJobs !== undefined && processor.spec.maxConcurrentJobs <= 0) {
      throw new JobProcessorRegistrationError(
        `Processor '${processor.spec.processorKey}' maxConcurrentJobs must be greater than zero`
      )
    }

    if (processor.spec.pollingMs <= 0) {
      throw new JobProcessorRegistrationError(
        `Processor '${processor.spec.processorKey}' pollingMs must be greater than zero`
      )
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

export {
  JobProcessorRegistry,
}
