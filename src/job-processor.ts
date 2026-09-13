import type {
  JobExecutionResult,
  JobProcessorContext,
  JobProcessorSpec,
} from '@/types.js'

abstract class JobProcessor<TPayload = unknown> {
  public readonly spec: JobProcessorSpec

  public constructor(spec: JobProcessorSpec) {
    this.spec = spec
  }

  public static createSpec(spec: Omit<JobProcessorSpec, 'queueName'>): JobProcessorSpec {
    const queueName = spec.processorKey.endsWith('-processor')
      ? `${spec.processorKey.slice(0, -'-processor'.length)}-queue`
      : `${spec.processorKey}-queue`

    return {
      ...spec,
      queueName,
    }
  }

  public abstract execute(context: JobProcessorContext<TPayload>): Promise<JobExecutionResult>
}

export {
  JobProcessor,
}
