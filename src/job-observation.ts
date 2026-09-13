import type {
  JobObservationInput,
  JobObservationLevel,
  JobObservationSink,
  JobObserver,
} from '@/types.js'

type JobObservationContext = Omit<JobObservationInput, 'data' | 'eventKey' | 'level' | 'message'>

class NoopJobObservationSink implements JobObservationSink {
  public append(): Promise<void> {
    return Promise.resolve()
  }
}

const noopJobObservationSink = new NoopJobObservationSink()

const appendBestEffort = async (sink: JobObservationSink, input: JobObservationInput): Promise<void> => {
  try {
    await sink.append(input)
  } catch (error) {
    console.error('[job-pro] observation sink failed', error)
  }
}

const createJobObserver = (sink: JobObservationSink, context: JobObservationContext): JobObserver => {
  const observe = (
    level: JobObservationLevel,
    eventKey: string,
    message: string,
    data?: Record<string, unknown>
  ): Promise<void> => appendBestEffort(sink, {
    ...context,
    ...(data === undefined ? {} : { data }),
    eventKey,
    level,
    message,
  })

  return {
    debug: (eventKey, message, data) => observe('debug', eventKey, message, data),
    error: (eventKey, message, data) => observe('error', eventKey, message, data),
    info: (eventKey, message, data) => observe('info', eventKey, message, data),
    warn: (eventKey, message, data) => observe('warn', eventKey, message, data),
  }
}

export {
  appendBestEffort,
  createJobObserver,
  noopJobObservationSink,
}
