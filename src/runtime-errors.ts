import { inspect } from 'node:util'

type JobErrorDetails = {
  readonly errorCause?: string
  readonly errorCode: string
  readonly errorMessage: string
  readonly errorStack: string | null
}

const hasVerboseErrors = (): boolean => {
  const value = process.env.JOBPRO_VERBOSE_ERRORS?.toLowerCase()

  return value === '1' || value === 'true'
}

const getJobErrorDetails = (error: unknown): JobErrorDetails => {
  if (error instanceof Error) {
    return {
      ...(error.cause === undefined ? {} : { errorCause: inspect(error.cause, { customInspect: false }) }),
      errorCode: error.name,
      errorMessage: error.message,
      errorStack: error.stack ?? null,
    }
  }

  return {
    errorCode: 'UnknownError',
    errorMessage: typeof error === 'string' ? error : inspect(error, { customInspect: false }),
    errorStack: null,
  }
}

export {
  getJobErrorDetails,
  hasVerboseErrors,
}
