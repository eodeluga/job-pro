import type { JobStatus } from '@/types.js'

export interface JobDispatchOutcome {
  readonly status: JobStatus
}
