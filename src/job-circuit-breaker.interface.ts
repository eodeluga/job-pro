type JobCircuitBreakerState = 'closed' | 'half_open' | 'open'

interface JobCircuitBreakerConfig {
  readonly backoffMultiplier: number
  readonly failureThreshold: number
  readonly halfOpenMaxMessages: number
  readonly maxOpenMs: number
  readonly openMs: number
  readonly windowMs: number
}

interface JobCircuitBreakerObservability {
  readonly circuitEnabled: boolean
  readonly circuitFailureCount: number
  readonly circuitFailureThreshold: number | null
  readonly circuitLastFailureAt: Date | null
  readonly circuitNextRetryAt: Date | null
  readonly circuitOpenedAt: Date | null
  readonly circuitState: JobCircuitBreakerState
  readonly circuitWindowMs: number | null
}

interface JobCircuitBreakerDecision {
  readonly observability: JobCircuitBreakerObservability
  readonly shouldPoll: boolean
  readonly transition: JobCircuitBreakerState | null
}

export type {
  JobCircuitBreakerConfig,
  JobCircuitBreakerDecision,
  JobCircuitBreakerObservability,
  JobCircuitBreakerState,
}
