import {
  JobCircuitBreaker,
  type JobCircuitBreakerConfig,
} from '@/index.js'
import {
  describe,
  expect,
  it,
} from 'vitest'

const createConfig = (overrides: Partial<JobCircuitBreakerConfig> = {}): JobCircuitBreakerConfig => ({
  backoffMultiplier: 2,
  failureThreshold: 3,
  halfOpenMaxMessages: 1,
  maxOpenMs: 60000,
  openMs: 5000,
  windowMs: 30000,
  ...overrides,
})

describe('JobCircuitBreaker', () => {
  describe('configuration validation', () => {
    it('accepts a valid configuration', () => {
      const circuitBreaker = new JobCircuitBreaker(createConfig())

      expect(circuitBreaker.getHalfOpenMaxMessages()).toBe(1)
      expect(circuitBreaker.getObservability('email-digest')).toEqual({
        circuitEnabled: true,
        circuitFailureCount: 0,
        circuitFailureThreshold: 3,
        circuitLastFailureAt: null,
        circuitNextRetryAt: null,
        circuitOpenedAt: null,
        circuitState: 'closed',
        circuitWindowMs: 30000,
      })
    })

    it('accepts boundary values', () => {
      const config = createConfig({
        backoffMultiplier: 1,
        failureThreshold: Number.MAX_SAFE_INTEGER,
        halfOpenMaxMessages: 1,
        maxOpenMs: 1000,
        openMs: 1000,
      })

      expect(() => new JobCircuitBreaker(config)).not.toThrow()
    })

    it('rejects a failureThreshold that is not a positive safe integer', () => {
      const invalidValues = [0, -1, 1.5, Number.MAX_SAFE_INTEGER + 1, Number.NaN, Number.POSITIVE_INFINITY]

      for (const failureThreshold of invalidValues) {
        expect(() => new JobCircuitBreaker(createConfig({ failureThreshold }))).toThrow(
          'Circuit breaker failureThreshold must be a positive safe integer'
        )
      }
    })

    it('rejects a halfOpenMaxMessages that is not a positive safe integer', () => {
      const invalidValues = [0, -2, 0.5, Number.MAX_SAFE_INTEGER + 1, Number.NaN, Number.NEGATIVE_INFINITY]

      for (const halfOpenMaxMessages of invalidValues) {
        expect(() => new JobCircuitBreaker(createConfig({ halfOpenMaxMessages }))).toThrow(
          'Circuit breaker halfOpenMaxMessages must be a positive safe integer'
        )
      }
    })

    it('rejects time durations that are not positive and valid for date arithmetic', () => {
      const invalidValues = [0, -1000, Number.NaN, Number.POSITIVE_INFINITY, Number.MAX_VALUE]

      for (const windowMs of invalidValues) {
        expect(() => new JobCircuitBreaker(createConfig({ windowMs }))).toThrow(
          'Circuit breaker time durations must be positive and valid for date arithmetic'
        )
      }

      for (const openMs of invalidValues) {
        expect(() => new JobCircuitBreaker(createConfig({ openMs }))).toThrow(
          'Circuit breaker time durations must be positive and valid for date arithmetic'
        )
      }

      for (const maxOpenMs of invalidValues) {
        expect(() => new JobCircuitBreaker(createConfig({ maxOpenMs }))).toThrow(
          'Circuit breaker time durations must be positive and valid for date arithmetic'
        )
      }
    })

    it('rejects an openMs greater than maxOpenMs', () => {
      expect(() => new JobCircuitBreaker(createConfig({ openMs: 60001 }))).toThrow(
        'Circuit breaker openMs must be less than or equal to maxOpenMs'
      )
    })

    it('rejects a backoffMultiplier that is below 1 or not finite', () => {
      const invalidValues = [0, 0.5, 0.999999, -1, Number.NaN, Number.POSITIVE_INFINITY, Number.NEGATIVE_INFINITY]

      for (const backoffMultiplier of invalidValues) {
        expect(() => new JobCircuitBreaker(createConfig({ backoffMultiplier }))).toThrow(
          'Circuit breaker backoffMultiplier must be a finite number greater than or equal to 1'
        )
      }
    })

    it('accepts fractional backoff multipliers greater than or equal to 1', () => {
      for (const backoffMultiplier of [1, 1.5, 2.25, 10]) {
        expect(() => new JobCircuitBreaker(createConfig({ backoffMultiplier }))).not.toThrow()
      }
    })
  })

  describe('circuit semantics', () => {
    it('keeps failures inside the rolling window only', () => {
      let currentTime = new Date('2026-09-13T12:00:00.000Z')
      const circuitBreaker = new JobCircuitBreaker(createConfig({
        failureThreshold: 2,
        windowMs: 1000,
      }), () => currentTime)

      expect(circuitBreaker.recordFailure('email-digest')).toBeNull()

      currentTime = new Date('2026-09-13T12:00:02.000Z')

      expect(circuitBreaker.recordFailure('email-digest')).toBeNull()
      expect(circuitBreaker.getObservability('email-digest').circuitFailureCount).toBe(1)
    })

    it('blocks polls during cooldown and probes at the retry deadline', () => {
      let currentTime = new Date('2026-09-13T12:00:00.000Z')
      const circuitBreaker = new JobCircuitBreaker(createConfig({
        failureThreshold: 1,
        openMs: 20,
        windowMs: 1000,
      }), () => currentTime)

      expect(circuitBreaker.beforePoll('email-digest').shouldPoll).toBe(true)
      expect(circuitBreaker.recordFailure('email-digest')).toBe('open')

      const blockedDecision = circuitBreaker.beforePoll('email-digest')
      expect(blockedDecision.shouldPoll).toBe(false)
      expect(blockedDecision.transition).toBeNull()
      expect(blockedDecision.observability.circuitNextRetryAt).toEqual(new Date('2026-09-13T12:00:00.020Z'))

      expect(circuitBreaker.recordFailure('email-digest')).toBeNull()
      expect(circuitBreaker.getObservability('email-digest').circuitState).toBe('open')

      currentTime = new Date('2026-09-13T12:00:00.020Z')

      const halfOpenDecision = circuitBreaker.beforePoll('email-digest')
      expect(halfOpenDecision.shouldPoll).toBe(true)
      expect(halfOpenDecision.transition).toBe('half_open')
    })

    it('allows a single half-open probe until the empty poll clears it', () => {
      let currentTime = new Date('2026-09-13T12:00:00.000Z')
      const circuitBreaker = new JobCircuitBreaker(createConfig({
        failureThreshold: 1,
        openMs: 20,
        windowMs: 1000,
      }), () => currentTime)

      circuitBreaker.recordFailure('email-digest')

      currentTime = new Date('2026-09-13T12:00:00.020Z')

      const firstDecision = circuitBreaker.beforePoll('email-digest')
      expect(firstDecision.shouldPoll).toBe(true)
      expect(firstDecision.transition).toBe('half_open')

      const inFlightDecision = circuitBreaker.beforePoll('email-digest')
      expect(inFlightDecision.shouldPoll).toBe(false)
      expect(inFlightDecision.transition).toBeNull()

      expect(circuitBreaker.recordEmptyPoll('email-digest')).toBeNull()

      const nextDecision = circuitBreaker.beforePoll('email-digest')
      expect(nextDecision.shouldPoll).toBe(true)
      expect(nextDecision.transition).toBe('half_open')
    })

    it('backs off probe failures with a fractional multiplier and closes on success', () => {
      let currentTime = new Date('2026-09-13T12:00:00.000Z')
      const circuitBreaker = new JobCircuitBreaker(createConfig({
        backoffMultiplier: 1.5,
        failureThreshold: 1,
        maxOpenMs: 40,
        openMs: 20,
        windowMs: 1000,
      }), () => currentTime)

      expect(circuitBreaker.beforePoll('email-digest').shouldPoll).toBe(true)
      expect(circuitBreaker.recordFailure('email-digest')).toBe('open')

      currentTime = new Date('2026-09-13T12:00:00.020Z')
      expect(circuitBreaker.beforePoll('email-digest').transition).toBe('half_open')
      expect(circuitBreaker.recordFailure('email-digest')).toBe('open')
      expect(circuitBreaker.getObservability('email-digest').circuitNextRetryAt).toEqual(
        new Date('2026-09-13T12:00:00.050Z')
      )

      currentTime = new Date('2026-09-13T12:00:00.050Z')
      expect(circuitBreaker.beforePoll('email-digest').transition).toBe('half_open')
      expect(circuitBreaker.recordFailure('email-digest')).toBe('open')
      expect(circuitBreaker.getObservability('email-digest').circuitNextRetryAt).toEqual(
        new Date('2026-09-13T12:00:00.090Z')
      )

      currentTime = new Date('2026-09-13T12:00:00.090Z')
      expect(circuitBreaker.beforePoll('email-digest').transition).toBe('half_open')
      expect(circuitBreaker.recordSuccess('email-digest')).toBe('closed')
      expect(circuitBreaker.getObservability('email-digest').circuitState).toBe('closed')
      expect(circuitBreaker.getObservability('email-digest').circuitFailureCount).toBe(0)
    })
  })
})
