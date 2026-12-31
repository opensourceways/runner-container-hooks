// File sync metrics domain (backlog#3626 business-03).
//
// Metric contract (low-cardinality labels only):
//   ci_runner_hook_file_sync_failures_total{phase,reason}
//       Counter of file sync calls that failed after all retries.
//       phase  ∈ runner_to_pod | pod_to_runner
//       reason ∈ listing_mismatch | incomplete_transfer | pod_initializing
//                | pod_terminated | connection_reset | timeout | disk_full
//                | exec_error
//   ci_runner_hook_file_sync_attempts_total{phase,result}
//       Counter of underlying transfer attempts performed by the hooks.
//       result ∈ success | failure (outcome of each attempt)
//   Each failure also emits a `file_sync_failure` event line (see events.ts).
//   ci_runner_hook_file_sync_duration_seconds{phase}
//       Histogram of the wall-clock duration of every sync call (success or
//      failure), including the runner<->pod transfer and verification work.
//
// Counters live in the shared hook state file under the domain key "phases"
// and are published by the reporter as part of the pod's single cumulative
// snapshot:
//   /metrics/job/ci_runner_hook/cluster/<cluster>/pod/<pod>
// Metrics must never break a job step: all persistence/push failures are
// swallowed and only logged.

import * as core from '@actions/core'

import { emitHookEvent } from '../events'
import { errorText } from '../errors'
import {
  histogramBucketIndex,
  LabelSet,
  renderCounter,
  renderHistogram
} from '../registry'
import { MetricsDomain, MetricsReporter } from '../reporter'
import { nonNegativeNumber } from '../state-store'

export type FileSyncPhase = 'runner_to_pod' | 'pod_to_runner'
export type FileSyncFailureReason =
  | 'listing_mismatch'
  | 'incomplete_transfer'
  | 'pod_initializing'
  | 'pod_terminated'
  | 'connection_reset'
  | 'timeout'
  | 'disk_full'
  | 'exec_error'

export const FILE_SYNC_PHASES: FileSyncPhase[] = [
  'runner_to_pod',
  'pod_to_runner'
]

// Superset of the reason enum in backlog#3715 plus the two reasons the hooks
// already distinguish (listing_mismatch is the largest bucket in production).
export const FILE_SYNC_FAILURE_REASONS: FileSyncFailureReason[] = [
  'listing_mismatch',
  'incomplete_transfer',
  'pod_initializing',
  'pod_terminated',
  'connection_reset',
  'timeout',
  'disk_full',
  'exec_error'
]

export const FILE_SYNC_ATTEMPT_RESULTS = ['success', 'failure'] as const
export type FileSyncAttemptResult = (typeof FILE_SYNC_ATTEMPT_RESULTS)[number]

export const FILE_SYNC_DURATION_BUCKETS: number[] = [
  0.1, 0.5, 1, 2, 5, 10, 20, 30, 60, 120, 300, 600, 1200
]

export interface PhaseState {
  attempts: number
  // Attempts that ended in a successful transfer (0 or 1 per sync call).
  succeeded: number
  failures: Record<FileSyncFailureReason, number>
  durationCount: number
  durationSum: number
  // Raw observation count per finite bucket (non-cumulative); the +Inf bucket
  // equals durationCount.
  durationBuckets: number[]
}

/** The domain state: one counter block per sync phase. */
export type FileSyncState = Record<FileSyncPhase, PhaseState>

export function newPhaseState(): PhaseState {
  const failures = {} as Record<FileSyncFailureReason, number>
  for (const reason of FILE_SYNC_FAILURE_REASONS) {
    failures[reason] = 0
  }
  return {
    attempts: 0,
    succeeded: 0,
    failures,
    durationCount: 0,
    durationSum: 0,
    durationBuckets: FILE_SYNC_DURATION_BUCKETS.map(() => 0)
  }
}

export function newFileSyncState(): FileSyncState {
  return {
    runner_to_pod: newPhaseState(),
    pod_to_runner: newPhaseState()
  }
}

function normalizePhaseState(raw: unknown): PhaseState {
  const state = newPhaseState()
  if (!raw || typeof raw !== 'object') {
    return state
  }
  const source = raw as Record<string, unknown>
  state.attempts = nonNegativeNumber(source.attempts)
  state.succeeded = nonNegativeNumber(source.succeeded)
  state.durationCount = nonNegativeNumber(source.durationCount)
  state.durationSum = nonNegativeNumber(source.durationSum)
  const failures = source.failures
  if (failures && typeof failures === 'object') {
    for (const reason of FILE_SYNC_FAILURE_REASONS) {
      state.failures[reason] = nonNegativeNumber(
        (failures as Record<string, unknown>)[reason]
      )
    }
  }
  const buckets = source.durationBuckets
  if (Array.isArray(buckets)) {
    for (let i = 0; i < state.durationBuckets.length; i++) {
      state.durationBuckets[i] = nonNegativeNumber(buckets[i])
    }
  }
  return state
}

export function normalizeFileSyncState(raw: unknown): FileSyncState {
  const state = newFileSyncState()
  if (!raw || typeof raw !== 'object') {
    return state
  }
  const source = raw as Record<string, unknown>
  for (const phase of FILE_SYNC_PHASES) {
    state[phase] = normalizePhaseState(source[phase])
  }
  return state
}

// Maps a thrown sync error onto the low-cardinality reason label. Order
// matters: a listing/hash convergence failure can also carry timeout words in
// its summary, and an incomplete transfer can carry a socket error.
export function classifyFileSyncFailure(error: unknown): FileSyncFailureReason {
  const message = errorText(error)
  // The final cpFromPod error wraps the last attempt's cause in parentheses
  // ("incomplete transfer of X after N attempt(s) (<cause>); the runner-side
  // copy was left untouched"); the cause decides, not the wrapper.
  // Lazy prefix: the cause itself may contain parentheses.
  const wrapped =
    /^execCpFromPod: incomplete transfer of .*? bytes received \((.*)\); the runner-side copy/.exec(
      message
    )
  const text = wrapped ? wrapped[1] : message
  const reason = classifySyncCause(text)
  if (wrapped && reason === 'exec_error') {
    return 'incomplete_transfer'
  }
  return reason
}

function classifySyncCause(message: string): FileSyncFailureReason {
  if (
    /verification did not converge|listing verification|hash verification|mismatch/i.test(
      message
    )
  ) {
    return 'listing_mismatch'
  }
  if (/no space left|ENOSPC|disk quota|EDQUOT/i.test(message)) {
    return 'disk_full'
  }
  if (
    /PodInitializing|ContainerCreating|initializing|not ready yet/i.test(
      message
    )
  ) {
    return 'pod_initializing'
  }
  if (
    /is terminated|not found|does not exist|no running container|NotFound|pod .* (deleted|terminating)/i.test(
      message
    )
  ) {
    return 'pod_terminated'
  }
  if (
    /incomplete transfer|truncat|unexpected end|premature close/i.test(message)
  ) {
    return 'incomplete_transfer'
  }
  if (
    /ECONNRESET|reset by peer|socket hang up|EPIPE|ECONNREFUSED/i.test(message)
  ) {
    return 'connection_reset'
  }
  if (
    /timeout|timed out|deadline|ETIMEDOUT|ESOCKETTIMEDOUT|ETIMEOUT|aborted/i.test(
      message
    )
  ) {
    return 'timeout'
  }
  return 'exec_error'
}

function observeDuration(
  phaseState: PhaseState,
  durationSeconds: number
): void {
  phaseState.durationCount += 1
  phaseState.durationSum += durationSeconds
  const index = histogramBucketIndex(
    FILE_SYNC_DURATION_BUCKETS,
    durationSeconds
  )
  if (index >= 0) {
    phaseState.durationBuckets[index] += 1
  }
  // Beyond the largest finite bucket: counted only in +Inf (durationCount).
}

/**
 * Shape accepted by the renderer. Callers historically passed the whole
 * persisted state; any other top-level key is ignored.
 */
export interface FileSyncRenderState {
  [key: string]: unknown
  phases: FileSyncState
}

export function renderFileSyncMetrics(state: FileSyncRenderState): string {
  const phaseLabels = (phase: FileSyncPhase): LabelSet => [['phase', phase]]

  const attempts = FILE_SYNC_PHASES.flatMap(phase => {
    const phaseState = state.phases[phase]
    return [
      {
        labels: [
          ['phase', phase],
          ['result', 'success']
        ] as LabelSet,
        value: phaseState.succeeded
      },
      {
        labels: [
          ['phase', phase],
          ['result', 'failure']
        ] as LabelSet,
        value: Math.max(0, phaseState.attempts - phaseState.succeeded)
      }
    ]
  })

  const failures = FILE_SYNC_PHASES.flatMap(phase =>
    FILE_SYNC_FAILURE_REASONS.map(reason => ({
      labels: [
        ['phase', phase],
        ['reason', reason]
      ] as LabelSet,
      value: state.phases[phase].failures[reason]
    }))
  )

  const durations = FILE_SYNC_PHASES.map(phase => {
    const phaseState = state.phases[phase]
    return {
      labels: phaseLabels(phase),
      buckets: phaseState.durationBuckets,
      count: phaseState.durationCount,
      sum: phaseState.durationSum
    }
  })

  return (
    renderCounter(
      'ci_runner_hook_file_sync_attempts_total',
      'Transfer attempts performed by runner container hook file sync.',
      attempts
    ) +
    renderCounter(
      'ci_runner_hook_file_sync_failures_total',
      'File sync calls that failed after retries, by phase and reason.',
      failures
    ) +
    renderHistogram(
      'ci_runner_hook_file_sync_duration_seconds',
      'Duration of file sync calls in seconds, by phase.',
      FILE_SYNC_DURATION_BUCKETS,
      durations
    )
  )
}

export const FILE_SYNC_METRICS_DOMAIN: MetricsDomain<FileSyncState> = {
  key: 'phases',
  normalize: normalizeFileSyncState,
  render: (state: FileSyncState): string =>
    renderFileSyncMetrics({ phases: state })
}

export interface FileSyncMetrics {
  /** Counts one underlying transfer attempt (one loop iteration). */
  recordAttempt(phase: FileSyncPhase): void
  /**
   * Records the outcome of one execCpToPod/execCpFromPod call, persists the
   * cumulative state and publishes it to the Pushgateway when configured.
   * Never throws.
   */
  complete(
    phase: FileSyncPhase,
    durationMs: number,
    error?: unknown,
    details?: FileSyncFailureDetails
  ): Promise<void>
}

/** Caller-provided context merged into the file_sync_failure event. */
export interface FileSyncFailureDetails {
  job_pod?: string
  path?: string
  attempts?: number
  bytes?: number
  [field: string]: unknown
}

export function createFileSyncMetrics(
  reporter: MetricsReporter
): FileSyncMetrics {
  reporter.register(FILE_SYNC_METRICS_DOMAIN)
  return {
    recordAttempt(phase: FileSyncPhase): void {
      try {
        reporter.domainState(reporter.load(), FILE_SYNC_METRICS_DOMAIN)[
          phase
        ].attempts += 1
      } catch (error) {
        core.debug(
          `[fileSyncMetrics] record attempt failed: ${errorText(error)}`
        )
      }
    },
    async complete(
      phase: FileSyncPhase,
      durationMs: number,
      error?: unknown,
      details?: FileSyncFailureDetails
    ): Promise<void> {
      try {
        const state = reporter.load()
        const phaseState = reporter.domainState(
          state,
          FILE_SYNC_METRICS_DOMAIN
        )[phase]
        const durationSeconds = Math.max(0, durationMs) / 1000
        observeDuration(phaseState, durationSeconds)
        if (error !== undefined) {
          const reason = classifyFileSyncFailure(error)
          phaseState.failures[reason] += 1
          emitHookEvent('file_sync_failure', {
            phase,
            reason,
            duration_ms: durationMs,
            message: errorText(error).slice(0, 2000),
            ...details
          })
        } else {
          // The last attempt of a sync call that completes without error is
          // by definition a successful attempt.
          phaseState.succeeded += 1
        }
        await reporter.publish(state)
      } catch (completeError) {
        core.debug(
          `[fileSyncMetrics] complete failed: ${errorText(completeError)}`
        )
      }
    }
  }
}
