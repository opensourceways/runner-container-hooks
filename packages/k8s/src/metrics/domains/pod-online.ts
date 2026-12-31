// Job pod online metrics domain (backlog#3645 "pod.online", 34 failures).
//
//   ci_runner_hook_pod_online_failures_total{reason}
//       Counter of prepare-job waits for the job pod that did not end in
//       RUNNING. reason ∈ online_timeout | unexpected_admission_error | other
//   ci_runner_hook_pod_online_duration_seconds
//       Histogram of the time prepare-job waited for the job pod to come
//       online (success or failure).
//
// The hook is the only place that waits for the pod, so it is the only place
// this can be observed with the wait's own outcome.

import { MetricsDomain, MetricsReporter } from '../reporter'
import { emitHookEvent } from '../events'
import { errorText } from '../errors'
import {
  CounterRow,
  HistogramState,
  LabelSet,
  newHistogramState,
  normalizeHistogramState,
  observeHistogramState,
  histogramRow,
  renderCounter,
  renderHistogram
} from '../registry'

export const POD_ONLINE_REASONS = [
  'online_timeout',
  'unexpected_admission_error',
  'other'
] as const

export type PodOnlineFailureReason = (typeof POD_ONLINE_REASONS)[number]

export const POD_ONLINE_DURATION_BUCKETS = [
  1, 2, 5, 10, 20, 30, 60, 120, 300, 600, 1200, 1800
]

export interface PodOnlineState {
  failures: Record<PodOnlineFailureReason, number>
  duration: HistogramState
}

/** Structural subset of k8s.V1Pod so this module stays free of k8s types. */
export interface PodStatusLike {
  status?: {
    phase?: string
    reason?: string
    containerStatuses?: {
      name?: string
      restartCount?: number
      state?: {
        waiting?: { reason?: string }
        terminated?: { reason?: string; exitCode?: number }
      }
    }[]
  }
}

export function newPodOnlineState(): PodOnlineState {
  return {
    failures: { online_timeout: 0, unexpected_admission_error: 0, other: 0 },
    duration: newHistogramState(POD_ONLINE_DURATION_BUCKETS)
  }
}

export function normalizePodOnlineState(raw: unknown): PodOnlineState {
  const state = newPodOnlineState()
  if (!raw || typeof raw !== 'object') {
    return state
  }
  const source = raw as Record<string, unknown>
  state.duration = normalizeHistogramState(
    source.duration,
    POD_ONLINE_DURATION_BUCKETS
  )
  const failures = source.failures
  if (failures && typeof failures === 'object') {
    for (const reason of POD_ONLINE_REASONS) {
      const value = (failures as Record<string, unknown>)[reason]
      state.failures[reason] =
        typeof value === 'number' && Number.isFinite(value) && value >= 0
          ? value
          : 0
    }
  }
  return state
}

export function classifyPodOnlineFailure(
  error: unknown,
  pod?: PodStatusLike
): PodOnlineFailureReason {
  if (pod?.status?.reason === 'UnexpectedAdmissionError') {
    return 'unexpected_admission_error'
  }
  const message = errorText(error)
  if (/UnexpectedAdmissionError|admission/i.test(message)) {
    return 'unexpected_admission_error'
  }
  if (
    /timed out|timeout|deadline|exceeded|did not (reach|become|come online)/i.test(
      message
    )
  ) {
    return 'online_timeout'
  }
  return 'other'
}

/** Flattens the pod status into event fields (no spec, no env, no secrets). */
export function summarizePodStatus(
  pod: PodStatusLike | undefined
): Record<string, unknown> {
  const statuses = pod?.status?.containerStatuses ?? []
  const summary: Record<string, unknown> = {
    pod_phase: pod?.status?.phase,
    pod_reason: pod?.status?.reason
  }
  const restarts = statuses.map(s => s.restartCount ?? 0)
  if (restarts.length > 0) {
    summary['restart_count_max'] = Math.max(...restarts)
  }
  const waiting = statuses
    .map(s => s.state?.waiting?.reason)
    .filter((r): r is string => Boolean(r))
  const terminated = statuses
    .map(s =>
      s.state?.terminated?.reason
        ? `${s.state.terminated.reason}:${s.state.terminated.exitCode ?? ''}`
        : undefined
    )
    .filter((r): r is string => Boolean(r))
  if (waiting.length > 0) {
    summary['waiting_reasons'] = waiting
  }
  if (terminated.length > 0) {
    summary['terminated_reasons'] = terminated
  }
  return summary
}

export function renderPodOnlineMetrics(state: PodOnlineState): string {
  const failures: CounterRow[] = POD_ONLINE_REASONS.map(reason => ({
    labels: [['reason', reason]] as LabelSet,
    value: state.failures[reason]
  }))
  return (
    renderCounter(
      'ci_runner_hook_pod_online_failures_total',
      'prepare-job waits for the job pod that did not reach RUNNING, by reason.',
      failures
    ) +
    renderHistogram(
      'ci_runner_hook_pod_online_duration_seconds',
      'Time prepare-job waited for the job pod to come online, in seconds.',
      POD_ONLINE_DURATION_BUCKETS,
      [histogramRow([], state.duration)]
    )
  )
}

export const POD_ONLINE_METRICS_DOMAIN: MetricsDomain<PodOnlineState> = {
  key: 'podOnline',
  normalize: normalizePodOnlineState,
  render: renderPodOnlineMetrics
}

export interface PodOnlineOutcome {
  durationMs: number
  // undefined when the pod came online.
  error?: unknown
  jobPod?: string
  // Best-effort pod snapshot for the failure event; ignored on success.
  pod?: PodStatusLike
}

export interface PodOnlineMetrics {
  /** Records one prepare-job wait outcome and emits pod_online_failure. */
  record(outcome: PodOnlineOutcome): void
}

export function createPodOnlineMetrics(
  reporter: MetricsReporter
): PodOnlineMetrics {
  reporter.register(POD_ONLINE_METRICS_DOMAIN)
  return {
    record(outcome: PodOnlineOutcome): void {
      try {
        const state = reporter.load()
        const domain = reporter.domainState(state, POD_ONLINE_METRICS_DOMAIN)
        observeHistogramState(
          domain.duration,
          POD_ONLINE_DURATION_BUCKETS,
          Math.max(0, outcome.durationMs) / 1000
        )
        if (outcome.error !== undefined) {
          const reason = classifyPodOnlineFailure(outcome.error, outcome.pod)
          domain.failures[reason] += 1
          emitHookEvent('pod_online_failure', {
            reason,
            job_pod: outcome.jobPod,
            duration_ms: outcome.durationMs,
            message: errorText(outcome.error).slice(0, 2000),
            ...summarizePodStatus(outcome.pod)
          })
        }
        reporter.persist(state)
      } catch {
        // metrics must never break prepare-job
      }
    }
  }
}
