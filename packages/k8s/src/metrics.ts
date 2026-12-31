// Entry point of the runner hook metrics, shared by every hook in this
// package and by the tests.
//
// How the pieces fit together (see the files under ./metrics/):
// - config.ts      environment: Pushgateway URL, cluster/pod identity, state
//                  file path, retention, optional Basic auth.
// - state-store.ts the per-process JSON state file shared by all domains.
// - pushgateway.ts group URL construction, the bounded HTTP request and the
//                  per-group circuit breaker.
// - registry.ts    Prometheus text rendering (counter / histogram).
// - reporter.ts    loads + normalizes all domains and publishes their union
//                  as ONE snapshot to /metrics/job/ci_runner_hook/cluster/
//                  <cluster>/pod/<pod>.
// - domains/       one module per metric domain; this file wires them into
//                  the process-wide reporter. Adding a domain = a new module
//                  under domains/ plus its entry points below.
//
// Lifecycle / protection rules (review of backlog#3626):
// - Groups are ephemeral: by default cleanupJob() DELETEs the pod's group when
//   the runner pod tears down so dead pods do not accumulate series in the
//   central Pushgateway. When RUNNER_HOOK_METRICS_RETENTION_SECONDS > 0,
//   cleanupJob() leaves the group for the central Pushgateway cleanup job to
//   delete after that retention window so short-lived jobs get scraped.
//   The last snapshot can race the scrape, so consumers MUST bind freshness
//   to push_time_seconds{job="ci_runner_hook"} (same convention as other
//   probes) instead of trusting frozen counters.
// - Pushing is bounded: 3s timeout per PUT, and 3 consecutive failures open a
//   5-minute per-pod circuit breaker persisted in the state file so an
//   unreachable Pushgateway cannot add 3s to every file sync.
// - Auth: runner pod env is readable by every CI job step, so do NOT inject
//   PUSHGATEWAY_PASSWORD into runner pods. The hook group should be reachable
//   via network allowlist without BasicAuth; optional credential support is
//   kept only for environments that already provide it explicitly.
// - Metrics must never break a job step: all persistence/push failures are
//   swallowed and only logged.

import {
  metricsCluster,
  metricsPod,
  metricsRetentionSeconds,
  metricsStateFilePath,
  pushgatewayUrl
} from './metrics/config'
import {
  classifyFileSyncFailure,
  createFileSyncMetrics,
  FILE_SYNC_DURATION_BUCKETS,
  FILE_SYNC_FAILURE_REASONS,
  FILE_SYNC_METRICS_DOMAIN,
  FILE_SYNC_PHASES,
  FileSyncPhase,
  newPhaseState,
  newFileSyncState,
  normalizeFileSyncState,
  renderFileSyncMetrics
} from './metrics/domains/file-sync'
import { errorText } from './metrics/errors'
import {
  buildPushgatewayGroupUrl,
  PUSH_CIRCUIT_FAILURE_THRESHOLD,
  PUSH_CIRCUIT_OPEN_MS,
  PUSH_TIMEOUT_MS
} from './metrics/pushgateway'
import { getHookMetricsReporter, HOOK_METRICS_JOB } from './metrics/reporter'

export {
  classifyFileSyncFailure,
  errorText,
  FILE_SYNC_DURATION_BUCKETS,
  FILE_SYNC_FAILURE_REASONS,
  FILE_SYNC_METRICS_DOMAIN,
  FILE_SYNC_PHASES,
  newPhaseState,
  newFileSyncState,
  normalizeFileSyncState,
  PUSH_CIRCUIT_FAILURE_THRESHOLD,
  PUSH_CIRCUIT_OPEN_MS,
  PUSH_TIMEOUT_MS,
  renderFileSyncMetrics
}
export type {
  FileSyncFailureReason,
  FileSyncPhase,
  FileSyncState,
  PhaseState
} from './metrics/domains/file-sync'
export type { MetricsDomain, MetricsReporter } from './metrics/reporter'

// Environment accessors. The file-sync names predate the shared layer and are
// kept for the existing callers/tests; they return group-wide settings.
export function fileSyncStateFilePath(): string {
  return metricsStateFilePath()
}

export function fileSyncPushgatewayUrl(): string {
  return pushgatewayUrl()
}

export function fileSyncCluster(): string {
  return metricsCluster()
}

export function fileSyncPod(): string {
  return metricsPod()
}

export function fileSyncMetricsRetentionSeconds(): number {
  return metricsRetentionSeconds()
}

export function buildFileSyncPushUrl(baseUrl: string): string {
  return buildPushgatewayGroupUrl(baseUrl, HOOK_METRICS_JOB, [
    ['cluster', metricsCluster()],
    ['pod', metricsPod()]
  ])
}

/** Forgets the in-memory snapshot; the next call reloads the state file. */
export function resetFileSyncMetricsCache(): void {
  getHookMetricsReporter().reset()
}

/** Removes this pod's Pushgateway group (runner teardown). Never throws. */
export async function deleteFileSyncMetricsGroup(): Promise<void> {
  await getHookMetricsReporter().deleteGroup()
}

const fileSyncMetrics = createFileSyncMetrics(getHookMetricsReporter())

/** Counts one underlying transfer attempt of the runner<->pod file sync. */
export function recordFileSyncAttempt(phase: FileSyncPhase): void {
  fileSyncMetrics.recordAttempt(phase)
}

/**
 * Records the outcome of one execCpToPod/execCpFromPod call, persists the
 * cumulative state and pushes it to the Pushgateway when configured. Never
 * throws: metrics are best-effort and must not fail a job step.
 */
export async function completeFileSync(
  phase: FileSyncPhase,
  durationMs: number,
  error?: unknown
): Promise<void> {
  await fileSyncMetrics.complete(phase, durationMs, error)
}
