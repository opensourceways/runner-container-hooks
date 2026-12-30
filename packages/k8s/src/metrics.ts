// File-sync metrics for the runner container hooks (backlog#3626 业务-03).
//
// Metric contract (low-cardinality labels only):
//   ci_runner_hook_file_sync_failures_total{phase,reason}
//       Counter of file sync calls that failed after all retries.
//       phase  ∈ runner_to_pod | pod_to_runner
//       reason ∈ listing_mismatch | transfer_timeout | exec_error
//   ci_runner_hook_file_sync_attempts_total{phase}
//       Counter of underlying transfer attempts performed by the hooks.
//   ci_runner_hook_file_sync_duration_seconds{phase}
//       Histogram of the wall-clock duration of every sync call (success or
//       failure), including the runner<->pod transfer and verification work.
//
// Every hook invocation runs in its own short-lived process, so the counters
// are persisted to a small JSON state file (RUNNER_HOOK_METRICS_STATE_FILE,
// defaults to <tmpdir>/runner-hook-file-sync-metrics.json) and pushed as a
// cumulative snapshot to the Pushgateway group
//   /metrics/job/ci_runner_hook/cluster/<cluster>/pod/<pod>
// when RUNNER_HOOK_PUSHGATEWAY_URL (or PUSHGATEWAY_URL) is configured.
//
// Lifecycle / protection rules (review of backlog#3626):
// - Groups are ephemeral: by default cleanupJob() DELETEs the pod's group when
//   the runner pod tears down so dead pods do not accumulate ~42 series each
//   in the central Pushgateway. When RUNNER_HOOK_METRICS_RETENTION_SECONDS > 0,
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

import * as core from '@actions/core'
import * as fs from 'fs'
import * as http from 'http'
import * as https from 'https'
import * as os from 'os'
import * as path from 'path'
import { URL } from 'url'

export type FileSyncPhase = 'runner_to_pod' | 'pod_to_runner'
export type FileSyncFailureReason =
  | 'listing_mismatch'
  | 'transfer_timeout'
  | 'exec_error'

export const FILE_SYNC_PHASES: FileSyncPhase[] = [
  'runner_to_pod',
  'pod_to_runner'
]

export const FILE_SYNC_FAILURE_REASONS: FileSyncFailureReason[] = [
  'listing_mismatch',
  'transfer_timeout',
  'exec_error'
]

export const FILE_SYNC_DURATION_BUCKETS: number[] = [
  0.1, 0.5, 1, 2, 5, 10, 20, 30, 60, 120, 300, 600, 1200
]

interface PhaseState {
  attempts: number
  failures: Record<FileSyncFailureReason, number>
  durationCount: number
  durationSum: number
  // Raw observation count per finite bucket (non-cumulative); the +Inf bucket
  // equals durationCount.
  durationBuckets: number[]
}

interface PushState {
  consecutiveFailures: number
  // Epoch milliseconds; while Date.now() < circuitOpenUntil, pushes are skipped.
  circuitOpenUntil: number
}

interface MetricsState {
  version: number
  phases: Record<FileSyncPhase, PhaseState>
  push: PushState
}

export const PUSH_TIMEOUT_MS = 3000
export const PUSH_CIRCUIT_FAILURE_THRESHOLD = 3
export const PUSH_CIRCUIT_OPEN_MS = 5 * 60 * 1000

let cachedPath: string | undefined
let cachedState: MetricsState | undefined

function envValue(name: string): string {
  const value = process.env[name]
  return value ? value.trim() : ''
}

export function fileSyncStateFilePath(): string {
  return (
    envValue('RUNNER_HOOK_METRICS_STATE_FILE') ||
    path.join(os.tmpdir(), 'runner-hook-file-sync-metrics.json')
  )
}

export function fileSyncPushgatewayUrl(): string {
  return envValue('RUNNER_HOOK_PUSHGATEWAY_URL') || envValue('PUSHGATEWAY_URL')
}

export function fileSyncCluster(): string {
  return (
    envValue('RUNNER_HOOK_CLUSTER') || envValue('CLUSTER_NAME') || 'unknown'
  )
}

export function fileSyncPod(): string {
  return (
    envValue('ACTIONS_RUNNER_POD_NAME') || envValue('HOSTNAME') || 'unknown'
  )
}

export function fileSyncMetricsRetentionSeconds(): number {
  const raw = envValue('RUNNER_HOOK_METRICS_RETENTION_SECONDS')
  if (!raw) {
    return 0
  }
  const value = Number(raw)
  if (!Number.isFinite(value) || value <= 0) {
    return 0
  }
  return Math.floor(value)
}

function newPhaseState(): PhaseState {
  return {
    attempts: 0,
    failures: {
      listing_mismatch: 0,
      transfer_timeout: 0,
      exec_error: 0
    },
    durationCount: 0,
    durationSum: 0,
    durationBuckets: FILE_SYNC_DURATION_BUCKETS.map(() => 0)
  }
}

function newPushState(): PushState {
  return {
    consecutiveFailures: 0,
    circuitOpenUntil: 0
  }
}

function newState(): MetricsState {
  return {
    version: 1,
    phases: {
      runner_to_pod: newPhaseState(),
      pod_to_runner: newPhaseState()
    },
    push: newPushState()
  }
}

function nonNegativeNumber(value: unknown): number {
  return typeof value === 'number' && Number.isFinite(value) && value >= 0
    ? value
    : 0
}

function normalizePhaseState(raw: unknown): PhaseState {
  const state = newPhaseState()
  if (!raw || typeof raw !== 'object') {
    return state
  }
  const source = raw as Record<string, unknown>
  state.attempts = nonNegativeNumber(source.attempts)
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

function normalizeState(raw: unknown): MetricsState {
  const state = newState()
  if (!raw || typeof raw !== 'object') {
    return state
  }
  const phases = (raw as Record<string, unknown>).phases
  if (phases && typeof phases === 'object') {
    for (const phase of FILE_SYNC_PHASES) {
      state.phases[phase] = normalizePhaseState(
        (phases as Record<string, unknown>)[phase]
      )
    }
  }
  const push = (raw as Record<string, unknown>).push
  if (push && typeof push === 'object') {
    const source = push as Record<string, unknown>
    state.push.consecutiveFailures = nonNegativeNumber(
      source.consecutiveFailures
    )
    state.push.circuitOpenUntil = nonNegativeNumber(source.circuitOpenUntil)
  }
  return state
}

function loadState(): MetricsState {
  const statePath = fileSyncStateFilePath()
  if (cachedState && cachedPath === statePath) {
    return cachedState
  }
  let state = newState()
  try {
    if (fs.existsSync(statePath)) {
      state = normalizeState(JSON.parse(fs.readFileSync(statePath, 'utf8')))
    }
  } catch (error) {
    core.debug(
      `[fileSyncMetrics] ignoring unreadable state file ${statePath}: ${errorText(error)}`
    )
  }
  cachedPath = statePath
  cachedState = state
  return state
}

function saveState(state: MetricsState, statePath: string): void {
  const tmpPath = `${statePath}.tmp.${process.pid}`
  fs.mkdirSync(path.dirname(statePath), { recursive: true })
  fs.writeFileSync(tmpPath, JSON.stringify(state), 'utf8')
  fs.renameSync(tmpPath, statePath)
}

// Exposed for tests: forget the in-memory snapshot so the next call reloads
// from the state file (or env-configured path).
export function resetFileSyncMetricsCache(): void {
  cachedPath = undefined
  cachedState = undefined
}

export function errorText(error: unknown): string {
  if (error instanceof Error) {
    return error.message
  }
  if (typeof error === 'string') {
    return error
  }
  try {
    return JSON.stringify(error)
  } catch {
    return String(error)
  }
}

// Maps a thrown sync error onto the low-cardinality reason label. Order
// matters: a listing/hash convergence failure can also carry timeout words in
// its summary, and it must stay classified as listing_mismatch.
export function classifyFileSyncFailure(error: unknown): FileSyncFailureReason {
  const message = errorText(error)
  if (
    /verification did not converge|listing verification|hash verification|mismatch/i.test(
      message
    )
  ) {
    return 'listing_mismatch'
  }
  if (
    /timeout|timed out|deadline|truncat|unexpected end|premature close|socket hang up|ECONNRESET|ETIMEDOUT|ETIMEOUT|aborted|incomplete transfer|reset by peer/i.test(
      message
    )
  ) {
    return 'transfer_timeout'
  }
  return 'exec_error'
}

// Counts one underlying transfer attempt (one loop iteration of the
// runner->pod transfer retry or pod->runner attempt loop).
export function recordFileSyncAttempt(phase: FileSyncPhase): void {
  try {
    loadState().phases[phase].attempts += 1
  } catch (error) {
    core.debug(`[fileSyncMetrics] record attempt failed: ${errorText(error)}`)
  }
}

function observeDuration(
  phaseState: PhaseState,
  durationSeconds: number
): void {
  phaseState.durationCount += 1
  phaseState.durationSum += durationSeconds
  let placed = false
  for (let i = 0; i < FILE_SYNC_DURATION_BUCKETS.length; i++) {
    if (durationSeconds <= FILE_SYNC_DURATION_BUCKETS[i]) {
      phaseState.durationBuckets[i] += 1
      placed = true
      break
    }
  }
  if (!placed) {
    // Beyond the largest finite bucket: counted only in +Inf (durationCount).
  }
}

function formatNumber(value: number): string {
  if (Number.isInteger(value)) {
    return String(value)
  }
  return value.toFixed(6).replace(/0+$/, '').replace(/\.$/, '')
}

export function renderFileSyncMetrics(state: MetricsState): string {
  const lines: string[] = []

  lines.push(
    '# HELP ci_runner_hook_file_sync_attempts_total Transfer attempts performed by runner container hook file sync.',
    '# TYPE ci_runner_hook_file_sync_attempts_total counter'
  )
  for (const phase of FILE_SYNC_PHASES) {
    lines.push(
      `ci_runner_hook_file_sync_attempts_total{phase="${phase}"} ${state.phases[phase].attempts}`
    )
  }

  lines.push(
    '# HELP ci_runner_hook_file_sync_failures_total File sync calls that failed after retries, by phase and reason.',
    '# TYPE ci_runner_hook_file_sync_failures_total counter'
  )
  for (const phase of FILE_SYNC_PHASES) {
    for (const reason of FILE_SYNC_FAILURE_REASONS) {
      lines.push(
        `ci_runner_hook_file_sync_failures_total{phase="${phase}",reason="${reason}"} ${state.phases[phase].failures[reason]}`
      )
    }
  }

  lines.push(
    '# HELP ci_runner_hook_file_sync_duration_seconds Duration of file sync calls in seconds, by phase.',
    '# TYPE ci_runner_hook_file_sync_duration_seconds histogram'
  )
  for (const phase of FILE_SYNC_PHASES) {
    const phaseState = state.phases[phase]
    let cumulative = 0
    for (let i = 0; i < FILE_SYNC_DURATION_BUCKETS.length; i++) {
      cumulative += phaseState.durationBuckets[i]
      lines.push(
        `ci_runner_hook_file_sync_duration_seconds_bucket{phase="${phase}",le="${formatNumber(FILE_SYNC_DURATION_BUCKETS[i])}"} ${cumulative}`
      )
    }
    lines.push(
      `ci_runner_hook_file_sync_duration_seconds_bucket{phase="${phase}",le="+Inf"} ${phaseState.durationCount}`
    )
    lines.push(
      `ci_runner_hook_file_sync_duration_seconds_sum{phase="${phase}"} ${formatNumber(phaseState.durationSum)}`
    )
    lines.push(
      `ci_runner_hook_file_sync_duration_seconds_count{phase="${phase}"} ${phaseState.durationCount}`
    )
  }

  return `${lines.join('\n')}\n`
}

export function buildFileSyncPushUrl(baseUrl: string): string {
  return `${baseUrl.replace(/\/+$/, '')}/metrics/job/ci_runner_hook/cluster/${encodeURIComponent(fileSyncCluster())}/pod/${encodeURIComponent(fileSyncPod())}`
}

async function requestPushgateway(
  url: string,
  method: 'PUT' | 'DELETE',
  body: string | undefined,
  timeoutMs = PUSH_TIMEOUT_MS
): Promise<void> {
  await new Promise<void>((resolve, reject) => {
    let parsed: URL
    try {
      parsed = new URL(url)
    } catch (error) {
      reject(error)
      return
    }
    const transport = parsed.protocol === 'https:' ? https : http
    const headers: Record<string, string> = {}
    if (body !== undefined) {
      headers['Content-Type'] = 'text/plain; version=0.0.4; charset=utf-8'
      headers['Content-Length'] = String(Buffer.byteLength(body))
    }
    const user = envValue('PUSHGATEWAY_USER')
    const password = envValue('PUSHGATEWAY_PASSWORD')
    if (user) {
      headers['Authorization'] =
        `Basic ${Buffer.from(`${user}:${password}`).toString('base64')}`
    }
    const request = transport.request(
      parsed,
      { method, headers, timeout: timeoutMs },
      response => {
        const chunks: Buffer[] = []
        response.on('data', chunk => chunks.push(Buffer.from(chunk)))
        response.on('end', () => {
          const status = response.statusCode ?? 0
          if (
            (status >= 200 && status < 300) ||
            (method === 'DELETE' && status === 404)
          ) {
            resolve()
          } else {
            reject(
              new Error(
                `pushgateway responded http=${status}: ${Buffer.concat(chunks).toString('utf8').trim()}`
              )
            )
          }
        })
      }
    )
    request.on('timeout', () => {
      request.destroy(
        new Error(`pushgateway request timed out after ${timeoutMs}ms`)
      )
    })
    request.on('error', reject)
    request.end(body ?? '')
  })
}

// Removes this pod's Pushgateway group at runner teardown so dead pods do not
// leave frozen series behind. Best-effort: never throws.
export async function deleteFileSyncMetricsGroup(): Promise<void> {
  const url = fileSyncPushgatewayUrl()
  if (!url) {
    return
  }
  try {
    await requestPushgateway(buildFileSyncPushUrl(url), 'DELETE', undefined)
    core.debug(
      `[fileSyncMetrics] deleted pushgateway group (cluster=${fileSyncCluster()} pod=${fileSyncPod()})`
    )
  } catch (deleteError) {
    core.warning(
      `[fileSyncMetrics] delete pushgateway group failed (cluster=${fileSyncCluster()} pod=${fileSyncPod()}): ${errorText(deleteError)}`
    )
  }
}

// Records the outcome of one execCpToPod/execCpFromPod call, persists the
// cumulative state and pushes it to the Pushgateway when configured. Pushes
// are bounded by a per-pod circuit breaker. Never throws: metrics are
// best-effort and must not fail a job step.
export async function completeFileSync(
  phase: FileSyncPhase,
  durationMs: number,
  error?: unknown
): Promise<void> {
  try {
    const state = loadState()
    const phaseState = state.phases[phase]
    const durationSeconds = Math.max(0, durationMs) / 1000
    observeDuration(phaseState, durationSeconds)
    if (error !== undefined) {
      const reason = classifyFileSyncFailure(error)
      phaseState.failures[reason] += 1
    }
    const statePath = fileSyncStateFilePath()
    try {
      saveState(state, statePath)
    } catch (saveError) {
      core.debug(
        `[fileSyncMetrics] failed to persist state ${statePath}: ${errorText(saveError)}`
      )
    }
    const url = fileSyncPushgatewayUrl()
    if (!url) {
      return
    }
    const now = Date.now()
    if (state.push.circuitOpenUntil > now) {
      core.debug(
        `[fileSyncMetrics] push skipped: circuit open until ${state.push.circuitOpenUntil} (cluster=${fileSyncCluster()} pod=${fileSyncPod()})`
      )
      return
    }
    try {
      await requestPushgateway(
        buildFileSyncPushUrl(url),
        'PUT',
        renderFileSyncMetrics(state)
      )
      if (
        state.push.consecutiveFailures !== 0 ||
        state.push.circuitOpenUntil !== 0
      ) {
        state.push.consecutiveFailures = 0
        state.push.circuitOpenUntil = 0
        try {
          saveState(state, statePath)
        } catch (saveError) {
          core.debug(
            `[fileSyncMetrics] failed to persist push state ${statePath}: ${errorText(saveError)}`
          )
        }
      }
    } catch (pushError) {
      state.push.consecutiveFailures += 1
      if (
        state.push.consecutiveFailures >= PUSH_CIRCUIT_FAILURE_THRESHOLD &&
        state.push.circuitOpenUntil <= now
      ) {
        state.push.circuitOpenUntil = now + PUSH_CIRCUIT_OPEN_MS
      }
      try {
        saveState(state, statePath)
      } catch (saveError) {
        core.debug(
          `[fileSyncMetrics] failed to persist push state ${statePath}: ${errorText(saveError)}`
        )
      }
      const circuitNote =
        state.push.circuitOpenUntil > now
          ? `; circuit opened for ${Math.round(PUSH_CIRCUIT_OPEN_MS / 1000)}s after ${state.push.consecutiveFailures} consecutive failures`
          : `; consecutive failures=${state.push.consecutiveFailures}`
      core.warning(
        `[fileSyncMetrics] push to pushgateway failed (cluster=${fileSyncCluster()} pod=${fileSyncPod()}): ${errorText(pushError)}${circuitNote}`
      )
    }
  } catch (completeError) {
    core.debug(`[fileSyncMetrics] complete failed: ${errorText(completeError)}`)
  }
}
