// JSON state file shared by all metrics domains of one hook process. Every
// hook invocation is a new short-lived process, so cumulative counters must be
// persisted between processes; the file is written atomically (tmp + rename)
// and read defensively (any garbage becomes a zero state).

import * as fs from 'fs'
import * as path from 'path'

export function nonNegativeNumber(value: unknown): number {
  return typeof value === 'number' && Number.isFinite(value) && value >= 0
    ? value
    : 0
}

/** Per-group push circuit breaker, persisted so it survives across processes. */
export interface PushCircuitState {
  consecutiveFailures: number
  // Epoch milliseconds; while Date.now() < circuitOpenUntil, pushes are skipped.
  circuitOpenUntil: number
}

export function newPushCircuitState(): PushCircuitState {
  return { consecutiveFailures: 0, circuitOpenUntil: 0 }
}

export function normalizePushCircuitState(raw: unknown): PushCircuitState {
  const state = newPushCircuitState()
  if (!raw || typeof raw !== 'object') {
    return state
  }
  const source = raw as Record<string, unknown>
  state.consecutiveFailures = nonNegativeNumber(source.consecutiveFailures)
  state.circuitOpenUntil = nonNegativeNumber(source.circuitOpenUntil)
  return state
}

export const METRICS_STATE_VERSION = 1

/**
 * On-disk layout: a version marker, the shared push circuit state and one
 * top-level key per metrics domain. Each domain normalizes its own key.
 */
export interface PersistedMetricsState {
  version: number
  push: PushCircuitState
  [domainKey: string]: unknown
}

export function newPersistedMetricsState(): PersistedMetricsState {
  return { version: METRICS_STATE_VERSION, push: newPushCircuitState() }
}

export interface StateFileRead {
  // undefined when the file is missing or unreadable.
  raw: unknown
  // undefined when the read succeeded (including "file does not exist").
  error: unknown
}

export function readStateFile(statePath: string): StateFileRead {
  try {
    if (!fs.existsSync(statePath)) {
      return { raw: undefined, error: undefined }
    }
    return {
      raw: JSON.parse(fs.readFileSync(statePath, 'utf8')),
      error: undefined
    }
  } catch (error) {
    return { raw: undefined, error }
  }
}

/** Atomic write. Throws on failure; callers decide how to log. */
export function writeStateFile(
  statePath: string,
  state: PersistedMetricsState
): void {
  const tmpPath = `${statePath}.tmp.${process.pid}`
  fs.mkdirSync(path.dirname(statePath), { recursive: true })
  fs.writeFileSync(tmpPath, JSON.stringify(state), 'utf8')
  fs.renameSync(tmpPath, statePath)
}

/**
 * In-process cache keyed by state file path: several hook entry points may
 * run within one process and must keep mutating the same snapshot.
 */
export class MetricsStateStore {
  private cachedPath: string | undefined
  private cachedState: PersistedMetricsState | undefined

  peek(statePath: string): PersistedMetricsState | undefined {
    return this.cachedState && this.cachedPath === statePath
      ? this.cachedState
      : undefined
  }

  remember(statePath: string, state: PersistedMetricsState): void {
    this.cachedPath = statePath
    this.cachedState = state
  }

  reset(): void {
    this.cachedPath = undefined
    this.cachedState = undefined
  }
}
