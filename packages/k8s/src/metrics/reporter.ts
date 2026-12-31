// The reporter ties the pieces together for one hook process: it loads the
// shared state file, normalizes every registered domain, and publishes the
// union of all domains as ONE cumulative snapshot to the pod's Pushgateway
// group. Domains never talk to the Pushgateway themselves: a PUT replaces the
// whole group, so a domain pushing alone would wipe the others.

import * as core from '@actions/core'

import {
  metricsCluster,
  metricsPod,
  metricsStateFilePath,
  pushgatewayUrl
} from './config'
import { errorText } from './errors'
import { LabelSet } from './registry'
import {
  applyPushFailure,
  applyPushSuccess,
  buildPushgatewayGroupUrl,
  circuitIsOpen,
  PUSH_CIRCUIT_OPEN_MS,
  requestPushgateway
} from './pushgateway'
import {
  MetricsStateStore,
  newPersistedMetricsState,
  normalizePushCircuitState,
  PersistedMetricsState,
  readStateFile,
  writeStateFile
} from './state-store'

export interface MetricsDomain<State> {
  /** Top-level key under which this domain's state is persisted. */
  readonly key: string
  /** Defensive read: missing or garbage input becomes a zero state. */
  normalize(raw: unknown): State
  /** Prometheus text exposition fragment for this domain (ends with '\n'). */
  render(state: State): string
}

// Type-erased view so domains with different state types share one reporter.
interface RegisteredDomain {
  readonly key: string
  normalize(raw: unknown): unknown
  render(state: unknown): string
}

export interface MetricsReporterOptions {
  logPrefix: string
  jobName: string
  groupLabels: () => LabelSet
}

export class MetricsReporter {
  private readonly options: MetricsReporterOptions
  private readonly domains: RegisteredDomain[] = []
  private readonly store = new MetricsStateStore()

  constructor(options: MetricsReporterOptions) {
    this.options = options
  }

  // Must be called before the first load(); later registrations are ignored
  // by an already cached snapshot.
  register<State>(domain: MetricsDomain<State>): void {
    this.domains.push(domain)
  }

  /** Forgets the in-memory snapshot; the next load() re-reads the file. */
  reset(): void {
    this.store.reset()
  }

  load(): PersistedMetricsState {
    const statePath = metricsStateFilePath()
    const cached = this.store.peek(statePath)
    if (cached) {
      return cached
    }
    const state = newPersistedMetricsState()
    const { raw, error } = readStateFile(statePath)
    if (error !== undefined) {
      core.debug(
        `${this.options.logPrefix} ignoring unreadable state file ${statePath}: ${errorText(error)}`
      )
    }
    const source =
      raw && typeof raw === 'object'
        ? (raw as Record<string, unknown>)
        : undefined
    if (source) {
      state.push = normalizePushCircuitState(source.push)
    }
    // Domains are always normalized (missing key -> zero state) so callers
    // can rely on every registered domain being present.
    for (const domain of this.domains) {
      state[domain.key] = domain.normalize(source?.[domain.key])
    }
    this.store.remember(statePath, state)
    return state
  }

  /** Typed view of one domain's (already normalized) state. */
  domainState<State>(
    state: PersistedMetricsState,
    domain: MetricsDomain<State>
  ): State {
    return state[domain.key] as State
  }

  /**
   * Persists the snapshot without pushing. Used when a hook wants a counter
   * on disk early (e.g. at invocation start) so a later crash in the same
   * process cannot lose it; the next publish() carries it to the Pushgateway.
   * Never throws.
   */
  persist(state: PersistedMetricsState): void {
    const statePath = metricsStateFilePath()
    try {
      writeStateFile(statePath, state)
    } catch (saveError) {
      core.debug(
        `${this.options.logPrefix} failed to persist state ${statePath}: ${errorText(saveError)}`
      )
    }
  }

  /**
   * Persists the snapshot, then pushes the union of all domains. Pushes are
   * bounded by the per-group circuit breaker. Never throws: metrics are
   * best-effort and must not fail a job step.
   */
  async publish(state: PersistedMetricsState): Promise<void> {
    const prefix = this.options.logPrefix
    const statePath = metricsStateFilePath()
    try {
      this.persist(state)
      const url = pushgatewayUrl()
      if (!url) {
        return
      }
      const now = Date.now()
      if (circuitIsOpen(state.push, now)) {
        core.debug(
          `${prefix} push skipped: circuit open until ${state.push.circuitOpenUntil} (${this.identity()})`
        )
        return
      }
      try {
        await requestPushgateway(
          this.groupUrl(url),
          'PUT',
          this.domains.map(domain => domain.render(state[domain.key])).join('')
        )
        if (applyPushSuccess(state.push)) {
          this.persistPushState(state, statePath)
        }
      } catch (pushError) {
        applyPushFailure(state.push, now)
        this.persistPushState(state, statePath)
        const circuitNote =
          state.push.circuitOpenUntil > now
            ? `; circuit opened for ${Math.round(PUSH_CIRCUIT_OPEN_MS / 1000)}s after ${state.push.consecutiveFailures} consecutive failures`
            : `; consecutive failures=${state.push.consecutiveFailures}`
        core.warning(
          `${prefix} push to pushgateway failed (${this.identity()}): ${errorText(pushError)}${circuitNote}`
        )
      }
    } catch (publishError) {
      core.debug(`${prefix} publish failed: ${errorText(publishError)}`)
    }
  }

  /**
   * Removes this pod's Pushgateway group (runner teardown without retention).
   * Best-effort: never throws.
   */
  async deleteGroup(): Promise<void> {
    const url = pushgatewayUrl()
    if (!url) {
      return
    }
    const prefix = this.options.logPrefix
    try {
      await requestPushgateway(this.groupUrl(url), 'DELETE', undefined)
      core.debug(`${prefix} deleted pushgateway group (${this.identity()})`)
    } catch (deleteError) {
      core.warning(
        `${prefix} delete pushgateway group failed (${this.identity()}): ${errorText(deleteError)}`
      )
    }
  }

  private groupUrl(baseUrl: string): string {
    return buildPushgatewayGroupUrl(
      baseUrl,
      this.options.jobName,
      this.options.groupLabels()
    )
  }

  private persistPushState(
    state: PersistedMetricsState,
    statePath: string
  ): void {
    try {
      writeStateFile(statePath, state)
    } catch (saveError) {
      core.debug(
        `${this.options.logPrefix} failed to persist push state ${statePath}: ${errorText(saveError)}`
      )
    }
  }

  private identity(): string {
    return this.options
      .groupLabels()
      .map(([name, value]) => `${name}=${value}`)
      .join(' ')
  }
}

/** Pushgateway job name shared by every runner hook metrics domain. */
export const HOOK_METRICS_JOB = 'ci_runner_hook'

let hookReporter: MetricsReporter | undefined

/** Process-wide reporter every hook entry point shares. */
export function getHookMetricsReporter(): MetricsReporter {
  if (!hookReporter) {
    hookReporter = new MetricsReporter({
      logPrefix: '[hookMetrics]',
      jobName: HOOK_METRICS_JOB,
      groupLabels: (): LabelSet => [
        ['cluster', metricsCluster()],
        ['pod', metricsPod()]
      ]
    })
  }
  return hookReporter
}
