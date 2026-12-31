// Hook lifecycle metrics domain (backlog#3626 business-11 / #3645
// "container_init"): a safety net over every hook entry point so a hook that
// throws for a reason no other domain classifies is still visible.
//
//   ci_runner_hook_invocations_total{hook}
//       Counter of hook invocations, one per hook process.
//       hook ∈ prepare-job | run-script-step | run-container-step | cleanup-job
//   ci_runner_hook_errors_total{hook,error_kind}
//       Counter of hook invocations that ended in an uncaught error.
//       error_kind ∈ timeout | k8s_api | exec | internal
//
// Each invocation is persisted at hook start (cheap, no push) and published
// when the hook returns, so a hook process that dies mid-way still has its
// invocation on disk and the next hook process publishes it.

import { MetricsDomain, MetricsReporter } from '../reporter'
import { nonNegativeNumber } from '../state-store'
import { emitHookEvent } from '../events'
import { errorText } from '../errors'
import { CounterRow, LabelSet, renderCounter } from '../registry'

export type HookName =
  | 'prepare-job'
  | 'run-script-step'
  | 'run-container-step'
  | 'cleanup-job'

export type HookErrorKind = 'timeout' | 'k8s_api' | 'exec' | 'internal'

export const HOOK_NAMES: HookName[] = [
  'prepare-job',
  'run-script-step',
  'run-container-step',
  'cleanup-job'
]

export const HOOK_ERROR_KINDS: HookErrorKind[] = [
  'timeout',
  'k8s_api',
  'exec',
  'internal'
]

export interface HookState {
  invocations: number
  errors: Record<HookErrorKind, number>
}

export type HookLifecycleState = Record<HookName, HookState>

function newHookState(): HookState {
  return {
    invocations: 0,
    errors: { timeout: 0, k8s_api: 0, exec: 0, internal: 0 }
  }
}

export function newHookLifecycleState(): HookLifecycleState {
  const state = {} as HookLifecycleState
  for (const hook of HOOK_NAMES) {
    state[hook] = newHookState()
  }
  return state
}

export function normalizeHookLifecycleState(raw: unknown): HookLifecycleState {
  const state = newHookLifecycleState()
  if (!raw || typeof raw !== 'object') {
    return state
  }
  const source = raw as Record<string, unknown>
  for (const hook of HOOK_NAMES) {
    const hookRaw = source[hook]
    if (!hookRaw || typeof hookRaw !== 'object') {
      continue
    }
    const hookSource = hookRaw as Record<string, unknown>
    state[hook].invocations = nonNegativeNumber(hookSource.invocations)
    const errors = hookSource.errors
    if (errors && typeof errors === 'object') {
      for (const kind of HOOK_ERROR_KINDS) {
        state[hook].errors[kind] = nonNegativeNumber(
          (errors as Record<string, unknown>)[kind]
        )
      }
    }
  }
  return state
}

/** Maps any thrown value onto the coarse error_kind label. */
export function classifyHookError(error: unknown): HookErrorKind {
  const text = errorText(error)
  const record = (error && typeof error === 'object' ? error : {}) as Record<
    string,
    unknown
  >
  if (/timed out|timeout|deadline exceeded/i.test(text)) {
    return 'timeout'
  }
  const code = record.code
  if (code === 'ETIMEDOUT' || code === 'ESOCKETTIMEDOUT') {
    return 'timeout'
  }
  // @kubernetes/client-node ApiException carries the HTTP status in `code`.
  if (typeof code === 'number' && code >= 100) {
    return 'k8s_api'
  }
  if (
    /exec|tar|cp(To|From)Pod|transfer|listing verification|script step/i.test(
      text
    )
  ) {
    return 'exec'
  }
  return 'internal'
}

export function renderHookLifecycleMetrics(state: HookLifecycleState): string {
  const hookLabels = (hook: HookName): LabelSet => [['hook', hook]]
  const invocations: CounterRow[] = HOOK_NAMES.map(hook => ({
    labels: hookLabels(hook),
    value: state[hook].invocations
  }))
  const errors: CounterRow[] = HOOK_NAMES.flatMap(hook =>
    HOOK_ERROR_KINDS.map(kind => ({
      labels: [
        ['hook', hook],
        ['error_kind', kind]
      ] as LabelSet,
      value: state[hook].errors[kind]
    }))
  )
  return (
    renderCounter(
      'ci_runner_hook_invocations_total',
      'Runner container hook invocations, by hook.',
      invocations
    ) +
    renderCounter(
      'ci_runner_hook_errors_total',
      'Runner container hook invocations that ended in an uncaught error, by hook and error kind.',
      errors
    )
  )
}

export const HOOK_LIFECYCLE_METRICS_DOMAIN: MetricsDomain<HookLifecycleState> =
  {
    key: 'hooks',
    normalize: normalizeHookLifecycleState,
    render: renderHookLifecycleMetrics
  }

export interface HookLifecycleMetrics {
  /** Persists one invocation of `hook` without pushing. Never throws. */
  recordInvocation(hook: HookName): void
  /** Persists one uncaught error of `hook` and emits a hook_error event. */
  recordError(hook: HookName, error: unknown): void
  /**
   * Runs one hook invocation: counts it up front, counts and reports an
   * uncaught error, and publishes the snapshot before returning (the hook
   * process exits right after, which would cut off an in-flight push).
   */
  run<T>(hook: HookName, fn: () => Promise<T>): Promise<T>
}

export function createHookLifecycleMetrics(
  reporter: MetricsReporter
): HookLifecycleMetrics {
  reporter.register(HOOK_LIFECYCLE_METRICS_DOMAIN)

  function bump(hook: HookName, apply: (hookState: HookState) => void): void {
    const state = reporter.load()
    apply(reporter.domainState(state, HOOK_LIFECYCLE_METRICS_DOMAIN)[hook])
    reporter.persist(state)
  }

  function recordInvocation(hook: HookName): void {
    try {
      bump(hook, hookState => {
        hookState.invocations += 1
      })
    } catch {
      // metrics must never break the hook
    }
  }

  function recordError(hook: HookName, error: unknown): void {
    try {
      const kind = classifyHookError(error)
      bump(hook, hookState => {
        hookState.errors[kind] += 1
      })
      emitHookEvent('hook_error', {
        hook,
        error_kind: kind,
        message: errorText(error).slice(0, 2000)
      })
    } catch {
      // metrics must never break the hook
    }
  }

  async function run<T>(hook: HookName, fn: () => Promise<T>): Promise<T> {
    recordInvocation(hook)
    try {
      return await fn()
    } catch (error) {
      recordError(hook, error)
      throw error
    } finally {
      await reporter.publish(reporter.load())
    }
  }

  return { recordInvocation, recordError, run }
}
