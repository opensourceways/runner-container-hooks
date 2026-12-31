// Kubernetes API call metrics domain (backlog#3626 business-11 runner-exec).
//
//   ci_runner_hook_k8s_api_requests_total{operation,result}
//       Counter of Kubernetes API calls made by the hooks.
//       operation ∈ read_pod | create_pod | delete_pod | list_pods | list_events
//                  | read_secret | create_secret | delete_secret | list_secrets
//                  | read_job | access_review | other
//       result    ∈ ok | timeout | forbidden | not_found | conflict | api_error
//                  | client_error
//   ci_runner_hook_k8s_api_duration_seconds{operation}
//       Histogram of Kubernetes API call durations (success or failure).
//
// This gives the aggregator direct evidence for failures such as
// "k8s API call timed out after 15000 ms", which log rules can only guess at.
// Calls are wrapped transparently through trackK8sApi(); the wrapper never
// changes the call's result or timing beyond the bookkeeping.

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

export const K8S_OPERATIONS = [
  'read_pod',
  'create_pod',
  'delete_pod',
  'list_pods',
  'list_events',
  'read_secret',
  'create_secret',
  'delete_secret',
  'list_secrets',
  'read_job',
  'access_review',
  'other'
] as const

export type K8sOperation = (typeof K8S_OPERATIONS)[number]

export const K8S_RESULTS = [
  'ok',
  'timeout',
  'forbidden',
  'not_found',
  'conflict',
  'api_error',
  'client_error'
] as const

export type K8sResult = (typeof K8S_RESULTS)[number]

export const K8S_API_DURATION_BUCKETS = [
  0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 15, 30, 60
]

export interface K8sOperationState {
  requests: Record<K8sResult, number>
  duration: HistogramState
}

export type K8sApiState = Record<K8sOperation, K8sOperationState>

const OPERATION_BY_METHOD: Record<string, K8sOperation> = {
  readNamespacedPod: 'read_pod',
  createNamespacedPod: 'create_pod',
  deleteNamespacedPod: 'delete_pod',
  listNamespacedPod: 'list_pods',
  listNamespacedEvent: 'list_events',
  readNamespacedSecret: 'read_secret',
  createNamespacedSecret: 'create_secret',
  deleteNamespacedSecret: 'delete_secret',
  listNamespacedSecret: 'list_secrets',
  readNamespacedJob: 'read_job',
  createSelfSubjectAccessReview: 'access_review'
}

/** Maps a @kubernetes/client-node method name onto the operation label. */
export function k8sOperationName(method: string): K8sOperation {
  return OPERATION_BY_METHOD[method] ?? 'other'
}

function newOperationState(): K8sOperationState {
  const requests = {} as Record<K8sResult, number>
  for (const result of K8S_RESULTS) {
    requests[result] = 0
  }
  return { requests, duration: newHistogramState(K8S_API_DURATION_BUCKETS) }
}

export function newK8sApiState(): K8sApiState {
  const state = {} as K8sApiState
  for (const operation of K8S_OPERATIONS) {
    state[operation] = newOperationState()
  }
  return state
}

export function normalizeK8sApiState(raw: unknown): K8sApiState {
  const state = newK8sApiState()
  if (!raw || typeof raw !== 'object') {
    return state
  }
  const source = raw as Record<string, unknown>
  for (const operation of K8S_OPERATIONS) {
    const opRaw = source[operation]
    if (!opRaw || typeof opRaw !== 'object') {
      continue
    }
    const opSource = opRaw as Record<string, unknown>
    state[operation].duration = normalizeHistogramState(
      opSource.duration,
      K8S_API_DURATION_BUCKETS
    )
    const requests = opSource.requests
    if (requests && typeof requests === 'object') {
      for (const result of K8S_RESULTS) {
        const value = (requests as Record<string, unknown>)[result]
        state[operation].requests[result] =
          typeof value === 'number' && Number.isFinite(value) && value >= 0
            ? value
            : 0
      }
    }
  }
  return state
}

/** Maps a thrown value onto the result label (HTTP status or transport error). */
export function classifyK8sResult(error: unknown): K8sResult {
  const record = (error && typeof error === 'object' ? error : {}) as Record<
    string,
    unknown
  >
  const code = record.code
  // Node transport errors carry string codes; ApiException carries HTTP status.
  if (typeof code === 'number') {
    if (code === 403) return 'forbidden'
    if (code === 404) return 'not_found'
    if (code === 409) return 'conflict'
    if (code >= 500) return 'api_error'
    return 'client_error'
  }
  const text = errorText(error)
  if (
    code === 'ETIMEDOUT' ||
    code === 'ESOCKETTIMEDOUT' ||
    /timed out|timeout|deadline exceeded|ETIMEDOUT|ESOCKETTIMEDOUT/i.test(text)
  ) {
    return 'timeout'
  }
  return 'client_error'
}

export function renderK8sApiMetrics(state: K8sApiState): string {
  const requests: CounterRow[] = K8S_OPERATIONS.flatMap(operation =>
    K8S_RESULTS.map(result => ({
      labels: [
        ['operation', operation],
        ['result', result]
      ] as LabelSet,
      value: state[operation].requests[result]
    }))
  )
  const durations = K8S_OPERATIONS.map(operation =>
    histogramRow(
      [['operation', operation]] as LabelSet,
      state[operation].duration
    )
  )
  return (
    renderCounter(
      'ci_runner_hook_k8s_api_requests_total',
      'Kubernetes API calls made by the runner container hooks, by operation and result.',
      requests
    ) +
    renderHistogram(
      'ci_runner_hook_k8s_api_duration_seconds',
      'Duration of Kubernetes API calls made by the runner container hooks, by operation.',
      K8S_API_DURATION_BUCKETS,
      durations
    )
  )
}

export const K8S_API_METRICS_DOMAIN: MetricsDomain<K8sApiState> = {
  key: 'k8sApi',
  normalize: normalizeK8sApiState,
  render: renderK8sApiMetrics
}

export interface K8sApiMetrics {
  /** Runs `call`, recording its outcome and duration under `method`. */
  track<T>(method: string, call: () => Promise<T>): Promise<T>
  /**
   * Wraps a @kubernetes/client-node API object so every method call is
   * tracked. Non-promise members pass through untouched.
   */
  wrapApi<T extends object>(api: T): T
}

export function createK8sApiMetrics(reporter: MetricsReporter): K8sApiMetrics {
  reporter.register(K8S_API_METRICS_DOMAIN)

  function operationState(
    operation: K8sOperation,
    apply: (state: K8sOperationState) => void
  ): void {
    const state = reporter.load()
    apply(reporter.domainState(state, K8S_API_METRICS_DOMAIN)[operation])
    reporter.persist(state)
  }

  async function track<T>(method: string, call: () => Promise<T>): Promise<T> {
    const operation = k8sOperationName(method)
    const startedAt = Date.now()
    try {
      const result = await call()
      try {
        operationState(operation, state => {
          state.requests.ok += 1
          observeHistogramState(
            state.duration,
            K8S_API_DURATION_BUCKETS,
            (Date.now() - startedAt) / 1000
          )
        })
      } catch {
        // metrics must never break the call
      }
      return result
    } catch (error) {
      try {
        const result = classifyK8sResult(error)
        operationState(operation, state => {
          state.requests[result] += 1
          observeHistogramState(
            state.duration,
            K8S_API_DURATION_BUCKETS,
            (Date.now() - startedAt) / 1000
          )
        })
        if (result !== 'ok' && result !== 'not_found') {
          emitHookEvent('k8s_api_error', {
            operation,
            result,
            message: errorText(error).slice(0, 2000)
          })
        }
      } catch {
        // metrics must never break the call
      }
      throw error
    }
  }

  function wrapApi<T extends object>(api: T): T {
    return new Proxy(api, {
      get(target, property, receiver) {
        const value = Reflect.get(target, property, receiver)
        if (typeof value !== 'function') {
          return value
        }
        const method = String(property)
        return function (this: unknown, ...args: unknown[]): unknown {
          const result = (value as (...a: unknown[]) => unknown).apply(
            target,
            args
          )
          if (
            result &&
            typeof (result as { then?: unknown }).then === 'function'
          ) {
            return track(method, async () => result)
          }
          return result
        }
      }
    })
  }

  return { track, wrapApi }
}
