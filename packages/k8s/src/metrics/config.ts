// Environment configuration shared by every runner hook metrics domain. Each
// value is read from the environment at call time: hook processes are
// short-lived and tests swap the environment between cases.

import * as os from 'os'
import * as path from 'path'

export function envValue(name: string): string {
  const value = process.env[name]
  return value ? value.trim() : ''
}

/** Pushgateway base URL, or '' when metrics pushing is disabled. */
export function pushgatewayUrl(): string {
  return envValue('RUNNER_HOOK_PUSHGATEWAY_URL') || envValue('PUSHGATEWAY_URL')
}

/** Low-cardinality identity of the running hook, used as group labels. */
export function metricsCluster(): string {
  return (
    envValue('RUNNER_HOOK_CLUSTER') || envValue('CLUSTER_NAME') || 'unknown'
  )
}

export function metricsPod(): string {
  return (
    envValue('ACTIONS_RUNNER_POD_NAME') || envValue('HOSTNAME') || 'unknown'
  )
}

/**
 * 0 (default): cleanupJob() deletes the pod's Pushgateway group itself.
 * >0: the group is left for the central cleanup job to delete after this
 * many seconds, so short-lived jobs still get scraped.
 */
export function metricsRetentionSeconds(): number {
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

/**
 * Single state file shared by all domains of one hook process. The default
 * name predates the multi-domain layout and is kept so existing runner pools
 * keep writing to the same path.
 */
export function metricsStateFilePath(): string {
  return (
    envValue('RUNNER_HOOK_METRICS_STATE_FILE') ||
    path.join(os.tmpdir(), 'runner-hook-file-sync-metrics.json')
  )
}

/**
 * Value for an Authorization: Basic header, only when the environment already
 * provides credentials. Runner pod env is readable by every CI job step, so
 * deployments should NOT inject PUSHGATEWAY_PASSWORD; see metrics.ts.
 */
export function pushgatewayAuthorization(): string | undefined {
  const user = envValue('PUSHGATEWAY_USER')
  if (!user) {
    return undefined
  }
  const password = envValue('PUSHGATEWAY_PASSWORD')
  return `Basic ${Buffer.from(`${user}:${password}`).toString('base64')}`
}
