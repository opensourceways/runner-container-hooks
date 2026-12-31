// Structured failure events for LTS (backlog#3715 section 1). Events are
// single JSON lines on the hook process stdout, behind a fixed marker so log
// collectors can filter them out of the job log. Metrics labels stay low
// cardinality; the event line is where richer context (pod names, paths,
// attempt counts, pod status) goes.

import { metricsCluster, metricsPod } from './config'

export const HOOK_EVENT_PREFIX = 'runner-hook-event'

export function hookEventsEnabled(): boolean {
  const raw = (process.env['RUNNER_HOOK_EVENTS'] || '').trim().toLowerCase()
  return !(raw === 'off' || raw === '0' || raw === 'false' || raw === 'no')
}

/**
 * Writes `<marker> {"event":..., "cluster":..., "pod":..., "ts":..., ...fields}`
 * to stdout. Never throws: events are best-effort like the metrics.
 */
export function emitHookEvent(
  event: string,
  fields: Record<string, unknown>
): void {
  if (!hookEventsEnabled()) {
    return
  }
  try {
    const line = JSON.stringify({
      event,
      cluster: metricsCluster(),
      pod: metricsPod(),
      ts: new Date().toISOString(),
      ...fields
    })
    process.stdout.write(`${HOOK_EVENT_PREFIX} ${line}\n`)
  } catch {
    // ignore: a broken event must never affect the hook
  }
}
