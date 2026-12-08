import * as core from '@actions/core'
import * as k8s from '@kubernetes/client-node'
import { getPodByName } from '../k8s'
import { getRunnerPodName, JOB_CONTAINER_NAME } from './constants'

/**
 * Placement logging.
 *
 * The runner pod and the job pod usually land on different nodes, and with the
 * federated (Karmada + arc-fedsched) scale sets they can even land in different
 * clusters. When a job fails inside "Initialize containers" the log otherwise
 * says nothing about WHERE it was supposed to run, which makes triage painful.
 *
 * These helpers print a small framed block to the job log (via `core.info`, so
 * it is visible without `ACTIONS_STEP_DEBUG`) describing:
 *   - the runner pod: scale set, name, node
 *   - the job pod: name, node, NPU/CPU/memory requests, QoS class
 *   - Karmada bookkeeping visible on the member-cluster pod (execution cluster,
 *     propagation policy, node reservation group)
 *
 * Everything here is best-effort: a missing RBAC permission, a pod that is
 * already gone or an unexpected API shape must never fail the job.
 */

export const ENV_LOG_PLACEMENT = 'ACTIONS_RUNNER_K8S_LOG_PLACEMENT'

/** Longest value rendered inside the box; longer values are ellipsized. */
const MAX_VALUE_LENGTH = 96

/**
 * ANSI SGR sequences, the only formatting the Actions log understands. They are
 * zero-width, so they are applied *after* the column widths are computed and
 * never change the alignment of the frame.
 */
const ANSI_BOLD = '\u001b[1m'
const ANSI_RESET = '\u001b[0m'

/** Tolerations written by arc-fedsched to mark the reserved node group. */
const RESERVATION_TAINT_KEY = 'ascend-ci.com/reserved'

/** Karmada prefixes the execution-space namespace with this string. */
const KARMADA_EXECUTION_SPACE_PREFIX = 'karmada-es-'

const FALSE_LIKE = new Set(['0', 'false', 'no', 'off'])

const IPV4_PATTERN = /^(\d{1,3})\.(\d{1,3})\.(\d{1,3})\.(\d{1,3})$/

/** Resources that mean "NPU" on Ascend clusters (a2/a3 and A5 naming). */
const NPU_RESOURCE_KEYS = new Set([
  'huawei.com/ascend-1980',
  'huawei.com/Ascend910',
  'huawei.com/npu'
])

export interface PlacementRow {
  label: string
  value: string
  /** Render the whole value in bold. */
  bold?: boolean
  /**
   * Substrings of the value to render in bold, for rows that mix an important
   * field with secondary ones (e.g. `cluster=` inside the `karmada` row).
   */
  boldParts?: string[]
}

/**
 * Placement logging is on by default; `ACTIONS_RUNNER_K8S_LOG_PLACEMENT=false`
 * turns it off. Unrecognized values keep the default (on) so a typo never
 * silently removes diagnostics.
 */
export function placementLoggingEnabled(): boolean {
  const raw = (process.env[ENV_LOG_PLACEMENT] ?? '').trim().toLowerCase()
  if (!raw) {
    return true
  }
  return !FALSE_LIKE.has(raw)
}

function truncate(value: string, max: number): string {
  if (value.length <= max) {
    return value
  }
  return `${value.slice(0, max - 3)}...`
}

/**
 * Node names on these clusters are node IPs and some of the repositories using
 * these runners are public, so only the last octet is kept: `192.168.0.53`
 * becomes `xxx.xxx.xxx.53`. The last octet still identifies the node uniquely
 * within a cluster, while the internal subnet is not published. Non-IPv4 node
 * names are printed unchanged.
 */
export function maskNodeName(name: string | undefined): string {
  if (!name) {
    return '(unknown)'
  }
  const match = IPV4_PATTERN.exec(name)
  if (!match) {
    return name
  }
  return `xxx.xxx.xxx.${match[4]}`
}

/**
 * Renders rows as a k9s-like framed block: top and bottom rules close with a
 * corner, rows have no side bars so no trailing whitespace is needed, and every
 * value starts in the same column. The rules are two columns wider than the
 * longest row, mirroring the two-space inset on the left.
 *
 * ```
 * ┌─ runner-container-hooks ────────────────────────────────┐
 *   scale set   linux-aarch64-a3-800i-feds-2
 *   runner node xxx.xxx.xxx.155
 * └─────────────────────────────────────────────────────────┘
 * ```
 *
 * Rows with an empty value are dropped so a partially-known placement still
 * renders without blank holes. Returns '' when nothing is left to print.
 *
 * `bold` / `boldParts` values are wrapped in ANSI SGR sequences after the widths
 * have been computed, so the frame stays aligned in any viewer that renders (or
 * strips) them.
 */
export function renderPlacementBox(
  rows: PlacementRow[],
  title = 'runner-container-hooks'
): string {
  const normalized = rows
    .filter(row => row && row.value !== undefined && row.value !== null)
    .map(row => ({
      label: row.label,
      value: truncate(
        `${row.value}`.replace(/[\r\n\t]+/g, ' ').trim(),
        MAX_VALUE_LENGTH
      ),
      bold: row.bold === true,
      boldParts: row.boldParts ?? []
    }))
    .filter(row => row.value.length > 0)

  if (normalized.length === 0) {
    return ''
  }

  const labelWidth = Math.max(...normalized.map(row => row.label.length))
  const valueWidth = Math.max(...normalized.map(row => row.value.length))
  // '  ' + label + '  ' + value
  const contentWidth = 4 + labelWidth + valueWidth
  // The rules are two columns wider than the longest row so the frame has the
  // same two-column inset on the right as the rows have on the left.
  const totalWidth = Math.max(contentWidth + 2, title.length + 6)

  const lines = [`┌─ ${title} ${'─'.repeat(totalWidth - title.length - 5)}┐`]
  for (const row of normalized) {
    lines.push(
      `  ${row.label.padEnd(labelWidth)}  ${emphasize(
        row.value,
        row.bold,
        row.boldParts
      )}`
    )
  }
  lines.push(`└${'─'.repeat(totalWidth - 2)}┘`)

  return lines.join('\n')
}

function emphasize(value: string, bold: boolean, boldParts: string[]): string {
  if (bold) {
    return `${ANSI_BOLD}${value}${ANSI_RESET}`
  }
  let result = value
  for (const part of boldParts) {
    if (part) {
      result = result.split(part).join(`${ANSI_BOLD}${part}${ANSI_RESET}`)
    }
  }
  return result
}

/**
 * Rows describing the pod that runs the GitHub Actions runner agent itself.
 * Its node is where "Set up job" executed; it is NOT necessarily the node the
 * workflow steps run on.
 */
export function runnerPlacementRows(
  runnerPod: k8s.V1Pod | undefined
): PlacementRow[] {
  if (!runnerPod) {
    return []
  }

  const labels = runnerPod.metadata?.labels ?? {}
  const rows: PlacementRow[] = []

  const scaleSet = labels['actions.github.com/scale-set-name']
  if (scaleSet) {
    rows.push({ label: 'scale set', value: scaleSet, bold: true })
  }
  if (runnerPod.metadata?.name) {
    rows.push({ label: 'runner pod', value: runnerPod.metadata.name })
  }
  rows.push({
    label: 'runner node',
    bold: true,
    value: runnerPod.spec?.nodeName
      ? maskNodeName(runnerPod.spec.nodeName)
      : '(unscheduled)'
  })

  return rows
}

/**
 * Rows describing the pod created by `prepare_job`, i.e. where the workflow
 * steps actually execute.
 */
export function jobPlacementRows(
  podName: string | undefined,
  pod: k8s.V1Pod | undefined,
  timeToRunningMs?: number
): PlacementRow[] {
  if (!podName) {
    return []
  }

  const rows: PlacementRow[] = [{ label: 'job pod', value: podName }]

  const node = pod?.spec?.nodeName ? maskNodeName(pod.spec.nodeName) : undefined
  let nodeValue =
    node || (pod ? `(${pod.status?.phase ?? 'unscheduled'})` : '(unknown)')
  if (node && timeToRunningMs !== undefined && timeToRunningMs > 0) {
    nodeValue += `  (+${Math.round(timeToRunningMs / 1000)}s to Running)`
  }
  rows.push({ label: 'job node', value: nodeValue, bold: true })

  const container =
    pod?.spec?.containers?.find(c => c.name === JOB_CONTAINER_NAME) ??
    pod?.spec?.containers?.[0]
  if (!container) {
    return rows
  }

  const npu = npuResource(container)
  if (npu) {
    rows.push({ label: 'npu', value: `${npu.key} x${npu.count}` })
  }

  const resources = formatResources(container)
  const qos = pod?.status?.qosClass
  const resourcesValue = [resources, qos ? `qos=${qos}` : '']
    .filter(part => part.length > 0)
    .join('  ')
  if (resourcesValue) {
    rows.push({ label: 'resources', value: resourcesValue })
  }

  return rows
}

/**
 * One row with what Karmada stamped onto the member-cluster runner pod. This is
 * the only scheduling context reachable from inside the job: the full
 * arc-fedsched decision record (queue time, grant node/units, deadline) lives on
 * the ResourceBinding in the Karmada control plane, which the runner's
 * ServiceAccount has no access to.
 */
export function karmadaPlacementRow(
  runnerPod: k8s.V1Pod | undefined,
  jobPod: k8s.V1Pod | undefined
): PlacementRow[] {
  if (!runnerPod) {
    return []
  }

  const annotations = runnerPod.metadata?.annotations ?? {}
  const parts: string[] = []
  const boldParts: string[] = []

  const workNamespace = annotations['work.karmada.io/namespace']
  if (workNamespace) {
    const cluster = workNamespace.startsWith(KARMADA_EXECUTION_SPACE_PREFIX)
      ? workNamespace.slice(KARMADA_EXECUTION_SPACE_PREFIX.length)
      : workNamespace
    const clusterPart = `cluster=${cluster}`
    parts.push(clusterPart)
    boldParts.push(clusterPart)
  } else {
    parts.push('cluster=(not Karmada-managed)')
  }

  const policy = annotations['propagationpolicy.karmada.io/name']
  if (policy) {
    parts.push(`policy=${policy}`)
  }

  const reservation = reservationGroup(runnerPod) ?? reservationGroup(jobPod)
  if (reservation) {
    parts.push(`reservation=${reservation}`)
  }

  const row: PlacementRow = {
    label: 'karmada',
    value: parts.join('  ')
  }
  if (boldParts.length > 0) {
    row.boldParts = boldParts
  }
  return [row]
}

function reservationGroup(pod: k8s.V1Pod | undefined): string | undefined {
  const toleration = pod?.spec?.tolerations?.find(
    t => t.key === RESERVATION_TAINT_KEY
  )
  return toleration?.value || undefined
}

function npuResource(
  container: k8s.V1Container
): { key: string; count: string } | undefined {
  const requests = container.resources?.requests ?? {}
  const limits = container.resources?.limits ?? {}
  const keys = [...Object.keys(requests), ...Object.keys(limits)]
  for (const key of keys) {
    if (!NPU_RESOURCE_KEYS.has(key) && !/npu|ascend/i.test(key)) {
      continue
    }
    const count = limits[key] ?? requests[key]
    if (count !== undefined) {
      return { key, count: `${count}` }
    }
  }
  return undefined
}

function formatResources(container: k8s.V1Container): string {
  const requests = container.resources?.requests ?? {}
  const limits = container.resources?.limits ?? {}
  const parts: string[] = []
  if (requests.cpu || limits.cpu) {
    parts.push(`cpu ${requests.cpu ?? '-'}/${limits.cpu ?? '-'}`)
  }
  if (requests.memory || limits.memory) {
    parts.push(`mem ${requests.memory ?? '-'}/${limits.memory ?? '-'}`)
  }
  return parts.join(' ')
}

async function readPodSafe(name: string): Promise<k8s.V1Pod | undefined> {
  try {
    return await getPodByName(name)
  } catch (err) {
    core.debug(
      `[placement] could not read pod ${name}: ${
        err instanceof Error ? err.message : String(err)
      }`
    )
    return undefined
  }
}

/**
 * Collects placement facts while `prepare_job` runs and prints a single framed
 * block once the outcome is known (success or failure), so a failed job still
 * shows where the runner was.
 */
export class PlacementTracker {
  jobPodName?: string

  private readonly startedAt = Date.now()
  private timeToRunningMs?: number

  /** Called once the job pod is Running, to report the setup latency. */
  markRunning(): void {
    if (this.timeToRunningMs === undefined) {
      this.timeToRunningMs = Date.now() - this.startedAt
    }
  }

  /** Never throws: placement logging must not break the hook. */
  async emit(): Promise<void> {
    if (!placementLoggingEnabled()) {
      return
    }
    try {
      const runnerPod = await readPodSafe(getRunnerPodName())
      const jobPod = this.jobPodName
        ? await readPodSafe(this.jobPodName)
        : undefined
      const rows: PlacementRow[] = [
        ...runnerPlacementRows(runnerPod),
        ...jobPlacementRows(this.jobPodName, jobPod, this.timeToRunningMs),
        ...karmadaPlacementRow(runnerPod, jobPod)
      ]
      const box = renderPlacementBox(rows)
      if (box) {
        core.info(box)
      }
    } catch (err) {
      core.debug(
        `[placement] failed to describe placement: ${
          err instanceof Error ? err.message : String(err)
        }`
      )
    }
  }
}

/**
 * Prints a single line for a container step pod. Steps create a fresh pod each
 * time, so a full box per step would drown the log; the useful fact is simply
 * which node the step ran on.
 */
export async function logStepPlacement(
  podName: string,
  image?: string
): Promise<void> {
  if (!placementLoggingEnabled()) {
    return
  }
  try {
    const pod = await readPodSafe(podName)
    const node = pod?.spec?.nodeName
      ? maskNodeName(pod.spec.nodeName)
      : '(unknown)'
    const imagePart = image ? `  image=${image}` : ''
    core.info(`[placement] step pod=${podName}  node=${node}${imagePart}`)
  } catch (err) {
    core.debug(
      `[placement] failed to describe step pod ${podName}: ${
        err instanceof Error ? err.message : String(err)
      }`
    )
  }
}
