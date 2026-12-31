import * as fs from 'fs'
import * as os from 'os'
import * as path from 'path'

import {
  HOOK_EVENT_PREFIX,
  emitHookEvent,
  hookEventsEnabled
} from '../src/metrics/events'
import {
  HOOK_LIFECYCLE_METRICS_DOMAIN,
  classifyHookError,
  createHookLifecycleMetrics
} from '../src/metrics/domains/hook-lifecycle'
import {
  K8S_API_METRICS_DOMAIN,
  classifyK8sResult,
  createK8sApiMetrics,
  k8sOperationName
} from '../src/metrics/domains/k8s-api'
import {
  POD_ONLINE_METRICS_DOMAIN,
  classifyPodOnlineFailure,
  createPodOnlineMetrics,
  summarizePodStatus
} from '../src/metrics/domains/pod-online'
import {
  STEP_OUTCOME_METRICS_DOMAIN,
  createStepOutcomeMetrics,
  stepExitCodeLabel,
  stepReason
} from '../src/metrics/domains/step-exit'
import { MetricsDomain, MetricsReporter } from '../src/metrics/reporter'

jest.mock('@actions/core', () => ({
  debug: jest.fn(),
  error: jest.fn(),
  warning: jest.fn(),
  info: jest.fn()
}))

function httpError(code: number, message = 'api error'): Error {
  return Object.assign(new Error(message), { code })
}

describe('hook event lines', () => {
  let lines: string[]
  let write: jest.SpyInstance

  beforeEach(() => {
    lines = []
    write = jest
      .spyOn(process.stdout, 'write')
      .mockImplementation((chunk: string | Uint8Array): boolean => {
        lines.push(String(chunk))
        return true
      })
    process.env['RUNNER_HOOK_CLUSTER'] = 'gy006'
    process.env['ACTIONS_RUNNER_POD_NAME'] = 'runner-1'
    delete process.env['RUNNER_HOOK_EVENTS']
  })

  afterEach(() => {
    write.mockRestore()
    delete process.env['RUNNER_HOOK_CLUSTER']
    delete process.env['ACTIONS_RUNNER_POD_NAME']
    delete process.env['RUNNER_HOOK_EVENTS']
  })

  it('writes one JSON line behind the marker with cluster/pod/ts', () => {
    emitHookEvent('step_failed', { kind: 'script', exit_code: 137 })
    expect(lines).toHaveLength(1)
    expect(lines[0].endsWith('\n')).toBe(true)
    expect(lines[0].startsWith(`${HOOK_EVENT_PREFIX} `)).toBe(true)
    const payload = JSON.parse(lines[0].slice(HOOK_EVENT_PREFIX.length + 1))
    expect(payload).toMatchObject({
      event: 'step_failed',
      cluster: 'gy006',
      pod: 'runner-1',
      kind: 'script',
      exit_code: 137
    })
    expect(typeof payload.ts).toBe('string')
    expect(new Date(payload.ts).toString()).not.toBe('Invalid Date')
  })

  it('can be switched off and never throws', () => {
    process.env['RUNNER_HOOK_EVENTS'] = 'off'
    expect(hookEventsEnabled()).toBe(false)
    emitHookEvent('step_failed', { kind: 'script' })
    expect(lines).toHaveLength(0)

    process.env['RUNNER_HOOK_EVENTS'] = 'on'
    const circular: Record<string, unknown> = {}
    circular.self = circular
    expect(() => emitHookEvent('hook_error', circular)).not.toThrow()
    expect(lines).toHaveLength(0)
  })
})

describe('metrics domains', () => {
  let dir: string
  let statePath: string
  let lines: string[]
  let write: jest.SpyInstance

  function newReporter(): MetricsReporter {
    const reporter = new MetricsReporter({
      logPrefix: '[hookMetrics]',
      jobName: 'ci_runner_hook',
      groupLabels: () => [
        ['cluster', 'c'],
        ['pod', 'p']
      ]
    })
    return reporter
  }

  function readState(): Record<string, any> {
    return JSON.parse(fs.readFileSync(statePath, 'utf8'))
  }

  function render(
    reporter: MetricsReporter,
    domain: MetricsDomain<any>
  ): string {
    return domain.render(reporter.domainState(reporter.load(), domain))
  }

  function events(): Record<string, unknown>[] {
    return lines
      .filter(line => line.startsWith(`${HOOK_EVENT_PREFIX} `))
      .map(line => JSON.parse(line.slice(HOOK_EVENT_PREFIX.length + 1)))
  }

  beforeEach(() => {
    dir = fs.mkdtempSync(path.join(os.tmpdir(), 'domains-'))
    statePath = path.join(dir, 'state.json')
    process.env['RUNNER_HOOK_METRICS_STATE_FILE'] = statePath
    delete process.env['RUNNER_HOOK_PUSHGATEWAY_URL']
    delete process.env['RUNNER_HOOK_EVENTS']
    lines = []
    write = jest
      .spyOn(process.stdout, 'write')
      .mockImplementation((chunk: string | Uint8Array): boolean => {
        lines.push(String(chunk))
        return true
      })
  })

  afterEach(() => {
    write.mockRestore()
    fs.rmSync(dir, { recursive: true, force: true })
    delete process.env['RUNNER_HOOK_METRICS_STATE_FILE']
  })

  describe('hook lifecycle', () => {
    it('classifies hook errors into low-cardinality kinds', () => {
      expect(classifyHookError(new Error('waitForPodPhases timed out'))).toBe(
        'timeout'
      )
      expect(
        classifyHookError(
          Object.assign(new Error('connect'), { code: 'ETIMEDOUT' })
        )
      ).toBe('timeout')
      expect(classifyHookError(httpError(403))).toBe('k8s_api')
      expect(classifyHookError(httpError(503))).toBe('k8s_api')
      expect(classifyHookError(new Error('exec command failed'))).toBe('exec')
      expect(classifyHookError(new Error('boom'))).toBe('internal')
    })

    it('counts invocations and errors, rethrows, and publishes once at the end', async () => {
      const reporter = newReporter()
      const metrics = createHookLifecycleMetrics(reporter)

      await expect(
        metrics.run('prepare-job', async () => {
          // The invocation is persisted before the body runs so a crash in
          // the body still leaves a trace for the next process.
          expect(readState().hooks['prepare-job'].invocations).toBe(1)
          throw httpError(403)
        })
      ).rejects.toThrow('api error')

      await expect(metrics.run('cleanup-job', async () => 7)).resolves.toBe(7)

      const state = readState()
      // Errors are kept per kind so a dashboard can split timeouts from
      // API failures without parsing anything.
      const noErrors = { timeout: 0, k8s_api: 0, exec: 0, internal: 0 }
      expect(state.hooks).toEqual({
        'prepare-job': { invocations: 1, errors: { ...noErrors, k8s_api: 1 } },
        'run-script-step': { invocations: 0, errors: noErrors },
        'run-container-step': { invocations: 0, errors: noErrors },
        'cleanup-job': { invocations: 1, errors: noErrors }
      })
      const text = render(reporter, HOOK_LIFECYCLE_METRICS_DOMAIN)
      expect(text).toContain(
        'ci_runner_hook_invocations_total{hook="prepare-job"} 1'
      )
      expect(text).toContain(
        'ci_runner_hook_errors_total{hook="prepare-job",error_kind="k8s_api"} 1'
      )
      expect(text).toContain(
        'ci_runner_hook_invocations_total{hook="cleanup-job"} 1'
      )
      expect(text).not.toContain(
        'errors_total{hook="cleanup-job",error_kind="timeout"} 1'
      )
      expect(events()).toEqual([
        expect.objectContaining({
          event: 'hook_error',
          hook: 'prepare-job',
          error_kind: 'k8s_api'
        })
      ])
    })

    it('normalizes a partial state file', () => {
      const reporter = newReporter()
      createHookLifecycleMetrics(reporter)
      fs.writeFileSync(
        statePath,
        JSON.stringify({
          version: 1,
          hooks: { 'prepare-job': { invocations: 4 } }
        })
      )
      expect(
        reporter.domainState(reporter.load(), HOOK_LIFECYCLE_METRICS_DOMAIN)[
          'prepare-job'
        ]
      ).toEqual({
        invocations: 4,
        errors: { timeout: 0, k8s_api: 0, exec: 0, internal: 0 }
      })
    })
  })

  describe('kubernetes api', () => {
    it('maps client methods onto operations and errors onto results', () => {
      expect(k8sOperationName('readNamespacedPod')).toBe('read_pod')
      expect(k8sOperationName('listNamespacedEvent')).toBe('list_events')
      expect(k8sOperationName('createSelfSubjectAccessReview')).toBe(
        'access_review'
      )
      expect(k8sOperationName('somethingNew')).toBe('other')
      expect(classifyK8sResult(httpError(403))).toBe('forbidden')
      expect(classifyK8sResult(httpError(404))).toBe('not_found')
      expect(classifyK8sResult(httpError(409))).toBe('conflict')
      expect(classifyK8sResult(httpError(500))).toBe('api_error')
      expect(
        classifyK8sResult(new Error('connect ETIMEDOUT 10.0.0.1:443'))
      ).toBe('timeout')
      expect(classifyK8sResult(new Error('boom'))).toBe('client_error')
    })

    it('tracks calls, rethrows the original error and renders counters + histogram', async () => {
      const reporter = newReporter()
      const metrics = createK8sApiMetrics(reporter)

      await expect(
        metrics.track('readNamespacedPod', async () => ({ metadata: {} }))
      ).resolves.toEqual({ metadata: {} })
      await expect(
        metrics.track('readNamespacedPod', async () => {
          throw httpError(404)
        })
      ).rejects.toThrow('api error')
      await expect(
        metrics.track('createNamespacedPod', async () => {
          throw httpError(403)
        })
      ).rejects.toBeInstanceOf(Error)

      const state = readState().k8sApi
      expect(state.read_pod.requests).toEqual({
        ok: 1,
        timeout: 0,
        forbidden: 0,
        not_found: 1,
        conflict: 0,
        api_error: 0,
        client_error: 0
      })
      expect(state.read_pod.duration.count).toBe(2)
      expect(state.create_pod.requests.forbidden).toBe(1)

      const text = render(reporter, K8S_API_METRICS_DOMAIN)
      expect(text).toContain(
        'ci_runner_hook_k8s_api_requests_total{operation="read_pod",result="ok"} 1'
      )
      expect(text).toContain(
        'ci_runner_hook_k8s_api_requests_total{operation="read_pod",result="not_found"} 1'
      )
      expect(text).toContain(
        'ci_runner_hook_k8s_api_duration_seconds_count{operation="read_pod"} 2'
      )
      expect(text).toContain(
        'ci_runner_hook_k8s_api_duration_seconds_bucket{operation="read_pod",le="+Inf"} 2'
      )

      // not_found is an expected answer (e.g. pod already gone); 403 is not.
      expect(events()).toEqual([
        expect.objectContaining({
          event: 'k8s_api_error',
          operation: 'create_pod',
          result: 'forbidden'
        })
      ])
    })

    it('wraps an API object transparently', async () => {
      const reporter = newReporter()
      const metrics = createK8sApiMetrics(reporter)
      class FakeApi {
        constructor(readonly namespace = 'default') {}
        async readNamespacedPod(name: string): Promise<string> {
          return `${this.namespace}/${name}`
        }
        syncValue(): number {
          return 3
        }
      }
      const api = metrics.wrapApi(new FakeApi('ns1'))
      expect(api.namespace).toBe('ns1')
      expect(api.syncValue()).toBe(3)
      await expect(api.readNamespacedPod('pod-a')).resolves.toBe('ns1/pod-a')
      expect(readState().k8sApi.read_pod.requests.ok).toBe(1)
    })
  })

  describe('pod online', () => {
    it('classifies online failures', () => {
      expect(
        classifyPodOnlineFailure(
          new Error('timed out waiting for pod job-1 to be Running')
        )
      ).toBe('online_timeout')
      expect(
        classifyPodOnlineFailure(new Error('pod failed to come online'), {
          status: { reason: 'UnexpectedAdmissionError' }
        })
      ).toBe('unexpected_admission_error')
      expect(classifyPodOnlineFailure(new Error('boom'))).toBe('other')
    })

    it('summarizes the pod status without free-form text', () => {
      expect(
        summarizePodStatus({
          status: {
            phase: 'Pending',
            containerStatuses: [
              {
                name: 'job',
                restartCount: 3,
                state: { waiting: { reason: 'CrashLoopBackOff' } }
              },
              {
                name: 'sidecar',
                restartCount: 1,
                state: { terminated: { reason: 'Error', exitCode: 137 } }
              }
            ]
          }
        })
      ).toEqual({
        pod_phase: 'Pending',
        pod_reason: undefined,
        restart_count_max: 3,
        waiting_reasons: ['CrashLoopBackOff'],
        terminated_reasons: ['Error:137']
      })
    })

    it('counts online duration and failures with an event', () => {
      const reporter = newReporter()
      const metrics = createPodOnlineMetrics(reporter)
      metrics.record({ durationMs: 1500, jobPod: 'job-1' })
      metrics.record({
        durationMs: 60000,
        error: new Error('timed out waiting for pod job-2 to be Running'),
        jobPod: 'job-2'
      })
      const state = readState().podOnline
      expect(state.duration.count).toBe(2)
      expect(state.failures).toEqual({
        online_timeout: 1,
        unexpected_admission_error: 0,
        other: 0
      })
      const text = render(reporter, POD_ONLINE_METRICS_DOMAIN)
      expect(text).toContain(
        'ci_runner_hook_pod_online_failures_total{reason="online_timeout"} 1'
      )
      expect(text).toContain(
        'ci_runner_hook_pod_online_duration_seconds_count 2'
      )
      expect(text).toContain(
        'ci_runner_hook_pod_online_duration_seconds_bucket{le="2"} 1'
      )
      expect(events()).toEqual([
        expect.objectContaining({
          event: 'pod_online_failure',
          reason: 'online_timeout',
          job_pod: 'job-2'
        })
      ])
    })
  })

  describe('step outcome', () => {
    it('keeps exit codes and reasons in finite sets', () => {
      expect(stepExitCodeLabel(137)).toBe('137')
      expect(stepExitCodeLabel(42)).toBe('other')
      expect(stepReason(0)).toBe('completed')
      expect(stepReason(0, { reason: 'Error', exitCode: 1 })).toBe(
        'container_error'
      )
      expect(stepReason(137, { reason: 'OOMKilled', exitCode: 137 })).toBe(
        'oom_killed'
      )
      expect(stepReason(137, { reason: 'Error', exitCode: 137 })).toBe(
        'container_error'
      )
      expect(stepReason(137)).toBe('killed')
      expect(stepReason(1)).toBe('script_error')
      expect(stepReason(3)).toBe('unknown')
    })

    it('counts outcomes by kind/reason/exit code and emits step_failed', () => {
      const reporter = newReporter()
      const metrics = createStepOutcomeMetrics(reporter)
      metrics.record('script', 0)
      metrics.record('script', 1)
      metrics.record('container', 137, { reason: 'OOMKilled', exitCode: 137 })
      metrics.record('container', 42)

      const text = render(reporter, STEP_OUTCOME_METRICS_DOMAIN)
      expect(text).toContain(
        'ci_runner_hook_step_outcomes_total{kind="script",reason="completed",exit_code="0"} 1'
      )
      expect(text).toContain(
        'ci_runner_hook_step_outcomes_total{kind="script",reason="script_error",exit_code="1"} 1'
      )
      expect(text).toContain(
        'ci_runner_hook_step_outcomes_total{kind="container",reason="oom_killed",exit_code="137"} 1'
      )
      expect(text).toContain(
        'ci_runner_hook_step_outcomes_total{kind="container",reason="unknown",exit_code="other"} 1'
      )
      expect(events()).toEqual([
        expect.objectContaining({
          event: 'step_failed',
          kind: 'script',
          reason: 'script_error',
          exit_code: 1
        }),
        expect.objectContaining({
          event: 'step_failed',
          kind: 'container',
          reason: 'oom_killed',
          container_reason: 'OOMKilled'
        }),
        expect.objectContaining({
          event: 'step_failed',
          kind: 'container',
          reason: 'unknown',
          exit_code: 42
        })
      ])
    })
  })
})
