import * as fs from 'fs'
import * as http from 'http'
import * as os from 'os'
import * as path from 'path'
import {
  PUSH_CIRCUIT_FAILURE_THRESHOLD,
  PUSH_CIRCUIT_OPEN_MS,
  buildFileSyncPushUrl,
  classifyFileSyncFailure,
  completeFileSync,
  deleteFileSyncMetricsGroup,
  fileSyncMetricsRetentionSeconds,
  newFileSyncState,
  recordFileSyncAttempt,
  renderFileSyncMetrics,
  resetFileSyncMetricsCache
} from '../src/metrics'

jest.mock('@actions/core', () => ({
  debug: jest.fn(),
  error: jest.fn(),
  warning: jest.fn(),
  info: jest.fn()
}))

interface ReceivedPush {
  method: string
  url: string
  headers: http.IncomingHttpHeaders
  body: string
}

async function startPushgateway(statusCode = 200): Promise<{
  url: string
  requests: ReceivedPush[]
  close: () => Promise<void>
}> {
  const requests: ReceivedPush[] = []
  const server = http.createServer((req, res) => {
    const chunks: Buffer[] = []
    req.on('data', chunk => chunks.push(Buffer.from(chunk)))
    req.on('end', () => {
      requests.push({
        method: req.method ?? '',
        url: req.url ?? '',
        headers: req.headers,
        body: Buffer.concat(chunks).toString('utf8')
      })
      res.statusCode = statusCode
      res.end(statusCode >= 400 ? 'error' : 'ok')
    })
  })
  await new Promise<void>(resolve => server.listen(0, '127.0.0.1', resolve))
  const address = server.address()
  const port = typeof address === 'object' && address ? address.port : 0
  return {
    url: `http://127.0.0.1:${port}`,
    requests,
    close: async () =>
      await new Promise<void>((resolve, reject) =>
        server.close(error => (error ? reject(error) : resolve()))
      )
  }
}

describe('file sync metrics', () => {
  let workDir: string
  let stateFile: string
  const savedEnv: Record<string, string | undefined> = {}

  beforeEach(() => {
    workDir = fs.mkdtempSync(path.join(os.tmpdir(), 'hook-metrics-'))
    stateFile = path.join(workDir, 'state.json')
    const envKeys = [
      'RUNNER_HOOK_METRICS_STATE_FILE',
      'RUNNER_HOOK_METRICS_RETENTION_SECONDS',
      'RUNNER_HOOK_PUSHGATEWAY_URL',
      'PUSHGATEWAY_URL',
      'RUNNER_HOOK_CLUSTER',
      'CLUSTER_NAME',
      'ACTIONS_RUNNER_POD_NAME',
      'HOSTNAME',
      'PUSHGATEWAY_USER',
      'PUSHGATEWAY_PASSWORD'
    ]
    for (const key of envKeys) {
      savedEnv[key] = process.env[key]
      delete process.env[key]
    }
    process.env['RUNNER_HOOK_METRICS_STATE_FILE'] = stateFile
    resetFileSyncMetricsCache()
  })

  afterEach(() => {
    resetFileSyncMetricsCache()
    for (const [key, value] of Object.entries(savedEnv)) {
      if (value === undefined) {
        delete process.env[key]
      } else {
        process.env[key] = value
      }
    }
    fs.rmSync(workDir, { recursive: true, force: true })
  })

  it('parses file sync metrics retention seconds', () => {
    expect(fileSyncMetricsRetentionSeconds()).toBe(0)
    process.env['RUNNER_HOOK_METRICS_RETENTION_SECONDS'] = '300'
    expect(fileSyncMetricsRetentionSeconds()).toBe(300)
    process.env['RUNNER_HOOK_METRICS_RETENTION_SECONDS'] = '300.9'
    expect(fileSyncMetricsRetentionSeconds()).toBe(300)
    process.env['RUNNER_HOOK_METRICS_RETENTION_SECONDS'] = '0'
    expect(fileSyncMetricsRetentionSeconds()).toBe(0)
    process.env['RUNNER_HOOK_METRICS_RETENTION_SECONDS'] = '-5'
    expect(fileSyncMetricsRetentionSeconds()).toBe(0)
    process.env['RUNNER_HOOK_METRICS_RETENTION_SECONDS'] = 'invalid'
    expect(fileSyncMetricsRetentionSeconds()).toBe(0)
  })

  it('classifies sync failures into low-cardinality reasons', () => {
    expect(
      classifyFileSyncFailure(
        new Error(
          'execCpToPod: listing verification did not converge for /__w after 3 transfer round(s)'
        )
      )
    ).toBe('listing_mismatch')
    expect(
      classifyFileSyncFailure(
        new Error(
          'execCpFromPod: hash verification did not converge for /__w/_temp after 5 attempt(s)'
        )
      )
    ).toBe('listing_mismatch')
    // The final cpFromPod error wraps the last attempt's cause.
    expect(
      classifyFileSyncFailure(
        new Error(
          'execCpFromPod: incomplete transfer of /__w/_temp from pod runner-1 after 5 attempt(s), 12 bytes received (overall deadline exceeded); the runner-side copy was left untouched'
        )
      )
    ).toBe('timeout')
    expect(
      classifyFileSyncFailure(
        new Error(
          'execCpFromPod: incomplete transfer of /__w/_temp from pod runner-1 after 5 attempt(s), 12 bytes received (transfer timed out after 30000ms (12 bytes received)); the runner-side copy was left untouched'
        )
      )
    ).toBe('timeout')
    expect(classifyFileSyncFailure(new Error('Unexpected end of data'))).toBe(
      'incomplete_transfer'
    )
    expect(classifyFileSyncFailure('ECONNRESET')).toBe('connection_reset')
    expect(
      classifyFileSyncFailure(
        new Error('exec dial error: connect ECONNREFUSED')
      )
    ).toBe('connection_reset')
    expect(
      classifyFileSyncFailure(
        new Error('write ENOSPC: no space left on device')
      )
    ).toBe('disk_full')
    expect(
      classifyFileSyncFailure(new Error('pod runner-1 is terminated'))
    ).toBe('pod_terminated')
    expect(
      classifyFileSyncFailure(new Error('container "job" is ContainerCreating'))
    ).toBe('pod_initializing')
    expect(classifyFileSyncFailure('random failure')).toBe('exec_error')
  })

  it('builds a pushgateway URL with encoded cluster and pod segments', () => {
    process.env['RUNNER_HOOK_CLUSTER'] = 'hk ci/1'
    process.env['ACTIONS_RUNNER_POD_NAME'] = 'runner pod/1'
    expect(buildFileSyncPushUrl('http://pushgateway:9091/')).toBe(
      'http://pushgateway:9091/metrics/job/ci_runner_hook/cluster/hk%20ci%2F1/pod/runner%20pod%2F1'
    )
  })

  it('accumulates attempts, failures and duration across processes and pushes them', async () => {
    const gateway = await startPushgateway()
    try {
      process.env['RUNNER_HOOK_PUSHGATEWAY_URL'] = gateway.url
      process.env['RUNNER_HOOK_CLUSTER'] = 'hk-ci'
      process.env['ACTIONS_RUNNER_POD_NAME'] = 'runner-abc'
      process.env['PUSHGATEWAY_USER'] = 'ci'
      process.env['PUSHGATEWAY_PASSWORD'] = 'secret'

      recordFileSyncAttempt('runner_to_pod')
      recordFileSyncAttempt('runner_to_pod')
      await completeFileSync('runner_to_pod', 1500)

      // A new hook process starts: only the state file survives.
      resetFileSyncMetricsCache()
      recordFileSyncAttempt('pod_to_runner')
      await completeFileSync(
        'pod_to_runner',
        2500,
        new Error(
          'execCpFromPod: hash verification did not converge for /__w/_temp after 5 attempt(s)'
        )
      )

      expect(gateway.requests).toHaveLength(2)
      const last = gateway.requests[1]
      expect(last.method).toBe('PUT')
      expect(last.url).toBe(
        '/metrics/job/ci_runner_hook/cluster/hk-ci/pod/runner-abc'
      )
      expect(last.headers['authorization']).toBe(
        `Basic ${Buffer.from('ci:secret').toString('base64')}`
      )
      expect(last.headers['content-type']).toContain('text/plain')
      expect(last.body).toContain(
        'ci_runner_hook_file_sync_attempts_total{phase="runner_to_pod",result="success"} 1'
      )
      expect(last.body).toContain(
        'ci_runner_hook_file_sync_attempts_total{phase="runner_to_pod",result="failure"} 1'
      )
      expect(last.body).toContain(
        'ci_runner_hook_file_sync_attempts_total{phase="pod_to_runner",result="failure"} 1'
      )
      expect(last.body).toContain(
        'ci_runner_hook_file_sync_failures_total{phase="pod_to_runner",reason="listing_mismatch"} 1'
      )
      expect(last.body).toContain(
        'ci_runner_hook_file_sync_failures_total{phase="runner_to_pod",reason="exec_error"} 0'
      )
      expect(last.body).toContain(
        'ci_runner_hook_file_sync_duration_seconds_count{phase="runner_to_pod"} 1'
      )
      expect(last.body).toContain(
        'ci_runner_hook_file_sync_duration_seconds_sum{phase="runner_to_pod"} 1.5'
      )
      expect(last.body).toContain(
        'ci_runner_hook_file_sync_duration_seconds_bucket{phase="runner_to_pod",le="1"} 0'
      )
      expect(last.body).toContain(
        'ci_runner_hook_file_sync_duration_seconds_bucket{phase="runner_to_pod",le="2"} 1'
      )
      expect(last.body).toContain(
        'ci_runner_hook_file_sync_duration_seconds_bucket{phase="runner_to_pod",le="+Inf"} 1'
      )
      expect(last.body).toContain(
        'ci_runner_hook_file_sync_duration_seconds_bucket{phase="pod_to_runner",le="2"} 0'
      )
      expect(last.body).toContain(
        'ci_runner_hook_file_sync_duration_seconds_bucket{phase="pod_to_runner",le="5"} 1'
      )
      expect(last.body).toContain(
        'ci_runner_hook_file_sync_duration_seconds_count{phase="pod_to_runner"} 1'
      )
      expect(last.body).toContain(
        '# TYPE ci_runner_hook_file_sync_duration_seconds histogram'
      )

      const saved = JSON.parse(fs.readFileSync(stateFile, 'utf8'))
      expect(saved.phases.runner_to_pod.attempts).toBe(2)
      expect(saved.phases.runner_to_pod.durationCount).toBe(1)
      expect(saved.phases.pod_to_runner.failures.listing_mismatch).toBe(1)
    } finally {
      await gateway.close()
    }
  })

  it('renders cumulative buckets and an explicit +Inf bucket', () => {
    const phases = newFileSyncState()
    phases.runner_to_pod.attempts = 3
    phases.runner_to_pod.succeeded = 1
    phases.runner_to_pod.failures.listing_mismatch = 1
    phases.runner_to_pod.failures.timeout = 2
    phases.runner_to_pod.durationCount = 3
    phases.runner_to_pod.durationSum = 4.5
    phases.runner_to_pod.durationBuckets = [
      1, 1, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0
    ]
    const text = renderFileSyncMetrics({ phases })
    expect(text).toContain(
      'ci_runner_hook_file_sync_duration_seconds_bucket{phase="runner_to_pod",le="0.1"} 1'
    )
    expect(text).toContain(
      'ci_runner_hook_file_sync_duration_seconds_bucket{phase="runner_to_pod",le="0.5"} 2'
    )
    expect(text).toContain(
      'ci_runner_hook_file_sync_duration_seconds_bucket{phase="runner_to_pod",le="1"} 3'
    )
    expect(text).toContain(
      'ci_runner_hook_file_sync_duration_seconds_bucket{phase="runner_to_pod",le="1200"} 3'
    )
    expect(text).toContain(
      'ci_runner_hook_file_sync_duration_seconds_bucket{phase="runner_to_pod",le="+Inf"} 3'
    )
  })

  it('does not fail the sync when the pushgateway is unavailable', async () => {
    const gateway = await startPushgateway(500)
    try {
      process.env['RUNNER_HOOK_PUSHGATEWAY_URL'] = gateway.url
      const core = await import('@actions/core')
      await expect(
        completeFileSync('runner_to_pod', 10)
      ).resolves.toBeUndefined()
      expect(core.warning).toHaveBeenCalledWith(
        expect.stringContaining('push to pushgateway failed')
      )
      // The cumulative state must still be persisted for the next attempt.
      expect(fs.existsSync(stateFile)).toBe(true)
      expect(
        JSON.parse(fs.readFileSync(stateFile, 'utf8')).phases.runner_to_pod
          .durationCount
      ).toBe(1)
    } finally {
      await gateway.close()
    }
  })

  it('emits one file_sync_failure event carrying the caller details', async () => {
    const lines: string[] = []
    const write = jest
      .spyOn(process.stdout, 'write')
      .mockImplementation((chunk: string | Uint8Array): boolean => {
        lines.push(String(chunk))
        return true
      })
    try {
      delete process.env['RUNNER_HOOK_EVENTS']
      await completeFileSync('pod_to_runner', 20, new Error('ECONNRESET'), {
        job_pod: 'job-1',
        path: '/__w/_temp',
        pod_phase: 'Running'
      })
      const events = lines
        .filter(line => line.startsWith('runner-hook-event '))
        .map(line => JSON.parse(line.slice('runner-hook-event '.length)))
      expect(events).toEqual([
        expect.objectContaining({
          event: 'file_sync_failure',
          phase: 'pod_to_runner',
          reason: 'connection_reset',
          message: 'ECONNRESET',
          job_pod: 'job-1',
          path: '/__w/_temp',
          pod_phase: 'Running'
        })
      ])
      expect(events[0].duration_ms).toBe(20)
    } finally {
      write.mockRestore()
    }
  })

  it('skips pushing when no pushgateway URL is configured', async () => {
    await completeFileSync('pod_to_runner', 20, new Error('ECONNRESET'))
    const saved = JSON.parse(fs.readFileSync(stateFile, 'utf8'))
    expect(saved.phases.pod_to_runner.failures.connection_reset).toBe(1)
    expect(saved.phases.pod_to_runner.durationCount).toBe(1)
  })

  it('opens a per-pod circuit breaker after consecutive push failures', async () => {
    const gateway = await startPushgateway(500)
    try {
      process.env['RUNNER_HOOK_PUSHGATEWAY_URL'] = gateway.url
      for (let i = 0; i < PUSH_CIRCUIT_FAILURE_THRESHOLD; i++) {
        resetFileSyncMetricsCache()
        await completeFileSync('runner_to_pod', 10)
      }
      expect(gateway.requests).toHaveLength(PUSH_CIRCUIT_FAILURE_THRESHOLD)
      const saved = JSON.parse(fs.readFileSync(stateFile, 'utf8'))
      expect(saved.push.consecutiveFailures).toBe(
        PUSH_CIRCUIT_FAILURE_THRESHOLD
      )
      expect(saved.push.circuitOpenUntil).toBeGreaterThan(Date.now())

      // Further syncs within the open window must not wait on the Pushgateway.
      resetFileSyncMetricsCache()
      await completeFileSync('runner_to_pod', 10)
      expect(gateway.requests).toHaveLength(PUSH_CIRCUIT_FAILURE_THRESHOLD)

      // Once the circuit window expires, pushing resumes and success resets it.
      saved.push.circuitOpenUntil = Date.now() - PUSH_CIRCUIT_OPEN_MS
      fs.writeFileSync(stateFile, JSON.stringify(saved), 'utf8')
      resetFileSyncMetricsCache()
      await completeFileSync('runner_to_pod', 10)
      expect(gateway.requests).toHaveLength(PUSH_CIRCUIT_FAILURE_THRESHOLD + 1)
    } finally {
      await gateway.close()
    }
  })

  it('resets the circuit breaker state after a successful push', async () => {
    const failing = await startPushgateway(500)
    try {
      process.env['RUNNER_HOOK_PUSHGATEWAY_URL'] = failing.url
      for (let i = 0; i < PUSH_CIRCUIT_FAILURE_THRESHOLD; i++) {
        resetFileSyncMetricsCache()
        await completeFileSync('runner_to_pod', 10)
      }
      const saved = JSON.parse(fs.readFileSync(stateFile, 'utf8'))
      saved.push.circuitOpenUntil = Date.now() - PUSH_CIRCUIT_OPEN_MS
      fs.writeFileSync(stateFile, JSON.stringify(saved), 'utf8')
      resetFileSyncMetricsCache()
    } finally {
      await failing.close()
    }
    const healthy = await startPushgateway(200)
    try {
      process.env['RUNNER_HOOK_PUSHGATEWAY_URL'] = healthy.url
      await completeFileSync('runner_to_pod', 10)
      expect(healthy.requests).toHaveLength(1)
      const saved = JSON.parse(fs.readFileSync(stateFile, 'utf8'))
      expect(saved.push.consecutiveFailures).toBe(0)
      expect(saved.push.circuitOpenUntil).toBe(0)
    } finally {
      await healthy.close()
    }
  })

  it('deletes the pod pushgateway group at cleanup', async () => {
    const gateway = await startPushgateway(200)
    try {
      process.env['RUNNER_HOOK_PUSHGATEWAY_URL'] = gateway.url
      process.env['RUNNER_HOOK_CLUSTER'] = 'hk-ci'
      process.env['ACTIONS_RUNNER_POD_NAME'] = 'runner-cleanup'
      await deleteFileSyncMetricsGroup()
      expect(gateway.requests).toHaveLength(1)
      expect(gateway.requests[0].method).toBe('DELETE')
      expect(gateway.requests[0].url).toBe(
        '/metrics/job/ci_runner_hook/cluster/hk-ci/pod/runner-cleanup'
      )
      expect(gateway.requests[0].body).toBe('')
    } finally {
      await gateway.close()
    }
  })

  it('treats a missing group on DELETE as success and never throws', async () => {
    const gateway = await startPushgateway(404)
    try {
      process.env['RUNNER_HOOK_PUSHGATEWAY_URL'] = gateway.url
      await expect(deleteFileSyncMetricsGroup()).resolves.toBeUndefined()
    } finally {
      await gateway.close()
    }
  })
})
