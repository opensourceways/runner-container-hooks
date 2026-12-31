import * as fs from 'fs'
import * as http from 'http'
import * as os from 'os'
import * as path from 'path'

import * as core from '@actions/core'

import { PUSH_CIRCUIT_OPEN_MS } from '../src/metrics/pushgateway'
import { MetricsDomain, MetricsReporter } from '../src/metrics/reporter'

jest.mock('@actions/core', () => ({
  debug: jest.fn(),
  error: jest.fn(),
  warning: jest.fn(),
  info: jest.fn()
}))

interface FakeState {
  count: number
}

function fakeDomain(
  key: string
): MetricsDomain<FakeState> & { rendered: number } {
  const domain = {
    key,
    rendered: 0,
    normalize(raw: unknown): FakeState {
      const count = (raw as Partial<FakeState> | undefined)?.count
      return { count: typeof count === 'number' ? count : 0 }
    },
    render(state: FakeState): string {
      domain.rendered += 1
      return `${key}_total ${state.count}\n`
    }
  }
  return domain
}

describe('metrics reporter', () => {
  let dir: string
  let statePath: string
  let requests: { method?: string; url?: string; body: string }[] = []
  let server: http.Server

  async function startServer(
    status: number,
    responseBody = ''
  ): Promise<string> {
    server = http.createServer((req, res) => {
      const chunks: Buffer[] = []
      req.on('data', chunk => chunks.push(Buffer.from(chunk)))
      req.on('end', () => {
        requests.push({
          method: req.method,
          url: req.url,
          body: Buffer.concat(chunks).toString('utf8')
        })
        res.statusCode = status
        res.end(responseBody)
      })
    })
    return new Promise(resolve => {
      server.listen(0, '127.0.0.1', () => {
        const address = server.address()
        const port = typeof address === 'object' && address ? address.port : 0
        resolve(`http://127.0.0.1:${port}`)
      })
    })
  }

  async function closeServer(): Promise<void> {
    return new Promise(resolve => server.close(() => resolve()))
  }

  function newReporter(
    ...domains: MetricsDomain<FakeState>[]
  ): MetricsReporter {
    const reporter = new MetricsReporter({
      logPrefix: '[hookMetrics]',
      jobName: 'ci_runner_hook',
      groupLabels: () => [
        ['cluster', 'c'],
        ['pod', 'p']
      ]
    })
    for (const domain of domains) {
      reporter.register(domain)
    }
    return reporter
  }

  beforeEach(() => {
    dir = fs.mkdtempSync(path.join(os.tmpdir(), 'reporter-'))
    statePath = path.join(dir, 'state.json')
    requests = []
    process.env['RUNNER_HOOK_METRICS_STATE_FILE'] = statePath
    delete process.env['RUNNER_HOOK_PUSHGATEWAY_URL']
    ;(core.debug as jest.Mock).mockClear()
    ;(core.warning as jest.Mock).mockClear()
  })

  afterEach(async () => {
    if (server) {
      await closeServer()
    }
  })

  it('normalizes every registered domain when the state file is missing', () => {
    const reporter = newReporter(fakeDomain('alpha'), fakeDomain('beta'))
    const state = reporter.load()
    expect(state.version).toBe(1)
    expect(state.alpha).toEqual({ count: 0 })
    expect(state.beta).toEqual({ count: 0 })
    expect(state.push).toEqual({ consecutiveFailures: 0, circuitOpenUntil: 0 })
    expect(core.debug).not.toHaveBeenCalled()
  })

  it('keeps garbage in one domain from leaking into other domains', () => {
    fs.writeFileSync(
      statePath,
      JSON.stringify({
        version: 1,
        push: { consecutiveFailures: 1, circuitOpenUntil: 0 },
        alpha: 'garbage',
        beta: { count: 5 }
      })
    )
    const reporter = newReporter(fakeDomain('alpha'), fakeDomain('beta'))
    const state = reporter.load()
    expect(state.alpha).toEqual({ count: 0 })
    expect(state.beta).toEqual({ count: 5 })
    expect(state.push.consecutiveFailures).toBe(1)
  })

  it('starts fresh and logs a debug line when the state file is corrupt', () => {
    fs.writeFileSync(statePath, '{not json', 'utf8')
    const reporter = newReporter(fakeDomain('alpha'))
    expect(reporter.load().alpha).toEqual({ count: 0 })
    expect(core.debug).toHaveBeenCalledWith(
      expect.stringMatching(
        /^\[hookMetrics\] ignoring unreadable state file .*state\.json: /
      )
    )
  })

  it('persists the snapshot and publishes every domain in one PUT', async () => {
    const url = await startServer(200)
    process.env['RUNNER_HOOK_PUSHGATEWAY_URL'] = url
    const alpha = fakeDomain('alpha')
    const beta = fakeDomain('beta')
    const reporter = newReporter(alpha, beta)

    const state = reporter.load()
    reporter.domainState(state, alpha).count = 3
    await reporter.publish(state)

    expect(requests).toHaveLength(1)
    expect(requests[0].method).toBe('PUT')
    expect(requests[0].url).toBe('/metrics/job/ci_runner_hook/cluster/c/pod/p')
    expect(requests[0].body).toBe('alpha_total 3\nbeta_total 0\n')
    expect(alpha.rendered).toBe(1)
    expect(JSON.parse(fs.readFileSync(statePath, 'utf8'))).toMatchObject({
      alpha: { count: 3 },
      beta: { count: 0 }
    })
  })

  it('only persists when no Pushgateway URL is configured', async () => {
    const reporter = newReporter(fakeDomain('alpha'))
    const state = reporter.load()
    await reporter.publish(state)
    expect(fs.existsSync(statePath)).toBe(true)
    expect(core.warning).not.toHaveBeenCalled()
  })

  it('records a failed push, warns and persists the circuit state', async () => {
    const url = await startServer(500, 'boom')
    process.env['RUNNER_HOOK_PUSHGATEWAY_URL'] = url
    const reporter = newReporter(fakeDomain('alpha'))

    await reporter.publish(reporter.load())

    expect(core.warning).toHaveBeenCalledWith(
      '[hookMetrics] push to pushgateway failed (cluster=c pod=p): pushgateway responded http=500: boom; consecutive failures=1'
    )
    expect(JSON.parse(fs.readFileSync(statePath, 'utf8')).push).toEqual({
      consecutiveFailures: 1,
      circuitOpenUntil: 0
    })
  })

  it('skips the push while the circuit is open', async () => {
    const url = await startServer(200)
    process.env['RUNNER_HOOK_PUSHGATEWAY_URL'] = url
    fs.writeFileSync(
      statePath,
      JSON.stringify({
        version: 1,
        push: {
          consecutiveFailures: 3,
          circuitOpenUntil: Date.now() + PUSH_CIRCUIT_OPEN_MS
        }
      })
    )
    const reporter = newReporter(fakeDomain('alpha'))

    await reporter.publish(reporter.load())

    expect(requests).toHaveLength(0)
    expect(core.debug).toHaveBeenCalledWith(
      expect.stringMatching(
        /^\[hookMetrics\] push skipped: circuit open until \d+/
      )
    )
  })

  it('deletes the group on request', async () => {
    const url = await startServer(200)
    process.env['RUNNER_HOOK_PUSHGATEWAY_URL'] = url
    await newReporter(fakeDomain('alpha')).deleteGroup()

    expect(requests).toHaveLength(1)
    expect(requests[0].method).toBe('DELETE')
    expect(requests[0].url).toBe('/metrics/job/ci_runner_hook/cluster/c/pod/p')
  })

  it('forgets the cached snapshot on reset', () => {
    const reporter = newReporter(fakeDomain('alpha'))
    const first = reporter.load()
    first.alpha = { count: 9 }
    expect(reporter.load()).toBe(first)
    reporter.reset()
    expect(reporter.load().alpha).toEqual({ count: 0 })
  })
})
