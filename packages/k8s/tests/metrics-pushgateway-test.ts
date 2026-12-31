import * as http from 'http'

import {
  applyPushFailure,
  applyPushSuccess,
  buildPushgatewayGroupUrl,
  circuitIsOpen,
  PUSH_CIRCUIT_FAILURE_THRESHOLD,
  PUSH_CIRCUIT_OPEN_MS,
  requestPushgateway
} from '../src/metrics/pushgateway'
import { newPushCircuitState } from '../src/metrics/state-store'

type Captured = {
  method?: string
  url?: string
  headers: http.IncomingHttpHeaders
  body: string
}

async function startServer(
  status: number,
  responseBody = ''
): Promise<{
  url: string
  requests: Captured[]
  close: () => Promise<void>
}> {
  const requests: Captured[] = []
  const server = http.createServer((req, res) => {
    const chunks: Buffer[] = []
    req.on('data', chunk => chunks.push(Buffer.from(chunk)))
    req.on('end', () => {
      requests.push({
        method: req.method,
        url: req.url,
        headers: req.headers,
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
      resolve({
        url: `http://127.0.0.1:${port}`,
        requests,
        close: async () => new Promise<void>(r => server.close(() => r()))
      })
    })
  })
}

describe('pushgateway transport', () => {
  afterEach(() => {
    delete process.env['PUSHGATEWAY_USER']
    delete process.env['PUSHGATEWAY_PASSWORD']
  })

  describe('buildPushgatewayGroupUrl', () => {
    it('builds /metrics/job/<job>/<label>/<value> under the base URL', () => {
      expect(
        buildPushgatewayGroupUrl('http://pg:9091/', 'job', [
          ['cluster', 'hk'],
          ['pod', 'p']
        ])
      ).toBe('http://pg:9091/metrics/job/job/cluster/hk/pod/p')
      expect(buildPushgatewayGroupUrl('http://pg:9091///', 'job', [])).toBe(
        'http://pg:9091/metrics/job/job'
      )
    })

    it('percent-encodes each segment so a slash stays inside its segment', () => {
      expect(
        buildPushgatewayGroupUrl('http://pg:9091', 'job', [
          ['cluster', 'hk ci/1'],
          ['pod', 'a b']
        ])
      ).toBe('http://pg:9091/metrics/job/job/cluster/hk%20ci%2F1/pod/a%20b')
    })
  })

  describe('circuit breaker', () => {
    it('opens after the failure threshold and stays open for PUSH_CIRCUIT_OPEN_MS', () => {
      const circuit = newPushCircuitState()
      const now = 1_000_000
      for (let i = 1; i < PUSH_CIRCUIT_FAILURE_THRESHOLD; i++) {
        applyPushFailure(circuit, now)
        expect(circuitIsOpen(circuit, now)).toBe(false)
      }
      applyPushFailure(circuit, now)
      expect(circuitIsOpen(circuit, now)).toBe(true)
      expect(circuitIsOpen(circuit, now + PUSH_CIRCUIT_OPEN_MS - 1)).toBe(true)
      expect(circuitIsOpen(circuit, now + PUSH_CIRCUIT_OPEN_MS)).toBe(false)
    })

    it('does not extend an open circuit on further failures', () => {
      const circuit = newPushCircuitState()
      const now = 1_000_000
      applyPushFailure(circuit, now)
      applyPushFailure(circuit, now)
      applyPushFailure(circuit, now)
      const openedUntil = circuit.circuitOpenUntil
      applyPushFailure(circuit, now + 1000)
      expect(circuit.circuitOpenUntil).toBe(openedUntil)
      expect(circuit.consecutiveFailures).toBe(4)
    })

    it('resets on success and reports whether anything changed', () => {
      const circuit = newPushCircuitState()
      expect(applyPushSuccess(circuit)).toBe(false)
      applyPushFailure(circuit, 1)
      expect(applyPushSuccess(circuit)).toBe(true)
      expect(circuit).toEqual(newPushCircuitState())
    })
  })

  describe('requestPushgateway', () => {
    it('PUT sends the text format headers and body, resolving on 2xx', async () => {
      const server = await startServer(200)
      try {
        await requestPushgateway(
          `${server.url}/metrics/job/j`,
          'PUT',
          'm_total 1\n'
        )
        expect(server.requests).toHaveLength(1)
        expect(server.requests[0].method).toBe('PUT')
        expect(server.requests[0].headers['content-type']).toBe(
          'text/plain; version=0.0.4; charset=utf-8'
        )
        expect(server.requests[0].headers['content-length']).toBe('10')
        expect(server.requests[0].headers['authorization']).toBeUndefined()
        expect(server.requests[0].body).toBe('m_total 1\n')
      } finally {
        await server.close()
      }
    })

    it('rejects with status and body on non-2xx', async () => {
      const server = await startServer(500, 'boom')
      try {
        await expect(
          requestPushgateway(`${server.url}/metrics/job/j`, 'PUT', 'x')
        ).rejects.toThrow('pushgateway responded http=500: boom')
      } finally {
        await server.close()
      }
    })

    it('treats DELETE 404 as success', async () => {
      const server = await startServer(404)
      try {
        await expect(
          requestPushgateway(`${server.url}/metrics/job/j`, 'DELETE', undefined)
        ).resolves.toBeUndefined()
        expect(server.requests[0].headers['content-type']).toBeUndefined()
      } finally {
        await server.close()
      }
    })

    it('adds Basic auth only when PUSHGATEWAY_USER is set', async () => {
      const server = await startServer(200)
      try {
        process.env['PUSHGATEWAY_USER'] = 'u'
        process.env['PUSHGATEWAY_PASSWORD'] = 'p'
        await requestPushgateway(`${server.url}/metrics/job/j`, 'PUT', '')
        expect(server.requests[0].headers['authorization']).toBe(
          `Basic ${Buffer.from('u:p').toString('base64')}`
        )
      } finally {
        await server.close()
      }
    })

    it('rejects on an unparsable URL without touching the network', async () => {
      await expect(requestPushgateway('not a url', 'PUT', '')).rejects.toThrow(
        'Invalid URL'
      )
    })
  })
})
