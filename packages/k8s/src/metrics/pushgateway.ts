// Pushgateway transport shared by all metrics domains: group URL construction,
// a bounded single HTTP request and the per-group circuit breaker math.

import * as http from 'http'
import * as https from 'https'
import { URL } from 'url'

import { pushgatewayAuthorization } from './config'
import { LabelSet } from './registry'
import { PushCircuitState } from './state-store'

export const PUSH_TIMEOUT_MS = 3000
export const PUSH_CIRCUIT_FAILURE_THRESHOLD = 3
export const PUSH_CIRCUIT_OPEN_MS = 5 * 60 * 1000

/**
 * Pushgateway grouping URL:
 *   <base>/metrics/job/<job>/<label>/<value>[/<label>/<value>...]
 * Each segment is percent-encoded as one path segment, so a value containing
 * '/' stays within its segment (the test asserts '%2F').
 */
export function buildPushgatewayGroupUrl(
  baseUrl: string,
  job: string,
  labels: LabelSet
): string {
  const segments = labels
    .map(
      ([name, value]) =>
        `${encodeURIComponent(name)}/${encodeURIComponent(value)}`
    )
    .join('/')
  const suffix = segments ? `/${segments}` : ''
  return `${baseUrl.replace(/\/+$/, '')}/metrics/job/${encodeURIComponent(job)}${suffix}`
}

/**
 * One PUT/DELETE against the Pushgateway with a hard timeout. Resolves on 2xx
 * (plus 404 for DELETE: the group is already gone). Rejects with an Error
 * carrying the HTTP status and body otherwise. No retry: PUT bodies are
 * cumulative snapshots, so a lost push is repaired by the next one.
 */
export async function requestPushgateway(
  url: string,
  method: 'PUT' | 'DELETE',
  body: string | undefined,
  timeoutMs = PUSH_TIMEOUT_MS
): Promise<void> {
  await new Promise<void>((resolve, reject) => {
    let parsed: URL
    try {
      parsed = new URL(url)
    } catch (error) {
      reject(error)
      return
    }
    const transport = parsed.protocol === 'https:' ? https : http
    const headers: Record<string, string> = {}
    if (body !== undefined) {
      headers['Content-Type'] = 'text/plain; version=0.0.4; charset=utf-8'
      headers['Content-Length'] = String(Buffer.byteLength(body))
    }
    const authorization = pushgatewayAuthorization()
    if (authorization) {
      headers['Authorization'] = authorization
    }
    const request = transport.request(
      parsed,
      { method, headers, timeout: timeoutMs },
      response => {
        const chunks: Buffer[] = []
        response.on('data', chunk => chunks.push(Buffer.from(chunk)))
        response.on('end', () => {
          const status = response.statusCode ?? 0
          if (
            (status >= 200 && status < 300) ||
            (method === 'DELETE' && status === 404)
          ) {
            resolve()
          } else {
            reject(
              new Error(
                `pushgateway responded http=${status}: ${Buffer.concat(chunks).toString('utf8').trim()}`
              )
            )
          }
        })
      }
    )
    request.on('timeout', () => {
      request.destroy(
        new Error(`pushgateway request timed out after ${timeoutMs}ms`)
      )
    })
    request.on('error', reject)
    request.end(body ?? '')
  })
}

export function circuitIsOpen(circuit: PushCircuitState, now: number): boolean {
  return circuit.circuitOpenUntil > now
}

/** Applies a failed push; opens the circuit once the threshold is reached. */
export function applyPushFailure(circuit: PushCircuitState, now: number): void {
  circuit.consecutiveFailures += 1
  if (
    circuit.consecutiveFailures >= PUSH_CIRCUIT_FAILURE_THRESHOLD &&
    circuit.circuitOpenUntil <= now
  ) {
    circuit.circuitOpenUntil = now + PUSH_CIRCUIT_OPEN_MS
  }
}

/** Applies a successful push. Returns true when the state actually changed. */
export function applyPushSuccess(circuit: PushCircuitState): boolean {
  if (circuit.consecutiveFailures !== 0 || circuit.circuitOpenUntil !== 0) {
    circuit.consecutiveFailures = 0
    circuit.circuitOpenUntil = 0
    return true
  }
  return false
}
