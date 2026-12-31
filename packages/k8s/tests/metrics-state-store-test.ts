import * as fs from 'fs'
import * as os from 'os'
import * as path from 'path'

import {
  MetricsStateStore,
  newPersistedMetricsState,
  nonNegativeNumber,
  normalizePushCircuitState,
  readStateFile,
  writeStateFile
} from '../src/metrics/state-store'

describe('metrics state store', () => {
  let dir: string
  let statePath: string

  beforeEach(() => {
    dir = fs.mkdtempSync(path.join(os.tmpdir(), 'state-store-'))
    statePath = path.join(dir, 'nested', 'state.json')
  })

  it('coerces anything that is not a finite non-negative number to 0', () => {
    expect(nonNegativeNumber(3)).toBe(3)
    expect(nonNegativeNumber(-1)).toBe(0)
    expect(nonNegativeNumber(Number.NaN)).toBe(0)
    expect(nonNegativeNumber('3')).toBe(0)
    expect(nonNegativeNumber(undefined)).toBe(0)
  })

  it('normalizes push circuit state defensively', () => {
    expect(normalizePushCircuitState(undefined)).toEqual({
      consecutiveFailures: 0,
      circuitOpenUntil: 0
    })
    expect(normalizePushCircuitState('garbage')).toEqual({
      consecutiveFailures: 0,
      circuitOpenUntil: 0
    })
    expect(
      normalizePushCircuitState({
        consecutiveFailures: 2,
        circuitOpenUntil: -5
      })
    ).toEqual({ consecutiveFailures: 2, circuitOpenUntil: 0 })
  })

  it('reports a missing file as no error and no raw value', () => {
    expect(readStateFile(statePath)).toEqual({
      raw: undefined,
      error: undefined
    })
  })

  it('reports a corrupt file as an error and no raw value', () => {
    fs.mkdirSync(path.dirname(statePath), { recursive: true })
    fs.writeFileSync(statePath, '{not json', 'utf8')
    const read = readStateFile(statePath)
    expect(read.raw).toBeUndefined()
    expect(read.error).toBeInstanceOf(Error)
  })

  it('writes atomically into a missing parent directory', () => {
    const state = newPersistedMetricsState()
    state.push.consecutiveFailures = 1
    writeStateFile(statePath, state)
    expect(JSON.parse(fs.readFileSync(statePath, 'utf8'))).toEqual({
      version: 1,
      push: { consecutiveFailures: 1, circuitOpenUntil: 0 }
    })
    expect(fs.readdirSync(path.dirname(statePath))).toEqual(['state.json'])
  })

  it('caches one snapshot per path until reset', () => {
    const store = new MetricsStateStore()
    expect(store.peek(statePath)).toBeUndefined()
    const state = newPersistedMetricsState()
    store.remember(statePath, state)
    expect(store.peek(statePath)).toBe(state)
    expect(store.peek(`${statePath}.other`)).toBeUndefined()
    store.reset()
    expect(store.peek(statePath)).toBeUndefined()
  })
})
