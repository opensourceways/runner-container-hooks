import {
  jobPlacementRows,
  karmadaPlacementRow,
  maskNodeName,
  placementLoggingEnabled,
  renderPlacementBox,
  runnerPlacementRows,
  ENV_LOG_PLACEMENT
} from '../src/hooks/placement-log'
import * as k8s from '@kubernetes/client-node'

// These are pure-rendering tests: no cluster access required.

function runnerPod(): k8s.V1Pod {
  return {
    metadata: {
      name: 'linux-aarch64-a3-800i-feds-2-runner-2fgtx',
      labels: {
        'actions.github.com/scale-set-name': 'linux-aarch64-a3-800i-feds-2',
        'actions.github.com/scale-set-namespace': 'arc-fedsched-a3-n'
      },
      annotations: {
        'work.karmada.io/namespace': 'karmada-es-aiframework',
        'propagationpolicy.karmada.io/name': 'runner-pods'
      }
    },
    spec: {
      nodeName: '192.168.0.155',
      containers: [{ name: 'runner' }],
      tolerations: [
        { key: 'ascend-ci.com/reserved', operator: 'Equal', value: 'a3-n.2' }
      ]
    }
  } as unknown as k8s.V1Pod
}

function jobPod(): k8s.V1Pod {
  return {
    metadata: { name: 'linux-aarch64-a3-800i-feds-2-runner-2fgtx-workflow' },
    spec: {
      nodeName: '192.168.0.53',
      containers: [
        {
          name: 'job',
          resources: {
            requests: {
              cpu: '8',
              memory: '64Gi',
              'huawei.com/ascend-1980': '2'
            },
            limits: {
              cpu: '8',
              memory: '64Gi',
              'huawei.com/ascend-1980': '2'
            }
          }
        }
      ]
    },
    status: { phase: 'Running', qosClass: 'Guaranteed' }
  } as unknown as k8s.V1Pod
}

describe('renderPlacementBox', () => {
  it('renders a framed block with aligned columns', () => {
    const box = renderPlacementBox([
      { label: 'scale set', value: 'ss' },
      { label: 'runner node', value: '10.0.0.1' }
    ])
    const lines = box.split('\n')
    expect(lines).toHaveLength(4)
    expect(lines[0]).toBe('┌─ runner-container-hooks ─┐')
    // values all start in the same column; no side bars means no padding, so
    // rows differ in length but never in where the value begins
    expect(lines[1]).toBe('  scale set    ss')
    expect(lines[2]).toBe('  runner node  10.0.0.1')
    // both rules span the longest line (here the title is wider than the rows)
    expect(lines[3]).toBe(`└${'─'.repeat(26)}┘`)
    const longestLine = Math.max(...lines.map(line => line.length))
    expect(lines[0].length).toBe(longestLine)
    expect(lines[3].length).toBe(longestLine)
    for (const line of lines) {
      expect(line).toBe(line.trimEnd())
    }
  })

  it('makes the rules two columns wider than the longest row', () => {
    const lines = renderPlacementBox(
      [
        { label: 'a', value: '1' },
        { label: 'bb', value: '22' }
      ],
      't'
    ).split('\n')
    // rows: '  a   1' (7) and '  bb  22' (8)
    expect(lines[1]).toBe('  a   1')
    expect(lines[2]).toBe('  bb  22')
    // rules: 8 + 2 = 10, i.e. the same two-column inset on both sides
    expect(lines[0]).toBe('┌─ t ────┐')
    expect(lines[3]).toBe(`└${'─'.repeat(8)}┘`)
    expect(lines[0].length).toBe(10)
    expect(lines[0].length).toBe(lines[2].length + 2)
  })

  it('keeps the frame aligned when the title is wider than the rows', () => {
    const lines = renderPlacementBox([{ label: 'a', value: '1' }]).split('\n')
    expect(lines[0]).toContain('runner-container-hooks')
    expect(lines[0].endsWith('┐')).toBe(true)
    expect(lines[lines.length - 1].endsWith('┘')).toBe(true)
    expect(lines[0].length).toBe(lines[lines.length - 1].length)
    expect(lines[1]).toBe('  a  1')
  })

  it('drops empty rows and returns an empty string when nothing is left', () => {
    expect(renderPlacementBox([])).toBe('')
    expect(
      renderPlacementBox([
        { label: 'empty', value: '' },
        { label: 'blank', value: '   ' }
      ])
    ).toBe('')
    const box = renderPlacementBox([
      { label: 'a', value: '1' },
      { label: 'b', value: '' }
    ])
    expect(box).not.toContain('b')
  })

  it('collapses newlines so a value can never break the frame', () => {
    const box = renderPlacementBox([{ label: 'x', value: 'one\ntwo' }])
    expect(box.split('\n')).toHaveLength(3)
    expect(box).toContain('one two')
  })

  it('truncates very long values', () => {
    const box = renderPlacementBox([{ label: 'x', value: 'a'.repeat(300) }])
    expect(box).toContain('...')
    for (const line of box.split('\n')) {
      expect(line.length).toBeLessThanOrEqual(110)
    }
  })
})

describe('bold emphasis', () => {
  const BOLD = '\u001b[1m'
  const RESET = '\u001b[0m'
  const strip = (line: string): string =>
    // eslint-disable-next-line no-control-regex
    line.replace(/\u001b\[[0-9;]*m/g, '')

  it('wraps a bold value without changing the frame width', () => {
    const lines = renderPlacementBox(
      [
        { label: 'scale set', value: 'ss', bold: true },
        { label: 'runner pod', value: 'rp' }
      ],
      't'
    ).split('\n')
    expect(lines[1]).toBe(`  ${'scale set'.padEnd(10)}  ${BOLD}ss${RESET}`)
    expect(lines[2]).toBe(`  ${'runner pod'.padEnd(10)}  rp`)
    const plain = lines.map(strip)
    expect(plain[0].length).toBe(plain[1].length + 2)
    expect(plain[3].length).toBe(plain[0].length)
  })

  it('bolds only the requested part of a value', () => {
    const box = renderPlacementBox(
      [
        {
          label: 'karmada',
          value: 'cluster=c1  policy=p  reservation=r',
          boldParts: ['cluster=c1']
        }
      ],
      't'
    )
    expect(box).toContain(`${BOLD}cluster=c1${RESET}  policy=p`)
    // eslint-disable-next-line no-control-regex
    expect(box.match(/\u001b\[1m/g)).toHaveLength(1)
  })

  it('truncates the plain value before adding the escapes', () => {
    const lines = renderPlacementBox([
      { label: 'x', value: 'a'.repeat(300), bold: true }
    ]).split('\n')
    const plain = lines.map(strip)
    expect(plain[1].endsWith('...')).toBe(true)
    expect(plain[1].length).toBe(101)
    expect(plain[0].length).toBe(plain[1].length + 2)
  })
})

describe('runnerPlacementRows', () => {
  it('reports the scale set, pod name and node', () => {
    expect(runnerPlacementRows(runnerPod())).toEqual([
      {
        label: 'scale set',
        value: 'linux-aarch64-a3-800i-feds-2',
        bold: true
      },
      {
        label: 'runner pod',
        value: 'linux-aarch64-a3-800i-feds-2-runner-2fgtx'
      },
      { label: 'runner node', value: 'xxx.xxx.xxx.155', bold: true }
    ])
  })

  it('returns nothing when the runner pod could not be read', () => {
    expect(runnerPlacementRows(undefined)).toEqual([])
  })

  it('marks an unscheduled runner pod', () => {
    const pod = runnerPod()
    pod.spec!.nodeName = undefined
    expect(runnerPlacementRows(pod)).toContainEqual({
      label: 'runner node',
      value: '(unscheduled)',
      bold: true
    })
  })
})

describe('jobPlacementRows', () => {
  it('reports node, NPU and resources', () => {
    const rows = jobPlacementRows(
      'linux-aarch64-a3-800i-feds-2-runner-2fgtx-workflow',
      jobPod(),
      92000
    )
    expect(rows).toEqual([
      {
        label: 'job pod',
        value: 'linux-aarch64-a3-800i-feds-2-runner-2fgtx-workflow'
      },
      {
        label: 'job node',
        value: 'xxx.xxx.xxx.53  (+92s to Running)',
        bold: true
      },
      { label: 'npu', value: 'huawei.com/ascend-1980 x2' },
      {
        label: 'resources',
        value: 'cpu 8/8 mem 64Gi/64Gi  qos=Guaranteed'
      }
    ])
  })

  it('shows the phase when the pod exists but is not scheduled yet', () => {
    const pod = jobPod()
    pod.spec!.nodeName = undefined
    pod.status = { phase: 'Pending' }
    expect(jobPlacementRows('wf', pod)).toContainEqual({
      label: 'job node',
      value: '(Pending)',
      bold: true
    })
  })

  it('still reports the pod name when the pod could not be read', () => {
    expect(jobPlacementRows('wf', undefined)).toEqual([
      { label: 'job pod', value: 'wf' },
      { label: 'job node', value: '(unknown)', bold: true }
    ])
  })

  it('returns nothing when no job pod was created', () => {
    expect(jobPlacementRows(undefined, undefined)).toEqual([])
  })

  it('recognizes the A5 npu resource name', () => {
    const pod = jobPod()
    pod.spec!.containers = [
      {
        name: 'job',
        resources: { limits: { 'huawei.com/npu': '8' } }
      }
    ]
    expect(jobPlacementRows('wf', pod)).toContainEqual({
      label: 'npu',
      value: 'huawei.com/npu x8'
    })
  })
})

describe('karmadaPlacementRow', () => {
  it('derives the execution cluster from the work namespace', () => {
    expect(karmadaPlacementRow(runnerPod(), jobPod())).toEqual([
      {
        label: 'karmada',
        value: 'cluster=aiframework  policy=runner-pods  reservation=a3-n.2',
        boldParts: ['cluster=aiframework']
      }
    ])
  })

  it('says so when the pod is not Karmada-managed', () => {
    const pod = runnerPod()
    pod.metadata!.annotations = {}
    expect(karmadaPlacementRow(pod, undefined)).toEqual([
      {
        label: 'karmada',
        value: 'cluster=(not Karmada-managed)  reservation=a3-n.2'
      }
    ])
  })

  it('falls back to the job pod for the reservation group', () => {
    const runner = runnerPod()
    runner.spec!.tolerations = []
    expect(karmadaPlacementRow(runner, jobPod())[0].value).not.toContain(
      'reservation'
    )
    const withToleration = jobPod()
    withToleration.spec!.tolerations = [
      { key: 'ascend-ci.com/reserved', operator: 'Equal', value: 'grp' }
    ]
    expect(karmadaPlacementRow(runner, withToleration)[0].value).toContain(
      'reservation=grp'
    )
  })

  it('returns nothing without a runner pod', () => {
    expect(karmadaPlacementRow(undefined, jobPod())).toEqual([])
  })
})

describe('maskNodeName', () => {
  it('keeps only the last octet of an IPv4 node name', () => {
    expect(maskNodeName('192.168.0.155')).toBe('xxx.xxx.xxx.155')
    expect(maskNodeName('10.1.2.3')).toBe('xxx.xxx.xxx.3')
  })

  it('leaves non-IPv4 node names alone', () => {
    expect(maskNodeName('node-a3-01')).toBe('node-a3-01')
  })

  it('reports a missing node name', () => {
    expect(maskNodeName(undefined)).toBe('(unknown)')
    expect(maskNodeName('')).toBe('(unknown)')
  })
})

describe('placementLoggingEnabled', () => {
  const original = process.env[ENV_LOG_PLACEMENT]
  afterEach(() => {
    if (original === undefined) {
      delete process.env[ENV_LOG_PLACEMENT]
    } else {
      process.env[ENV_LOG_PLACEMENT] = original
    }
  })

  it('defaults to enabled', () => {
    delete process.env[ENV_LOG_PLACEMENT]
    expect(placementLoggingEnabled()).toBe(true)
    process.env[ENV_LOG_PLACEMENT] = ''
    expect(placementLoggingEnabled()).toBe(true)
  })

  it.each(['0', 'false', 'FALSE', 'no', 'off', ' off '])(
    'is disabled by %p',
    value => {
      process.env[ENV_LOG_PLACEMENT] = value
      expect(placementLoggingEnabled()).toBe(false)
    }
  )

  it.each(['1', 'true', 'yes', 'bogus'])('stays enabled for %p', value => {
    process.env[ENV_LOG_PLACEMENT] = value
    expect(placementLoggingEnabled()).toBe(true)
  })
})
