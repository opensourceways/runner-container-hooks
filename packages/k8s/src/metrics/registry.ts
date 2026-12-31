// Prometheus text exposition rendering (format version 0.0.4, which is also
// what the Pushgateway accepts). Domains describe their series as rows; the
// helpers own HELP/TYPE ordering, label ordering and number formatting.

/** Ordered label name/value pairs appended to a series name. */
export type LabelSet = readonly (readonly [string, string])[]

/** Integers as-is; fractions with at most 6 decimals and no trailing zeros. */
export function formatNumber(value: number): string {
  if (Number.isInteger(value)) {
    return String(value)
  }
  return value.toFixed(6).replace(/0+$/, '').replace(/\.$/, '')
}

export function escapeLabelValue(value: string): string {
  return value.replace(/\\/g, '\\\\').replace(/"/g, '\\"').replace(/\n/g, '\\n')
}

/** `{a="1",b="2"}` with an optional trailing label (used for `le`). */
export function formatLabels(
  labels: LabelSet,
  trailing?: readonly [string, string]
): string {
  const parts = [...labels, ...(trailing ? [trailing] : [])].map(
    ([name, value]) => `${name}="${escapeLabelValue(value)}"`
  )
  return parts.length ? `{${parts.join(',')}}` : ''
}

export interface CounterRow {
  labels: LabelSet
  value: number
}

export function renderCounter(
  name: string,
  help: string,
  rows: readonly CounterRow[]
): string {
  const lines = [`# HELP ${name} ${help}`, `# TYPE ${name} counter`]
  for (const row of rows) {
    lines.push(`${name}${formatLabels(row.labels)} ${row.value}`)
  }
  return `${lines.join('\n')}\n`
}

export interface HistogramSample {
  // Raw observation count per finite bucket bound (non-cumulative).
  buckets: readonly number[]
  count: number
  sum: number
}

export interface HistogramRow extends HistogramSample {
  labels: LabelSet
}

/** Persisted histogram accumulator shared by the metric domains. */
export interface HistogramState {
  count: number
  sum: number
  // Raw observation count per finite bucket bound (non-cumulative).
  buckets: number[]
}

export function newHistogramState(bounds: readonly number[]): HistogramState {
  return { count: 0, sum: 0, buckets: bounds.map(() => 0) }
}

/** Defensive read of a persisted histogram; anything odd becomes zero. */
export function normalizeHistogramState(
  raw: unknown,
  bounds: readonly number[]
): HistogramState {
  const state = newHistogramState(bounds)
  if (!raw || typeof raw !== 'object') {
    return state
  }
  const source = raw as Record<string, unknown>
  const number = (value: unknown): number =>
    typeof value === 'number' && Number.isFinite(value) && value >= 0
      ? value
      : 0
  state.count = number(source.count)
  state.sum = number(source.sum)
  if (Array.isArray(source.buckets)) {
    for (let i = 0; i < state.buckets.length; i++) {
      state.buckets[i] = number(source.buckets[i])
    }
  }
  return state
}

export function observeHistogramState(
  state: HistogramState,
  bounds: readonly number[],
  value: number
): void {
  state.count += 1
  state.sum += value
  const index = histogramBucketIndex(bounds, value)
  if (index >= 0) {
    state.buckets[index] += 1
  }
}

export function histogramRow(
  labels: LabelSet,
  state: HistogramState
): HistogramRow {
  return { labels, buckets: state.buckets, count: state.count, sum: state.sum }
}

/** Index of the first bound that covers `value`; -1 means +Inf only. */
export function histogramBucketIndex(
  bounds: readonly number[],
  value: number
): number {
  for (let i = 0; i < bounds.length; i++) {
    if (value <= bounds[i]) {
      return i
    }
  }
  return -1
}

export function renderHistogram(
  name: string,
  help: string,
  bounds: readonly number[],
  rows: readonly HistogramRow[]
): string {
  const lines = [`# HELP ${name} ${help}`, `# TYPE ${name} histogram`]
  for (const row of rows) {
    let cumulative = 0
    for (let i = 0; i < bounds.length; i++) {
      cumulative += row.buckets[i] ?? 0
      lines.push(
        `${name}_bucket${formatLabels(row.labels, ['le', formatNumber(bounds[i])])} ${cumulative}`
      )
    }
    lines.push(
      `${name}_bucket${formatLabels(row.labels, ['le', '+Inf'])} ${row.count}`
    )
    lines.push(
      `${name}_sum${formatLabels(row.labels)} ${formatNumber(row.sum)}`
    )
    lines.push(`${name}_count${formatLabels(row.labels)} ${row.count}`)
  }
  return `${lines.join('\n')}\n`
}
