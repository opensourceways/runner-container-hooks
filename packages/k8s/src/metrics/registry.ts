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
