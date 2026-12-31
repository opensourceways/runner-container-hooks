import {
  formatLabels,
  formatNumber,
  histogramBucketIndex,
  renderCounter,
  renderHistogram
} from '../src/metrics/registry'

describe('metrics registry', () => {
  describe('formatNumber', () => {
    it('prints integers as-is and trims fractions to at most 6 decimals', () => {
      expect(formatNumber(0)).toBe('0')
      expect(formatNumber(2)).toBe('2')
      expect(formatNumber(1.5)).toBe('1.5')
      expect(formatNumber(70.05)).toBe('70.05')
      expect(formatNumber(0.1234567)).toBe('0.123457')
      expect(formatNumber(1e-7)).toBe('0')
    })
  })

  describe('formatLabels', () => {
    it('renders ordered labels and appends a trailing label last', () => {
      expect(formatLabels([])).toBe('')
      expect(formatLabels([['phase', 'a']])).toBe('{phase="a"}')
      expect(
        formatLabels(
          [
            ['phase', 'a'],
            ['reason', 'b']
          ],
          ['le', '+Inf']
        )
      ).toBe('{phase="a",reason="b",le="+Inf"}')
    })

    it('escapes backslashes, quotes and newlines in values', () => {
      expect(formatLabels([['k', 'a"b\\c\nd']])).toBe('{k="a\\"b\\\\c\\nd"}')
    })
  })

  describe('renderCounter', () => {
    it('emits HELP, TYPE and one sample per row in order', () => {
      expect(
        renderCounter('m_total', 'help text', [
          { labels: [['a', '1']], value: 0 },
          { labels: [], value: 7 }
        ])
      ).toBe(
        '# HELP m_total help text\n' +
          '# TYPE m_total counter\n' +
          'm_total{a="1"} 0\n' +
          'm_total 7\n'
      )
    })
  })

  describe('renderHistogram', () => {
    it('renders cumulative buckets, +Inf, formatted sum and count', () => {
      const out = renderHistogram(
        'm_seconds',
        'help text',
        [1, 2],
        [
          {
            labels: [['phase', 'p']],
            buckets: [2, 1],
            count: 4,
            sum: 10.25
          }
        ]
      )
      expect(out).toBe(
        '# HELP m_seconds help text\n' +
          '# TYPE m_seconds histogram\n' +
          'm_seconds_bucket{phase="p",le="1"} 2\n' +
          'm_seconds_bucket{phase="p",le="2"} 3\n' +
          'm_seconds_bucket{phase="p",le="+Inf"} 4\n' +
          'm_seconds_sum{phase="p"} 10.25\n' +
          'm_seconds_count{phase="p"} 4\n'
      )
    })

    it('treats missing raw buckets as zero', () => {
      const out = renderHistogram(
        'm',
        'h',
        [1, 2, 3],
        [{ labels: [], buckets: [1], count: 1, sum: 0.5 }]
      )
      expect(out).toContain('m_bucket{le="2"} 1\n')
      expect(out).toContain('m_bucket{le="3"} 1\n')
    })
  })

  describe('histogramBucketIndex', () => {
    it('returns the first covering bound, or -1 beyond the last one', () => {
      expect(histogramBucketIndex([1, 2, 3], 0.5)).toBe(0)
      expect(histogramBucketIndex([1, 2, 3], 2)).toBe(1)
      expect(histogramBucketIndex([1, 2, 3], 3.5)).toBe(-1)
    })
  })
})
