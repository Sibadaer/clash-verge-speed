import { describe, expect, test } from 'vitest'

import { compareSpeed, formatSpeed, type SpeedLike } from './speed'

const measured = (speedBps: number, patch: Partial<SpeedLike> = {}) =>
  ({
    status: 'ok',
    bytes: 1024,
    speedBps,
    durationMs: 1000,
    error: null,
    ...patch,
  }) satisfies SpeedLike

describe('compareSpeed', () => {
  test('sorts measured speeds descending with partial samples measured', () => {
    const values = [
      undefined,
      measured(1024),
      measured(10 * 1024 * 1024),
      measured(2 * 1024 * 1024, { status: 'partial', error: 'timed out' }),
      measured(0, { status: 'failed', bytes: 0 }),
      measured(5 * 1024 * 1024),
    ]
    const sorted = values.slice().sort((a, b) => compareSpeed(a, b))
    expect(sorted[0]).toBe(values[2])
    expect(sorted[1]).toBe(values[5])
    expect(sorted[2]).toBe(values[3])
    expect(sorted[3]).toBe(values[1])
    expect(sorted.slice(4)).toEqual(
      expect.arrayContaining([values[0], values[4]]),
    )
  })

  test('treats zero or failed samples as unmeasured', () => {
    expect(compareSpeed(measured(0), undefined)).toBe(0)
    expect(
      compareSpeed(
        measured(100, { status: 'failed', bytes: 100 }),
        measured(50),
      ),
    ).toBe(1)
    expect(compareSpeed(measured(Number.NaN), measured(50))).toBe(1)
  })
})

describe('formatSpeed', () => {
  test('formats bytes per second as MB/s with bounded precision', () => {
    expect(formatSpeed(0)).toBe('0 MB/s')
    expect(formatSpeed(Number.NaN)).toBe('0 MB/s')
    expect(formatSpeed(1024)).toBe('<0.01 MB/s')
    expect(formatSpeed(512 * 1024)).toBe('0.50 MB/s')
    expect(formatSpeed(12.34 * 1024 * 1024)).toBe('12.3 MB/s')
    expect(formatSpeed(125.6 * 1024 * 1024)).toBe('126 MB/s')
  })
})
