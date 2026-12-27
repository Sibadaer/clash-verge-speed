export type SpeedLike = {
  status: string
  bytes: number
  speedBps?: number | null
  durationMs?: number | null
  error?: string | null
}

type MeasuredSpeed = SpeedLike & { speedBps: number }

export const isMeasuredSpeed = (
  result: SpeedLike | null | undefined,
): result is MeasuredSpeed =>
  result != null &&
  result.status !== 'failed' &&
  result.bytes > 0 &&
  typeof result.speedBps === 'number' &&
  Number.isFinite(result.speedBps) &&
  result.speedBps > 0

/** Larger measured speeds sort first; unmeasured and failed entries sort last. */
export const compareSpeed = (
  a: SpeedLike | null | undefined,
  b: SpeedLike | null | undefined,
) => {
  const aMeasured = isMeasuredSpeed(a)
  const bMeasured = isMeasuredSpeed(b)
  if (aMeasured && bMeasured) return b.speedBps - a.speedBps
  if (aMeasured) return -1
  if (bMeasured) return 1
  return 0
}

export const formatSpeed = (speedBps?: number | null) => {
  if (
    typeof speedBps !== 'number' ||
    !Number.isFinite(speedBps) ||
    speedBps <= 0
  ) {
    return '0 MB/s'
  }
  const mbps = speedBps / (1024 * 1024)
  if (mbps < 0.01) return '<0.01 MB/s'
  const digits = mbps >= 100 ? 0 : mbps >= 10 ? 1 : 2
  return `${mbps.toFixed(digits)} MB/s`
}

export const formatSpeedDetail = (result: SpeedLike) => {
  const bytes = result.bytes / (1024 * 1024)
  const seconds = (result.durationMs ?? 0) / 1000
  const detail = `${formatSpeed(result.speedBps)} · ${bytes.toFixed(1)} MB / ${seconds.toFixed(1)} s`
  return result.error ? `${detail} · ${result.error}` : detail
}
