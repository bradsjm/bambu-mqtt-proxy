import type { Tile } from './modules'

/** Measured series in Printer tab order. */
export const meters = ['Nozzle', 'Bed', 'Chamber', 'Power'] as const
/** Identify the measurement without parsing a displayed value. */
export type Meter = (typeof meters)[number]
/** Observation time and available readings from a single status response. */
export type Sample = Partial<Record<Meter, number>> & {
  /** Whole seconds on the local clock. */
  second: number
}

/** Sample even idle devices, independently of job and material continuity. */
export function measure(t: Tile, now: number, prior: Sample[] = []) {
  if (!t.connected) return []
  // A later response in the same second replaces the earlier one.
  const second = Math.floor(now / 1000)
  // Never reuse the future after a local clock correction.
  const samples =
    (prior.at(-1)?.second ?? second) > second
      ? []
      : prior.filter((s) => s.second > second - 300 && s.second < second)
  samples.push({
    second,
    Nozzle: t.nozzle_temp,
    Bed: t.bed_temp,
    Chamber: t.chamber_temp,
    Power: t.pandapwr?.power_w,
  })
  return samples
}

/** Keep time proportional and break lines at missed readings or polling outages. */
export function trend(samples: Sample[], meter: Meter) {
  // Missing seconds remain blank; normal one-second polls can straddle a second boundary.
  const data = Array<number | null>(300).fill(null)
  // Right-align the window to the last successful poll.
  const start = (samples.at(-1)?.second ?? 0) - 299
  // Compare only the most recent uninterrupted run for direction.
  let first: number | undefined
  // Track adjacent readings without crossing an explicit null.
  let previous: number | undefined
  // Time since the preceding sample controls gap handling.
  let last = -1
  // Extrema come only from measured data.
  let low = Infinity,
    high = -Infinity
  // Do not draw a trend from isolated points.
  let line = false
  for (const s of samples) {
    // Current value in the requested series.
    const n = s[meter]
    if (n == null || !Number.isFinite(n)) {
      first = previous = undefined
      continue
    }
    // Corresponding whole-second bucket.
    const i = s.second - start
    if (previous != null && i - last <= 3) {
      line = true
      // Fill polling jitter between adjacent observations, never a missing measurement.
      for (let j = last + 1; j < i; j++) data[j] = previous + ((n - previous) * (j - last)) / (i - last)
    } else first = n
    data[i] = previous = n
    low = Math.min(low, n)
    high = Math.max(high, n)
    last = i
  }
  // Require two recent readings; singletons have no direction.
  const change = first == null || previous == null || data[298] == null ? undefined : previous - first
  // Reject small fluctuations rather than oscillating between arrows.
  const direction =
    change == null
      ? undefined
      : Math.abs(change) < (meter === 'Power' ? 10 : 0.5)
        ? 'Stable'
        : change > 0
          ? 'Rising'
          : 'Falling'
  return { data, low, high, line, direction }
}
