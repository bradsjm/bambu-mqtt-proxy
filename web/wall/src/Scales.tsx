import { duration, reading } from './format'
import type { Assessment } from './panel'
import { trend, type Meter, type Sample } from './trends'

/** Fixed scales in °C keep bars comparable between printers. */
const ranges = { Nozzle: 300, Bed: 120, Chamber: 60 }
/** Heat stops shared by the bars and the temperature trends. */
const stops = [
  [0, 47, 140, 255],
  [0.25, 31, 196, 244],
  [0.5, 255, 204, 51],
  [0.72, 255, 138, 31],
  [1, 255, 61, 61],
]

/** Limit a share of a scale to a CSS percentage. */
function share(value: number, range: number) {
  return Math.max(0, Math.min(100, (100 * value) / range)) + '%'
}

/** Match a trend to the end color of its heat bar. */
function heatColor(share: number) {
  // The first stop at or above the share closes the segment.
  const end = Math.max(
      1,
      stops.findIndex((s) => s[0] >= Math.min(1, share)),
    ),
    [from, ...low] = stops[end - 1],
    [to, ...high] = stops[end]
  // Interpolate each channel within the segment.
  const at = Math.max(0, (Math.min(1, share) - from) / (to - from))
  return `rgb(${low.map((c, i) => Math.round(c + (high[i] - c) * at)).join()})`
}

/** Fill to the measured temperature and mark the target. */
export function Heat({
  meter,
  actual,
  target,
}: {
  meter: keyof typeof ranges
  actual?: number
  target?: number
}) {
  return (
    <span class="heat" aria-hidden="true">
      {actual != null && (
        <i style={{ clipPath: `inset(0 calc(100% - ${share(actual, ranges[meter])}) 0 0 round 3px)` }} />
      )}
      {!!target && target > 0 && <b style={{ left: share(target, ranges[meter]) }} />}
    </span>
  )
}

/** Show the ten-point Gadget score as colored segments. */
export function Score({ result }: { result: Assessment }) {
  return (
    <span class="score" data-band={result.band} data-old={result.old || undefined} aria-hidden="true">
      {Array.from({ length: 10 }, (_, i) => (
        <i key={i} class={i < (result.score ?? 0) ? 'on' : undefined} />
      ))}
    </span>
  )
}

/** Fill to a percentage. */
export function Level({ percent }: { percent?: number }) {
  return (
    <span class="level" aria-hidden="true">
      <i style={{ width: share(percent ?? 0, 100) }} />
    </span>
  )
}

/** Translate a signal strength into bars and a word. */
export function signal(dbm?: number) {
  if (dbm == null) return { bars: 0, text: '—' }
  // The thresholds follow common Wi-Fi survey bands.
  const bars = dbm >= -55 ? 4 : dbm >= -65 ? 3 : dbm >= -75 ? 2 : 1
  return { bars, text: ['Weak', 'Fair', 'Good', 'Strong'][bars - 1] }
}

/** Show signal bars colored by strength. */
export function Signal({ bars }: { bars: number }) {
  return (
    <span class="signal" data-band={bars > 2 ? 'good' : bars > 1 ? 'fair' : 'poor'} aria-hidden="true">
      {[1, 2, 3, 4].map((n) => (
        <i key={n} class={n <= bars ? 'on' : undefined} />
      ))}
    </span>
  )
}

/** Draw recent measurements without bridging a gap in the data. */
export function Trace({
  meter,
  samples,
  target,
  detail,
}: {
  meter: Meter
  samples?: Sample[]
  target?: number
  detail?: boolean
}) {
  // Use the same window for the line and its extremes.
  const { data, low, high, line } = trend(samples ?? [], meter)
  if (!line) return detail ? <span class="muted">Collecting readings</span> : <span class="trace" />
  // Power uses a zero baseline. Temperature must not magnify tiny changes.
  const power = meter === 'Power',
    unit = power ? ' W' : '°',
    pad = Math.max(2, (high - low) * 0.3),
    goal = !power && target && target > 0 ? target : undefined,
    bottom = power ? 0 : Math.min(low, goal ?? low) - pad,
    top = power ? Math.max(60, high * 1.1) : Math.max(high, goal ?? high) + pad
  // Stretch the available readings so a new page does not draw a speck.
  const start = Math.min(
      data.findIndex((n) => n != null),
      data.length - 5,
    ),
    span = data.length - 1 - start
  // Convert a measurement to the inverted SVG axis.
  const y = (n: number) => (30 - (28 * (n - bottom)) / (top - bottom)).toFixed(1)
  // Each uninterrupted run is a separate path.
  const runs: { from: number; to: number; path: string }[] = []
  data.slice(start).forEach((n, x) => {
    if (n == null) return
    // Extend the last run only from the adjacent second.
    const run = runs.at(-1)
    if (run?.to === x - 1) {
      run.to = x
      run.path += `L${x} ${y(n)}`
    } else runs.push({ from: x, to: x, path: `M${x} ${y(n)}` })
  })
  // Match temperatures to their bars and keep power distinct from every state.
  const heat = meter === 'Power' ? '' : heatColor((data.findLast((n) => n != null) ?? 0) / ranges[meter])
  // Darken thin heat lines so that they stay visible on a light surface.
  const color = heat ? `color-mix(in srgb, ${heat} 60%, light-dark(#15181a, ${heat}))` : 'var(--power)'
  return (
    <>
      <svg
        class="trace"
        viewBox={`0 0 ${span} 32`}
        preserveAspectRatio="none"
        role="img"
        aria-label={`${meter}, last ${duration(span)}: low ${reading(low, unit)}, high ${reading(high, unit)}`}
      >
        {power &&
          runs.map((run) => (
            <path
              key={run.from}
              d={`${run.path}L${run.to} 32H${run.from}Z`}
              fill={color}
              opacity="0.28"
            />
          ))}
        {goal != null && <path class="goal" d={`M0 ${y(goal)}H${span}`} />}
        <path class="line" d={runs.map((run) => run.path).join('')} style={{ stroke: color }} />
      </svg>
      {detail && (
        <span class="extremes">
          <span>Low {reading(low, unit)}</span>
          <span>High {reading(high, unit)}</span>
        </span>
      )}
    </>
  )
}
