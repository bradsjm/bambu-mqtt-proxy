import { Sparkline } from '@microcharts/react/sparkline'
import { reading } from './panel'
import { trend, type Sample, type Meter } from './trends'

/** One time scale and direction policy for compact and detailed readings. */
export function Trace({
  meter,
  samples,
  wide = false,
}: {
  meter: Meter
  samples?: Sample[]
  wide?: boolean
}) {
  // Missing measurements must not become zeroes or implied directions.
  const { data, low, high, line, direction } = trend(samples ?? [], meter)
  if (!line)
    return wide ? <small>{Number.isFinite(low) ? 'Waiting for more readings' : 'No trend data'}</small> : null
  // Avoid magnifying tiny temperature changes and use a zero baseline for power.
  const power = meter === 'Power',
    unit = power ? ' W' : ' °C'
  // Keep a flat trace centered within a nonzero range.
  const center = (low + high) / 2,
    radius = Math.max(2.5, (high - low) * 0.55)
  // Describe the full window without asserting a trend across gaps.
  const summary = 'Last 5 min: low ' + reading(low, unit) + ', high ' + reading(high, unit)
  return (
    <>
      {!wide && direction && (
        <span
          class="direction"
          data-direction={direction}
          role="img"
          aria-label={meter + ': ' + direction}
          title={direction}
        >
          {direction === 'Rising' ? '↗' : direction === 'Falling' ? '↘' : '→'}
        </span>
      )}
      <span class="spark" title={meter + '. ' + summary}>
        <Sparkline
          data={data}
          title={meter}
          summary={summary}
          width={wide ? 250 : 75}
          height={wide ? 61 : 21}
          curve="linear"
          dots="none"
          color="currentColor"
          domain={power ? [0, Math.max(100, Math.ceil(high / 50) * 50)] : [center - radius, center + radius]}
        />
      </span>
      {wide && (
        <small class="flex justify-between">
          <span>Low {reading(low, unit)}</span>
          <span>High {reading(high, unit)}</span>
        </small>
      )}
    </>
  )
}
