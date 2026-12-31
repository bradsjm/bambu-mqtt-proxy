import { Sparkline } from '@microcharts/react/sparkline'
import { reading } from './panel'
import { trend, type Sample, type Meter } from './trends'
import type { Tile } from './modules'

/** Keep actual temperatures prominent and show targets only when the heater is on. */
export function Measurement({ tile, meter, detail = false }: { tile: Tile; meter: Meter; detail?: boolean }) {
  // Derive temperature and power readings from the same snapshot in both views.
  const heater = meter === 'Nozzle' ? 'nozzle' : meter === 'Bed' ? 'bed' : undefined
  // Missing measurements must not show as zero or as progress.
  const actual = heater
    ? tile[`${heater}_temp`]
    : meter === 'Power'
      ? tile.pandapwr?.power_w
      : tile.chamber_temp
  // Zero means off, not a target to reach.
  const setpoint = heater && tile[`${heater}_target`]
  // Ignore inactive targets when rendering units or progress.
  const target = setpoint != null && setpoint > 0 ? setpoint : undefined
  // Map the blue-to-red gradient to 0–220 °C so a warm bed remains blue even at its set point.
  const gradient = target ? Math.max(1, 220 / target) : 1
  // Round only displayed numbers, never the progress calculation.
  const digits = detail ? 1 : 0
  return (
    <>
      <span class="measurement" data-heating={target}>
        <strong>{reading(actual, '', digits)}</strong>
        <span>
          {target ? ' / ' + reading(target, '', digits) : ''}
          {actual != null || target ? (meter === 'Power' ? ' W' : ' °C') : ''}
        </span>
      </span>
      {target && actual != null && (
        <span class="heatTrack" aria-hidden="true">
          <i
            style={{
              clipPath: 'inset(0 ' + (100 - Math.min(100, Math.max(0, (100 * actual) / target))) + '% 0 0)',
              backgroundSize: gradient * 100 + '% 100%',
            }}
          />
        </span>
      )}
    </>
  )
}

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
          width={wide ? 78 : 68}
          height={wide ? 18 : 16}
          curve="linear"
          dots="none"
          color="currentColor"
          domain={power ? [0, Math.max(100, Math.ceil(high / 50) * 50)] : [center - radius, center + radius]}
        />
      </span>
      {wide && (
        <small>
          <span>Low {reading(low, unit)}</span> · <span>High {reading(high, unit)}</span>
        </small>
      )}
    </>
  )
}
