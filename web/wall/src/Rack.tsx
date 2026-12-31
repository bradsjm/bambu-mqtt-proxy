import { rgb, spools } from './modules'
import { reading, value } from './panel'
import type { PanelProps } from './PrinterPanel'

/** A physical position retains its address even when no filament is present. */
type Spool = ReturnType<typeof spools>[number]

/** Distinguish occupancy from material identification. */
export function material(s: Spool) {
  return s.loaded ? s.material || 'Loaded' : s.loaded === false ? 'Empty' : 'Unknown'
}

/** Keep the feeder lamp separate from the inspection outline. */
function Bay({
  s,
  p,
  inspect,
  chosen,
  focus,
}: { s: Spool } & Pick<PanelProps, 'p' | 'inspect' | 'chosen' | 'focus'>) {
  // Require a unique reported selection and fresh data before lighting a feeder.
  const active = p.status !== 'Offline' && p.status !== 'Stale' && p.slot?.label === s.label
  // An empty slot may retain the previous spool's metadata.
  const amount = s.loaded ? s.remain : undefined
  // Unknown amounts use a striped band instead of suggesting a full spool.
  const height = amount == null ? 66 : amount === 0 ? 0 : 22 + Math.min(100, amount) * 0.78
  // Preserve the full material name and known amount in the accessible name.
  const title = [
    p.t.name,
    s.label,
    material(s),
    s.loaded && (amount == null ? 'Remaining unknown' : amount + '% remaining'),
    active && 'Active',
    s.fault && 'Slot error',
  ]
    .filter(Boolean)
    .join(', ')
  return (
    <button
      class={'bay' + (active ? ' feeding' : '') + (s.fault ? ' alarm' : '')}
      title={title}
      aria-label={title}
      aria-pressed={focus ? chosen === s.label : undefined}
      onClick={(e) => inspect(s.label, e.currentTarget)}
    >
      <span class="cassette" aria-hidden="true">
        <span class="reelArea">
          {!s.loaded ? (
            <span class="vacant">{s.loaded == null ? '?' : ''}</span>
          ) : (
            <span
              class={'reel' + (amount == null ? ' estimated' : '')}
              style={{ '--fil': rgb(s) ?? '#87929d', '--fill': height + '%' }}
            >
              <span class="coil" />
              <span class="flange left" />
              <span class="flange right" />
            </span>
          )}
        </span>
        <span class="feeder">
          {s.unit ? s.id + 1 : 'Ext'}
          {s.fault && '!'}
          <span class="led" />
        </span>
      </span>
      <span class="slotInfo">
        <span>{material(s)}</span>
        {amount != null && <span class="leftpct">{value(amount, '%')}</span>}
      </span>
    </button>
  )
}

/** Show each four-position unit in physical order and the external spool separately. */
export function Rack(props: PanelProps) {
  // Group by unit identity rather than flattened position or spool color.
  const { p, focus } = props,
    units = p.t.ams ?? []
  // The external spool has no AMS address.
  const slots = spools(p.t),
    external = slots.find((s) => !s.unit)
  if (!slots.length) return <div class="rack noFeeders">No filament data</div>
  // Only a printing printer with live evidence can animate its active LED.
  const mode =
    p.status === 'Stale' || p.status === 'Offline'
      ? 'offline'
      : p.running
        ? 'printing'
        : p.state === 'Paused'
          ? 'holding'
          : 'standby'
  return (
    <div
      role="group"
      aria-label={p.t.name + ', filament'}
      style={{ '--units': units.length }}
      class={'rack ' + mode + (focus ? ' expanded' : units.length > 1 && !external ? ' multi' : ' mini')}
    >
      {units.map((u) => (
        <div class="bank" key={u.id}>
          <div class="unitname">
            <b>AMS {u.id + 1}</b>
            {(u.humidity != null || u.temp != null) && (
              <span>
                {u.humidity != null && u.humidity + '% humidity'}
                {u.humidity != null && u.temp != null && ' · '}
                {u.temp != null && reading(u.temp, ' °C', focus ? 1 : 0)}
              </span>
            )}
          </div>
          <div class="bays">
            {slots
              .filter((s) => s.unit === u)
              .map((s) => (
                <Bay key={s.label} {...props} s={s} />
              ))}
          </div>
        </div>
      ))}
      {external && (
        <div class="external">
          <span>External spool</span>
          <Bay {...props} s={external} />
        </div>
      )}
    </div>
  )
}
