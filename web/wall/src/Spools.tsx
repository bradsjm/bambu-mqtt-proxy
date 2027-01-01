import { reading } from './format'
import { rgb, spools, type Tile } from './modules'
import type { Panel } from './panel'

/** A physical position retains its address even when no filament is present. */
export type Spool = ReturnType<typeof spools>[number]

/** Distinguish occupancy from material identification. */
export function material(s: Spool) {
  if (s.fault && !s.loaded) return 'Ran out'
  return s.loaded ? s.material || 'Loaded' : s.loaded === false ? 'Empty' : 'Unknown'
}

/** Describe one position in the same words for both drawings. */
function describe(s: Spool, active: boolean) {
  // An empty slot can retain the previous spool's metadata.
  const left = s.loaded ? s.remain : undefined
  return {
    left,
    color: s.loaded ? (rgb(s.color) ?? '#87929D') : undefined,
    text: material(s) + (left == null ? '' : ' ' + reading(left, '%')),
    title: [
      s.label,
      material(s),
      left != null && reading(left, '% left'),
      active && 'in use',
      s.fault && 'slot error',
    ]
      .filter(Boolean)
      .join(', '),
    class: [active && 'active', !s.loaded && 'empty', s.fault && 'fault'].filter(Boolean).join(' '),
  }
}

/** Only fresh evidence can mark a position as in use. */
function inUse(p: Panel, s: Spool) {
  return p.tone !== 'offline' && p.slot?.label === s.label
}

/** Group positions by unit. The external spool shares the first row in its own column. */
function rows(t: Tile) {
  const all = spools(t),
    external = all.filter((s) => !s.unit),
    units = (t.ams ?? []).map((u) => all.filter((s) => s.unit === u))
  // Four columns keep a single spool the same size as a slot.
  return (units.length ? units : external.length ? [[]] : []).map((group, i) => ({
    unit: group.at(0)?.unit,
    slots: i ? group : [...group, ...external],
    columns: 4 + (units.length && external.length ? 1 : 0),
  }))
}

/** Compact color strip for the wall. A partial fill shows a known amount. */
export function Strip({ p }: { p: Panel }) {
  // A printer without filament data keeps no empty row.
  const groups = rows(p.t)
  if (!groups.length) return null
  return (
    <div class="strips">
      {groups.map(({ unit, slots, columns }) => (
        <ul
          key={unit?.id ?? 'external'}
          class="strip"
          style={{ '--slots': columns }}
          aria-label={unit ? 'AMS ' + (unit.id + 1) : 'Filament'}
        >
          {slots.map((s) => {
            // An unknown amount shows the color only.
            const d = describe(s, inUse(p, s))
            return (
              <li key={s.label} class={d.class} title={d.title}>
                <i style={d.color && { '--color': d.color, '--left': (d.left ?? 100) + '%' }} />
                <span>{(s.unit ? '' : 'Ext ') + d.text}</span>
              </li>
            )
          })}
        </ul>
      ))}
    </div>
  )
}

/** Pick readable slot numbers on any filament color. */
function ink(color: string) {
  // Weighted channels approximate perceived brightness.
  const n = parseInt(color.slice(1), 16)
  return (n >> 16) * 0.3 + ((n >> 8) & 255) * 0.59 + (n & 255) * 0.11 > 140 ? '#10151c' : '#ffffff'
}

/** Selectable spools for the detail view. A ring shows a known amount; a disc shows color only. */
export function Rings({
  p,
  selected,
  select,
}: {
  p: Panel
  selected?: string
  select: (label: string) => void
}) {
  // Circumference of the 15-unit ring radius.
  const length = 2 * Math.PI * 15
  return (
    <>
      {rows(p.t).map(({ unit, slots, columns }) => (
        <div key={unit?.id ?? 'external'}>
          {unit && (
            <div class="feederName">
              <b>AMS {unit.id + 1}</b>
              <span class="muted">
                {[
                  unit.humidity != null && reading(unit.humidity, '% humidity'),
                  unit.temp != null && reading(unit.temp),
                ]
                  .filter(Boolean)
                  .join(', ')}
              </span>
            </div>
          )}
          <div class="rings" style={{ '--slots': columns }}>
            {slots.map((s) => {
              // Inspecting a position never changes the active feeder.
              const d = describe(s, inUse(p, s))
              return (
                <button
                  key={s.label}
                  type="button"
                  class={'ring ' + d.class}
                  aria-label={d.title}
                  aria-pressed={selected === s.label}
                  onClick={() => select(s.label)}
                >
                  <svg viewBox="0 0 40 40" aria-hidden="true">
                    {!d.color ? (
                      <circle class="gap" cx="20" cy="20" r="17" />
                    ) : d.left == null ? (
                      <circle class="edge" cx="20" cy="20" r="18.5" fill={d.color} />
                    ) : (
                      <>
                        <circle class="rest" cx="20" cy="20" r="15" />
                        {/* A thin end mark separates a pale filament from the empty part. */}
                        <circle
                          class="end"
                          cx="20"
                          cy="20"
                          r="15"
                          stroke-dasharray={`${(length * Math.min(100, d.left)) / 100 + 1} ${length}`}
                          transform="rotate(-90 20 20)"
                        />
                        <circle
                          cx="20"
                          cy="20"
                          r="15"
                          fill="none"
                          stroke={d.color}
                          stroke-width="8"
                          stroke-dasharray={`${(length * Math.min(100, d.left)) / 100} ${length}`}
                          transform="rotate(-90 20 20)"
                        />
                        <circle class="edge" cx="20" cy="20" r="19.4" fill="none" />
                      </>
                    )}
                    <circle class="halo" cx="20" cy="20" r="22.5" />
                    <text
                      x="20"
                      y="24.3"
                      style={d.color && d.left == null ? { fill: ink(d.color) } : undefined}
                    >
                      {s.unit ? s.id + 1 : 'Ext'}
                    </text>
                  </svg>
                  <span>{d.text}</span>
                </button>
              )
            })}
          </div>
        </div>
      ))}
    </>
  )
}
