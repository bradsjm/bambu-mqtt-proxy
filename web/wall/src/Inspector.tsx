import { useEffect, useState } from 'preact/hooks'
import type { ComponentChildren } from 'preact'
import { gadget, rgb, spools, type Tile } from './modules'
import { Trace } from './Traces'
import { meters } from './trends'
import { material } from './Rack'
import { clock, duration, reading, value, type Panel } from './panel'
import { cause } from './live'
import { Preview, type PanelProps } from './PrinterPanel'

/** Stable order for the tab list and keyboard navigation. */
const tabs = ['Printer', 'Job', 'Filament', 'Checks', 'Activity'] as const
/** Use tab names for destinations so changing the display order cannot retarget an action. */
export type Tab = (typeof tabs)[number]

/** Keep unavailable observations distinct from false and zero. */
function Row({ name, children }: { name: string; children: ComponentChildren }) {
  return (
    <div class="pair">
      <span>{name}</span>
      <strong>{typeof children === 'boolean' ? (children ? 'On' : 'Off') : (children ?? '—')}</strong>
    </div>
  )
}

/** The sliced surface is a requirement, not a sensor reading. */
function Job({ p }: { p: Panel }) {
  // Past previews cannot fill current readings.
  const preview = p.t.jobpreview?.job_preview,
    meta = p.t.jobpreview?.job_metadata
  if (!preview) return <p>No job preview available.</p>
  // Calculate elapsed time only when this job has a known start.
  const t = p.t,
    plate = meta?.plate
  // An unknown end does not justify an advancing timer.
  const end = t.ended_at ? Date.parse(t.ended_at) : p.ended ? undefined : p.now
  return (
    <>
      <div class="job flex items-center gap-3">
        {preview.status === 'ready' && preview.image_url ? (
          <Preview src={preview.image_url} />
        ) : (
          <span>{preview.status}</span>
        )}
        <div>
          <small>{preview.current ? 'Current job' : 'Last job'}</small>
          <h2>{preview.job_name}</h2>
          <span>
            Plate {plate?.index ?? '—'} · {plate?.name ?? '—'}
          </span>
        </div>
      </div>
      {meta?.warnings?.map((w) => (
        <p key={w.code}>{w.message}</p>
      ))}
      <Row name="Required surface">{plate?.bed_type}</Row>
      <Row name="Elapsed">
        {preview.current && t.started_at && end != null
          ? duration(Math.floor((end - Date.parse(t.started_at)) / 60000))
          : '—'}
      </Row>
      <Row name="Slice estimate">
        {plate?.estimated_seconds != null ? duration(Math.round(plate.estimated_seconds / 60)) : '—'}
      </Row>
      <Row name="First layer">{reading(plate?.first_layer_seconds, ' s')}</Row>
      <Row name="Objects">{meta?.objects?.reduce((n, o) => n + o.count, 0)}</Row>
      <Row name="Planned material">{reading(plate?.weight_g, ' g')}</Row>
      {meta?.materials?.map((m) => (
        <Row key={m.id} name={m.type ?? '—'}>
          <i class="swatch" style={{ background: rgb({ ...m, loaded: true }) }} /> {reading(m.used_g, ' g')} ·{' '}
          {reading(m.used_m, ' m')}
        </Row>
      ))}
      <details>
        <summary>Slice settings and source</summary>
        {meta?.objects?.map((o) => (
          <Row key={o.name} name={o.name}>
            {o.count}
          </Row>
        ))}
        <Row name="Layer height">{value(meta?.process?.layer_height_mm, ' mm')}</Row>
        <Row name="Infill">{value(meta?.process?.infill_percent, '%')}</Row>
        <Row name="Supports">{plate?.supports}</Row>
        <Row name="Source">{meta?.source}</Row>
        <Row name="Designer">{meta?.designer}</Row>
        <Row name="Title">{meta?.title}</Row>
        <Row name="Description">{meta?.description}</Row>
        <Row name="License">{meta?.license}</Row>
        <Row name="Retrieved">{clock(preview.retrieved_at)}</Row>
      </details>
    </>
  )
}

/** Selecting a spool for inspection never changes the reported active tray. */
function Filament({ p, chosen, inspect }: PanelProps) {
  // Resolve the current report on every update, including when a unit is removed.
  const slots = spools(p.t)
  // Default to the selected feeder only when its identity is unambiguous.
  const selected = slots.find((s) => s.label === chosen) ?? p.slot ?? slots[0]
  if (!selected) return <p>No filament data available.</p>
  return (
    <>
      <h2>{selected.label}</h2>
      {selected.fault && <p>Slot error</p>}
      {p.status !== 'Stale' && p.status !== 'Offline' && p.slot?.label === selected.label && <p>Active</p>}
      <Row name="Material">{material(selected)}</Row>
      <Row name="Brand">{selected.loaded ? selected.sub_brand : '—'}</Row>
      <Row name="Color">{rgb(selected)}</Row>
      <Row name="Remaining">{value(selected.loaded ? selected.remain : undefined, '%')}</Row>
      <Row name="Nozzle range">
        {selected.loaded && selected.nozzle_temp_min != null && selected.nozzle_temp_max != null
          ? selected.nozzle_temp_min + ' to ' + selected.nozzle_temp_max + ' °C'
          : '—'}
      </Row>
      {p.t.ams?.map((u) => (
        <div class="spools" key={u.id}>
          <strong>AMS {u.id + 1}</strong>
          {slots
            .filter((s) => s.unit === u)
            .map((s) => (
              <button
                class="btn"
                key={s.id}
                aria-label={s.label + ' · ' + material(s)}
                aria-pressed={s.label === selected.label}
                onClick={() => inspect(s.label)}
              >
                <i class="swatch" style={{ background: rgb(s) }} />
                {s.id + 1}
              </button>
            ))}
        </div>
      ))}
      {p.t.ext_spool && (
        <button class="btn" aria-pressed={!selected.unit} onClick={() => inspect('External spool')}>
          External spool
        </button>
      )}
    </>
  )
}

/** Show probabilities and thresholds on the same percentage scale. */
function percent(n?: number) {
  return reading(n == null ? undefined : n * 100, '%')
}

/** Separate quality, monitoring availability and the outcome of intervention. */
function Checks({ p, send, record }: PanelProps) {
  // Plate occupancy and first layer are independent observations.
  const d = p.t.detection,
    c = p.t.platecheck,
    l = c?.first_layer
  return (
    <>
      <h2>Gadget AI</h2>
      {d ? (
        <>
          <Row name="Monitoring">{d.state}</Row>
          <Row name="Score">{gadget(d)}</Row>
          <Row name="Last inspection">
            {value(d.age_seconds == null ? undefined : Math.round(d.age_seconds), ' s ago')}
          </Row>
          <Row name="Inspected layer">{d.last_inspected_layer}</Row>
          <Row name="Next check">
            {value(d.next_check_seconds == null ? undefined : Math.ceil(d.next_check_seconds), ' s')}
          </Row>
          <label class="switch">
            <input
              type="checkbox"
              checked={d.enabled}
              disabled={
                !p.t.connected ||
                record.history.stale ||
                !!record.pending ||
                record.waiting?.includes('monitor') ||
                d.suspended ||
                ['blocked', 'unsupported'].includes(d.state)
              }
              onChange={(e) => {
                e.currentTarget.checked = d.enabled
                send({ action: 'monitor', token: d.session_id, on: !d.enabled })
              }}
            />{' '}
            {d.session_id && d.disabled_until !== 'user_enables_or_restart'
              ? 'Monitor this job'
              : 'Enable monitoring'}
          </label>
          {record.feedback && <p>{record.feedback}</p>}
          <p>
            {d.message ||
              (!d.enabled && d.disabled_until && d.reason === 'user_disabled'
                ? null
                : d.reason?.replaceAll('_', ' '))}
          </p>
          {!d.enabled && d.disabled_until && (
            <p>
              {d.disabled_until === 'user_enables_or_restart'
                ? 'Monitoring stays off until you turn it on or the proxy restarts.'
                : 'Off for this job. Resumes on the next print or proxy restart.'}
            </p>
          )}
          {d.enabled && !d.suspended && !['blocked', 'unsupported'].includes(d.state) && (
            <p>
              {d.session_id
                ? 'Turning off stops monitoring for this job only. It resumes on the next print or proxy restart.'
                : 'Turning off keeps monitoring off until you turn it on or the proxy restarts.'}
            </p>
          )}
          <details>
            <summary>Inspection details</summary>
            <Row name="Pause">{d.pause_state}</Row>
            <Row name="Processing">{d.processing}</Row>
            <Row name="Fallback">{d.using_fallback}</Row>
            <Row name="Suspended">{d.suspended}</Row>
            <Row name="Faster checks">{d.faster_inspection}</Row>
          </details>
        </>
      ) : (
        <p>No Gadget data available.</p>
      )}
      <h2>Plate check</h2>
      <Row name={c?.homing ? 'After homing' : 'Bed occupancy'}>{c?.state}</Row>
      {c?.reason}
      <Row name="First layer">{l?.state}</Row>
      {l?.reason}
      {c && (
        <details>
          <summary>Findings and thresholds</summary>
          <Row name="Occupied bed score">{percent(c.p_occupied)}</Row>
          <Row name="First layer threshold">{percent(l?.cutoff)}</Row>
          <Row name="Minimum first layer clarity">{percent(l?.min_clarity)}</Row>
          <Row name="Clear bed score">{percent(c.p_clear)}</Row>
          <Row name="Clarity">{percent(c.p_assessable)}</Row>
          <Row name="Threshold">{percent(c.cutoff)}</Row>
          <Row name="Minimum clarity">{percent(c.min_clarity)}</Row>
          <Row name="First layer clarity">{percent(l?.p_assessable)}</Row>
          <Row name="Detached">{percent(l?.p_detached)}</Row>
          <Row name="Tangled">{percent(l?.p_tangled)}</Row>
          <Row name="Nozzle blob">{percent(l?.p_nozzle_blob)}</Row>
          <Row name="Incomplete material">{percent(l?.p_incomplete)}</Row>
          <Row name="Pause">{l?.pause}</Row>
        </details>
      )}
    </>
  )
}

/** Measurements and accessories remain available when other modules are absent. */
function Printer({ p, record, history }: PanelProps) {
  // Charts describe recent measurements, not future targets.
  const t = p.t,
    live = !!history
  return (
    <>
      <small class="chartScale flex justify-between">
        <span>5 min ago</span>
        <span>Now</span>
      </small>
      {meters.map((meter, i) => {
        // Preserve targets and readings even before a trace exists.
        const n = [t.nozzle_temp, t.bed_temp, t.chamber_temp, t.pandapwr?.power_w][i],
          target = [t.nozzle_target, t.bed_target][i]
        return (
          <div class="curve" key={meter} data-meter={meter}>
            <Row name={meter}>
              {reading(n, meter === 'Power' ? ' W' : ' °C')}
              {target != null && target > 0 ? ' / ' + reading(target) : ''}
            </Row>
            <Trace wide samples={record.samples} meter={meter} />
          </div>
        )
      })}
      <h2>{t.model}</h2>
      <Row name="Panda Breath">{t.pandabreath?.link}</Row>
      {t.pandabreath && (
        <Row name={t.pandabreath.trend ?? 'Accessory'}>
          {reading(t.pandabreath.chamber_c)} · {reading(t.pandabreath.rate_c_per_min, ' °C/min')}
        </Row>
      )}
      <Row name="Panda Power">{t.pandapwr?.link ?? '—'}</Row>
      <Row name="Speed">
        {t.speed_profile ?? '—'} · {value(t.speed_percent, '%')}
      </Row>
      <Row name="Camera">
        {t.camera_reason ?? (t.camera_supported ? (live ? 'Supported' : 'Sample frame') : 'Unavailable')}
      </Row>
      <details>
        <summary>Fans and hardware</summary>
        {(['part', 'aux', 'chamber', 'heatbreak'] as const).map((k) => (
          <Row key={k} name={k[0].toUpperCase() + k.slice(1) + ' fan'}>
            {value(t.fans?.[k], '%')}
          </Row>
        ))}
        <Row name="Serial">{t.serial}</Row>
        <Row name="SD card">{t.sd_card}</Row>
        <Row name="External spool sensor">{t.ext_spool_filament_detected}</Row>
        <Row name="Light">{t.chamber_light}</Row>
        <Row name="Timelapse">{t.timelapse}</Row>
        <Row name="Native first layer">{t.first_layer_inspection}</Row>
        <Row name="Native spaghetti detection">{t.spaghetti_detection}</Row>
        <Row name="Report age">{reading(t.freshness?.last_report_age_seconds, ' s')}</Row>
        <Row name="Frame age">
          {value(t.frame_age_seconds == null ? undefined : Math.round(t.frame_age_seconds), ' s')}
        </Row>
      </details>
      {Object.entries(t.modules ?? {}).map(([name, m]) => (
        <div key={name}>
          {m.readings?.map((r) => (
            <p key={r.text}>{r.text}</p>
          ))}
          {m.panel && (
            <>
              <h2>{m.panel.title}</h2>
              {m.panel.rows?.map((r, i) => (
                <div key={i}>
                  {r.section && r.section !== m.panel?.rows[i - 1]?.section && <h3>{r.section}</h3>}
                  <Row name={r.label}>{r.value}</Row>
                  {r.note && <p>{r.note}</p>}
                </div>
              ))}
            </>
          )}
        </div>
      ))}
      {live ? (
        <a href="/config">Safety and notification settings</a>
      ) : (
        <p>Safety and notification settings are in /config on the live proxy.</p>
      )}
    </>
  )
}

/** All concurrent causes stay reachable independently of the leading stripe. */
export function Issues({ p }: { p: Panel }) {
  return (
    <>
      {p.issues.map((i) => (
        <p key={i.text}>{i.text}</p>
      ))}
      {p.t.problems?.flatMap((problem) =>
        problem.codes.map((c) => (
          <p key={c.code}>
            {c.code} · {c.message} <Reference url={c.url} />
          </p>
        )),
      )}
      {p.issues.length === 0 && <p>No current issues reported.</p>}
    </>
  )
}

/** Keep printer-provided references out of the page's browsing context. */
function Reference({ url }: { url?: string }) {
  return url && /^https?:\/\//i.test(url) ? (
    <a target="_blank" rel="noopener noreferrer" href={url}>
      Look up
    </a>
  ) : null
}

/** Request older events only while Activity is open and the operator expands it. */
function Activity({ p, history }: PanelProps) {
  // The embedded entries stay visible through reloads and errors.
  const { serial, activity, activity_total } = p.t
  // Refresh only when the head changes, not on each telemetry poll.
  const head = activity[0]?.id
  // Do not reuse history when the log shrinks below the embedded limit.
  const more = !!history && (activity_total ?? 0) > activity.length
  // Expansion lasts only while this tab stays open.
  const [expanded, expand] = useState(false)
  // A response belongs to one serial and head.
  const [page, setPage] = useState<{ head?: number; entries?: Tile['activity']; error?: string }>()
  useEffect(() => {
    setPage(undefined)
    if (!expanded || !more || !history) return
    // Drop late completions when the selection changes.
    const ctrl = new AbortController()
    // Retry only failed reads, even if an idle printer emits no new events.
    let retry: number | undefined
    const load = async () => {
      try {
        // The selection can change while the request is in flight.
        const entries = await history(serial, ctrl.signal)
        if (!ctrl.signal.aborted) setPage({ head, entries })
      } catch (e) {
        if (ctrl.signal.aborted) return
        setPage({
          head,
          error: 'Could not load older events: ' + cause(e) + '. Showing recent events. Retrying in 2 s.',
        })
        retry = window.setTimeout(load, 2000)
      }
    }
    void load()
    return () => {
      clearTimeout(retry)
      ctrl.abort()
    }
  }, [expanded, more, head, serial, history])
  // Never flash a previous result during the effect transition.
  const result = expanded && more && page?.head === head ? page : undefined
  return (
    <>
      <h2>Recent activity</h2>
      {!activity.length && <p>No recent events.</p>}
      {more && (
        <button aria-expanded={expanded} onClick={() => expand(!expanded)}>
          {expanded ? 'Show recent' : 'Show all'}
        </button>
      )}
      {result?.error && <p role="status">{result.error}</p>}
      {(result?.entries ?? activity).map((e) => (
        <p key={e.id}>
          <small>
            <time dateTime={e.time} title={e.time}>
              {new Date(e.time).toLocaleDateString()} · {clock(e.time)}
            </time>{' '}
            · {e.severity}
          </small>
          <br />
          {e.message} <Reference url={e.url} />
        </p>
      ))}
    </>
  )
}

/** One roving tab stop, with each selection owned by its printer. */
export function Inspector(props: PanelProps & { tab: Tab; select: (tab: Tab) => void }) {
  // Render one panel without remounting the camera.
  const { p, tab, select } = props
  return (
    <aside>
      <div class="nav nav-underline" role="tablist" aria-label="Printer details">
        {tabs.map((label, i) => (
          <button
            key={label}
            role="tab"
            class={'nav-link' + (label === tab ? ' active' : '')}
            id={'tab' + i}
            aria-controls="details"
            aria-selected={label === tab}
            tabIndex={label === tab ? 0 : -1}
            onClick={() => select(label)}
            onKeyDown={(e) => {
              // Clamp Home and End and wrap both arrow directions.
              const next = (
                { ArrowLeft: (i + 4) % 5, ArrowRight: (i + 1) % 5, Home: 0, End: 4 } as Record<string, number>
              )[e.key]
              if (next != null) {
                e.preventDefault()
                select(tabs[next])
                document.getElementById('tab' + next)?.focus()
              }
            }}
          >
            {label}
          </button>
        ))}
      </div>
      <div role="tabpanel" id="details" aria-labelledby={'tab' + tabs.indexOf(tab)} tabIndex={0}>
        {tab === 'Printer' ? (
          <Printer {...props} />
        ) : tab === 'Job' ? (
          <Job p={p} />
        ) : tab === 'Filament' ? (
          <Filament {...props} />
        ) : tab === 'Checks' ? (
          <Checks {...props} />
        ) : (
          <>
            <h2>Current issues</h2>
            <Issues p={p} />
            <Activity key={p.t.serial} {...props} />
          </>
        )}
      </div>
    </aside>
  )
}
