import type { ComponentChildren } from 'preact'
import { useEffect, useId, useState } from 'preact/hooks'
import { duration, grams, reading, when, words } from './format'
import { cause } from './live'
import { rgb, spools, type Tile } from './modules'
import { elapsed, gadget, type Panel } from './panel'
import { Actions, Cell, Headline, Issue, Preview, Readings, type PanelProps } from './PrinterPanel'
import { Level, Score, Signal, signal, Trace } from './Scales'
import { material, Rings } from './Spools'

/** Stable order for the tab list and keyboard navigation. */
const tabs = ['Now', 'Job', 'History'] as const

/** Omit a fact that the source did not supply. */
function Fact({ name, children }: { name: string; children?: ComponentChildren }) {
  if (children == null || children === '' || children === '—') return null
  return (
    <div>
      <dt>{name}</dt>
      <dd>{typeof children === 'boolean' ? (children ? 'On' : 'Off') : children}</dd>
    </div>
  )
}

/** Keep printer-provided references out of the page's browsing context. */
export function Reference({ url }: { url?: string }) {
  return url && /^https?:\/\//i.test(url) ? (
    <a target="_blank" rel="noopener noreferrer" href={url}>
      Look up
    </a>
  ) : null
}

/** Inspect the loaded spools without changing the active feeder. */
function Filament({ p }: { p: Panel }) {
  // The choice belongs to a physical address, not to a list position.
  const [chosen, choose] = useState<string>()
  const slots = spools(p.t)
  const spool = slots.find((s) => s.label === chosen) ?? p.slot
  if (!slots.length) return null
  return (
    <section>
      <Rings p={p} selected={spool?.label} select={choose} />
      {spool?.loaded && (
        <dl class="facts">
          <Fact name="Material">{spool.sub_brand || material(spool)}</Fact>
          <Fact name="Nozzle range">
            {spool.nozzle_temp_min != null && spool.nozzle_temp_max != null
              ? reading(spool.nozzle_temp_min, '') + ' to ' + reading(spool.nozzle_temp_max)
              : undefined}
          </Fact>
        </dl>
      )}
    </section>
  )
}

/** Separate the score, its schedule and the monitoring switch. */
function Gadget({ p, send, record }: PanelProps) {
  // The module is optional.
  const d = p.t.detection
  if (!d) return null
  // The words stand alone when there is no score.
  const result = gadget(d)
  return (
    <section>
      <div class="assessment" data-band={result.band}>
        <h3>Gadget</h3>
        <strong>{result.score ? `${result.text}, ${result.score} of 10` : result.text}</strong>
        <Score result={result} />
        <span class="muted">
          {[
            d.age_seconds != null && 'Checked ' + duration(d.age_seconds) + ' ago',
            d.last_inspected_layer ? 'layer ' + d.last_inspected_layer : '',
            p.tone !== 'offline' &&
              d.next_check_seconds != null &&
              'next check in ' + duration(Math.max(0, d.next_check_seconds)),
          ]
            .filter(Boolean)
            .join(', ')}
        </span>
      </div>
      {(d.message || (d.reason && d.reason !== 'user_disabled')) && (
        <p class="muted">{d.message || words(d.reason)}</p>
      )}
      <label class="switch">
        <span>
          {d.session_id && d.disabled_until !== 'user_enables_or_restart'
            ? 'Monitor this print'
            : 'Monitor prints'}
        </span>
        <input
          type="checkbox"
          role="switch"
          checked={d.enabled}
          disabled={
            p.tone === 'offline' ||
            !!record.pending ||
            record.waiting?.includes('monitor') ||
            d.suspended ||
            ['blocked', 'unsupported'].includes(d.state)
          }
          onChange={(e) => {
            // The report, not the click, changes the switch.
            e.currentTarget.checked = d.enabled
            send({ action: 'monitor', token: d.session_id, on: !d.enabled })
          }}
        />
      </label>
      {!d.enabled && d.disabled_until ? (
        <p class="muted">
          {d.disabled_until === 'user_enables_or_restart'
            ? 'Stays off until you turn it on or the proxy restarts.'
            : 'Turns on again with the next print or a proxy restart.'}
        </p>
      ) : null}
    </section>
  )
}

/** Show a model probability with its bar. */
function Chance({ name, value }: { name: string; value?: number }) {
  if (value == null) return null
  return (
    <div>
      <dt>{name}</dt>
      <dd class="withLevel">
        <Level percent={value * 100} />
        {reading(value * 100, '%')}
      </dd>
    </div>
  )
}

/** Plate occupancy and the first layer are independent checks. */
function PlateCheck({ p }: { p: Panel }) {
  // The module is optional.
  const c = p.t.platecheck,
    layer = c?.first_layer
  if (!c) return null
  return (
    <section>
      <h3>Plate check</h3>
      <dl class="facts">
        <Fact name={c.homing ? 'After homing' : 'Bed'}>{words(c.state)}</Fact>
        <Fact name="First layer">{layer && words(layer.state)}</Fact>
      </dl>
      {c.reason && <p class="muted">{words(c.reason)}</p>}
      {layer?.reason && <p class="muted">{words(layer.reason)}</p>}
      <details>
        <summary>Plate check scores</summary>
        <dl class="facts">
          <Chance name="Bed clear" value={c.p_clear} />
          <Chance name="Bed occupied" value={c.p_occupied} />
          <Chance name="Image clarity" value={c.p_assessable} />
          <Chance name="Required score" value={c.cutoff} />
          <Chance name="Required clarity" value={c.min_clarity} />
          <Chance name="First layer detached" value={layer?.p_detached} />
          <Chance name="First layer tangled" value={layer?.p_tangled} />
          <Chance name="Nozzle blob" value={layer?.p_nozzle_blob} />
          <Chance name="Incomplete material" value={layer?.p_incomplete} />
          <Chance name="First layer clarity" value={layer?.p_assessable} />
          <Chance name="Required first layer score" value={layer?.cutoff} />
          <Chance name="Required first layer clarity" value={layer?.min_clarity} />
          <Fact name="Pause">{layer?.pause && words(layer.pause)}</Fact>
        </dl>
      </details>
    </section>
  )
}

/** Hardware facts and contributions from every module. */
function Hardware({ p, history }: PanelProps) {
  // Only the live entry has a proxy to link to.
  const { t } = p,
    live = !!history
  return (
    <section>
      <details>
        <summary>Printer details</summary>
        <dl class="facts">
          <Fact name="Nozzle">
            {reading(t.nozzle_diameter, ' mm', 2) + (t.nozzle_type ? ', ' + words(t.nozzle_type) : '')}
          </Fact>
          <Fact name="Speed">{reading(t.speed_percent, '%')}</Fact>
          <Fact name="Heatbreak fan">{reading(t.fans?.heatbreak, '%')}</Fact>
          <Fact name="Wi-Fi signal">{reading(t.wifi_signal_dbm, ' dBm')}</Fact>
          <Fact name="Panda Breath">{t.pandabreath && words(t.pandabreath.link)}</Fact>
          <Fact name="Chamber trend">
            {t.pandabreath?.trend &&
              words(t.pandabreath.trend) +
                (t.pandabreath.rate_c_per_min
                  ? ', ' + reading(t.pandabreath.rate_c_per_min, '° per minute', 1)
                  : '')}
          </Fact>
          <Fact name="Panda Power">{t.pandapwr && words(t.pandapwr.link)}</Fact>
          <Fact name="SD card">{t.sd_card == null ? undefined : t.sd_card ? 'Inserted' : 'Missing'}</Fact>
          <Fact name="External spool sensor">
            {t.ext_spool_filament_detected == null
              ? undefined
              : t.ext_spool_filament_detected
                ? 'Filament detected'
                : 'No filament'}
          </Fact>
          <Fact name="Timelapse">{t.timelapse}</Fact>
          <Fact name="Printer first layer check">{t.first_layer_inspection}</Fact>
          <Fact name="Printer spaghetti detection">{t.spaghetti_detection}</Fact>
          <Fact name="Last report">
            {t.freshness?.last_report_age_seconds == null
              ? undefined
              : duration(t.freshness.last_report_age_seconds) + ' ago'}
          </Fact>
          <Fact name="Camera">
            {t.camera_reason ??
              (t.camera_supported
                ? t.frame_age_seconds == null
                  ? 'Waiting for an image'
                  : 'Image ' + duration(t.frame_age_seconds) + ' ago'
                : 'Not supported')}
          </Fact>
          <Fact name="Serial">{t.serial}</Fact>
        </dl>
        {live && t.camera_supported && (
          <a href={'/camera/' + encodeURIComponent(t.serial) + '/stream'} target="_blank" rel="noopener">
            Open live stream
          </a>
        )}
        {live && <a href="/config">Proxy configuration</a>}
      </details>
      {Object.entries(t.modules ?? {}).map(([name, m]) => {
        // These two modules already have their own readings above.
        const readings = ['pandabreath', 'pandapwr'].includes(name) ? [] : (m.readings ?? [])
        if (!readings.length && !m.panel) return null
        return (
          <div key={name}>
            {readings.map((r) => (
              <p key={r.text}>{r.text}</p>
            ))}
            {m.panel && (
              <>
                <h3>{m.panel.title}</h3>
                {m.panel.rows?.map((r, i) => (
                  <div key={i}>
                    {r.section && r.section !== m.panel?.rows[i - 1]?.section && <h4>{r.section}</h4>}
                    <dl class="facts">
                      <Fact name={r.label}>{r.value}</Fact>
                    </dl>
                    {r.note && <p class="muted">{r.note}</p>}
                  </div>
                ))}
              </>
            )}
          </div>
        )
      })}
    </section>
  )
}

/** Archive facts describe the slice, not the installed hardware. */
function Job({ p }: { p: Panel }) {
  // Past archives stay labeled as the last print.
  const preview = p.t.jobpreview?.job_preview,
    meta = p.t.jobpreview?.job_metadata,
    plate = meta?.plate
  if (!preview?.job_name && !meta) return <p class="muted">No print file available.</p>
  // Weight sets the width of each color.
  const materials = meta?.materials ?? []
  return (
    <>
      <div class="file">
        <Preview p={p} detail />
        <div>
          <strong>{preview?.job_name}</strong>
          <span class="muted">
            {[
              !preview?.current && 'Last print',
              plate?.index && 'Plate ' + plate.index + (plate.name ? ' (' + plate.name + ')' : ''),
              plate?.bed_type && words(plate.bed_type),
            ]
              .filter(Boolean)
              .join(', ')}
          </span>
        </div>
      </div>
      {meta?.warnings?.map((w) => (
        <p key={w.code} class="notice">
          {w.message}
        </p>
      ))}
      <dl class="facts">
        <Fact name="Elapsed">{preview?.current ? elapsed(p) : undefined}</Fact>
        <Fact name="Slicer estimate">{duration(plate?.estimated_seconds)}</Fact>
        <Fact name="First layer estimate">{duration(plate?.first_layer_seconds)}</Fact>
        <Fact name="Layer height">{reading(meta?.process?.layer_height_mm, ' mm', 2)}</Fact>
        <Fact name="Infill">{reading(meta?.process?.infill_percent, '%')}</Fact>
        <Fact name="Supports">{plate?.supports}</Fact>
        <Fact name="Filament">{grams(plate?.weight_g)}</Fact>
      </dl>
      {materials.length > 0 && (
        <div>
          <div class="usage" aria-hidden="true">
            {materials.map((m) => (
              <i key={m.id} style={{ flexGrow: Math.max(m.used_g || 0, 0.1), background: rgb(m.color) }} />
            ))}
          </div>
          <ul class="legend">
            {materials.map((m) => (
              <li key={m.id}>
                <i style={{ background: rgb(m.color) }} />
                {[m.type, grams(m.used_g), reading(m.used_m, ' m', 1)].filter(Boolean).join(', ')}
              </li>
            ))}
          </ul>
        </div>
      )}
      <details>
        <summary>Print file details</summary>
        <dl class="facts">
          {meta?.objects?.map((o) => (
            <Fact key={o.name} name={o.name}>
              {o.count + (o.count === 1 ? ' copy' : ' copies')}
            </Fact>
          ))}
          <Fact name="Title">{meta?.title}</Fact>
          <Fact name="Designer">{meta?.designer}</Fact>
          <Fact name="License">{meta?.license}</Fact>
          <Fact name="File read">{preview?.retrieved_at && when(preview.retrieved_at, p.now)}</Fact>
        </dl>
        {meta?.description && <p class="muted">{meta.description}</p>}
      </details>
    </>
  )
}

/** Request older events only after the operator asks for them. */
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
    <section>
      <h3>Activity</h3>
      {!activity.length && <p class="muted">No activity since the proxy started.</p>}
      {result?.error && <p role="status">{result.error}</p>}
      <ol class="log">
        {(result?.entries ?? activity).map((e) => (
          <li key={e.id} data-severity={e.severity}>
            <time dateTime={e.time} title={new Date(e.time).toLocaleString()}>
              {when(e.time, p.now)}
            </time>
            <span>
              {e.message} <Reference url={e.url} />
            </span>
          </li>
        ))}
      </ol>
      {more && (
        <button type="button" class="act" aria-expanded={expanded} onClick={() => expand(!expanded)}>
          {expanded ? 'Show recent activity' : 'Show all activity'}
        </button>
      )}
    </section>
  )
}

/** Chart each installed sensor over the same recent window. */
function Trends({ p, record }: PanelProps) {
  // Targets apply only to the two heaters.
  const { t } = p
  return (
    <section class="trends">
      <h3>Last 5 minutes</h3>
      {(
        [
          ['Nozzle', t.nozzle_temp, t.nozzle_target],
          ['Bed', t.bed_temp, t.bed_target],
          ['Chamber', t.chamber_temp, undefined],
          ['Power', t.pandapwr?.power_w, undefined],
        ] as const
      ).map(([meter, value, target]) =>
        value == null ? null : (
          <div key={meter}>
            <span>
              <span class="muted">{meter}</span>
              <strong>{reading(value, meter === 'Power' ? ' W' : '°')}</strong>
            </span>
            <span>
              <Trace detail meter={meter} samples={record.samples} target={target} />
            </span>
          </div>
        ),
      )}
    </section>
  )
}

/** Fixed measurements beside a panel that changes with the question. */
export function Detail(props: PanelProps) {
  // The tab returns to Now when another printer opens.
  const { p } = props,
    { t } = p
  const [tab, select] = useState<(typeof tabs)[number]>('Now')
  // Only one detail view exists, but its ids must not collide with the page.
  const id = useId()
  // The word qualifies the signal bars.
  const wifi = signal(t.wifi_signal_dbm)
  return (
    <>
      {p.status !== 'Offline' && (
        <div class="box measures">
          <Readings {...props}>
            {t.wifi_signal_dbm != null && (
              <Cell name="Wi-Fi" scale={<Signal bars={wifi.bars} />}>
                {wifi.text}
              </Cell>
            )}
            {(['part', 'aux', 'chamber'] as const).map(
              (fan) =>
                t.fans?.[fan] != null && (
                  <Cell key={fan} name={words(fan) + ' fan'} scale={<Level percent={t.fans[fan]} />}>
                    {t.fans[fan] ? reading(t.fans[fan], '%') : 'Off'}
                  </Cell>
                ),
            )}
          </Readings>
        </div>
      )}
      <aside class="box side">
        <Issue {...props} />
        <Headline {...props} />
        <div class="tabs" role="tablist" aria-label="Printer details">
          {tabs.map((label, i) => (
            <button
              key={label}
              type="button"
              role="tab"
              id={id + '-' + label}
              aria-controls={id + '-panel'}
              aria-selected={label === tab}
              tabIndex={label === tab ? 0 : -1}
              onClick={() => select(label)}
              onKeyDown={(e) => {
                // Arrow keys wrap; Home and End go to the ends.
                const next = (
                  {
                    ArrowLeft: (i + tabs.length - 1) % tabs.length,
                    ArrowRight: (i + 1) % tabs.length,
                    Home: 0,
                    End: tabs.length - 1,
                  } as Record<string, number>
                )[e.key]
                if (next == null) return
                e.preventDefault()
                select(tabs[next])
                document.getElementById(id + '-' + tabs[next])?.focus()
              }}
            >
              {label}
            </button>
          ))}
        </div>
        <div
          class="tabpanel"
          role="tabpanel"
          id={id + '-panel'}
          aria-labelledby={id + '-' + tab}
          tabIndex={0}
        >
          {tab === 'Now' ? (
            <>
              <Filament p={p} />
              <Gadget {...props} />
              <PlateCheck p={p} />
              <Hardware {...props} />
            </>
          ) : tab === 'Job' ? (
            <Job p={p} />
          ) : (
            <>
              <Trends {...props} />
              <Activity {...props} />
            </>
          )}
        </div>
        <Actions {...props} />
      </aside>
    </>
  )
}
