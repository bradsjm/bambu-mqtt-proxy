import { clock, day, duration, reading, when, words } from './format'
import { findings, spools, type Tile } from './modules'

/** The profile names match the control endpoint. */
export const profiles = ['silent', 'standard', 'sport', 'ludicrous']

/** State associated with just one mounted panel. */
export type Device = {
  /** Reported evidence for this serial. */
  tile: Tile
  /** Updates from the proxy stopped, independently of the printer link. */
  stale?: boolean
  /** Last five minutes of measurements, independent of job identity. */
  samples?: import('./trends').Sample[]
  /** Only the simulator provides a static image. */
  image?: string
  /** Commands awaiting a reported effect. */
  waiting?: string[]
  /** Request awaiting its response. */
  pending?: Command
  /** Latest pending or unsuccessful outcome. */
  feedback?: string
}
/** Requests carry object identity to reject late effects. */
export type Command = { action: string; profile?: string; token?: string; on?: boolean }
/** Both entries share the same printer evidence and interaction model. */
export type Snapshot = {
  /** Time of the latest accepted status. */
  now: number
  /** Devices indexed by real serial. */
  records: Record<string, Device>
  /** Distinguish initial loading from an empty fleet. */
  condition?: string
  /** The latest status failure, independent of camera health. */
  error?: string
}

/** A usable identity needs a start time, not just a filename. */
export function sameJob(a: Tile, b: Tile) {
  return (
    a.connected &&
    b.connected &&
    a.serial === b.serial &&
    !!a.started_at &&
    a.started_at === b.started_at &&
    a.job_name === b.job_name &&
    (b.progress ?? 0) >= (a.progress ?? 0)
  )
}

/** Reject ambiguous feed evidence. */
function selected(t: Tile) {
  // The external spool can also be active.
  const active = spools(t).filter((s) => s.active)
  return active.length === 1 ? active[0] : undefined
}

/** Prioritize observed state over retained layer numbers and estimates. */
function phase(t: Tile) {
  switch (t.print_state) {
    case 'IDLE':
      return 'Idle'
    case 'FINISH':
    case 'FAILED':
      return t.outcome === 'finished'
        ? 'Finished'
        : t.outcome === 'cancelled'
          ? 'Canceled'
          : t.outcome === 'failed'
            ? 'Failed'
            : 'Ended'
    case 'PAUSE':
    case 'PAUSED':
      return 'Paused'
    case 'RUNNING':
      if (t.layer_num !== 0) {
        if (['changing_filament', 'filament_loading', 'filament_unloading'].includes(t.stage ?? ''))
          return 'Changing filament'
        return t.layer_num === 1 ? 'First layer' : 'Printing'
      }
    // Layer zero is preparation even when firmware reports RUNNING.
    case 'PREPARE':
    case 'SLICING':
      return !t.stage && t.jobpreview?.job_preview.current && t.jobpreview.job_metadata?.plate
        ? 'Job check'
        : 'Preparing'
    default:
      return t.print_state ? 'Unknown' : 'Waiting'
  }
}

/** A Gadget score with its band, or only the words that explain a missing score. */
export type Assessment = {
  /** Short label for a reading. */
  text: string
  /** Color band of the score. */
  band?: 'good' | 'fair' | 'poor'
  /** Whole number from 1 to 10. */
  score?: number
  /** The score no longer describes the current print. */
  old?: boolean
}

/** Gadget's result, or the reason that there is none. */
export function gadget(d: NonNullable<Tile['detection']>): Assessment {
  // A suspended account outranks the reported worker state.
  const text = !d.enabled
    ? 'Off'
    : d.suspended
      ? 'Suspended'
      : d.camera_lost
        ? 'No view'
        : d.quality == null
          ? ({ idle: 'On', monitoring: 'Starting', degraded: 'Retrying' }[d.state] ?? words(d.state))
          : ''
  if (text || d.quality == null) return { text }
  // The bands color the score. They never raise an alert.
  const band = d.quality <= 3 ? 'poor' : d.quality <= 5 ? 'fair' : 'good'
  return {
    text: words(band),
    band,
    score: Math.round(d.quality),
    // While Gadget monitors, a result older than two minutes is history.
    old: (d.age_seconds ?? 0) > 120 && ['monitoring', 'attention'].includes(d.state),
  }
}

/** Shared state, timing and available actions for every view. */
export function derivePanel(t: Tile, stale: boolean | undefined, now: number) {
  // Motion and attention are independent.
  const state = phase(t)
  // A failed refresh invalidates actions even if the previous link was up.
  const unavailable = stale ? 'Stale' : !t.connected ? 'Offline' : ''
  // Combine printer and module evidence before selecting the leading issue.
  const issues = findings(t)
  // Keep firmware state visible under a fault.
  const running = ['Printing', 'Changing filament', 'First layer'].includes(state)
  // In preparation a prior job's progress may still be present.
  const preparing = state === 'Job check' || state === 'Preparing'
  // A completed job can retain its measured progress.
  const ended = ['FINISH', 'FAILED'].includes(t.print_state ?? '')
  // An over-temperature stop (rank 0) leaves no time to promise, even on a paused print.
  const tripped = issues[0]?.rank === 0
  // Zero minutes in preparation is left over from the previous job.
  const left =
    !unavailable && !tripped && (running || (preparing && t.remaining_minutes))
      ? t.remaining_minutes
      : undefined
  // Never expose commands from stale snapshots.
  const controls = unavailable
    ? []
    : running || preparing || state === 'Paused'
      ? t.controls
      : t.controls.filter((action) => action !== 'stop')
  return {
    t,
    now,
    state,
    // Connectivity outranks the last reported state.
    status: unavailable || state,
    // Name the current operation while the printer prepares.
    label: stale
      ? 'Not updating'
      : unavailable || (preparing ? (t.stage ? words(t.stage) : 'Preparing') : state),
    // State colors are independent of the filament and never imply recovery.
    tone: unavailable
      ? 'offline'
      : running
        ? 'printing'
        : preparing
          ? 'preparing'
          : state === 'Paused'
            ? 'paused'
            : ended
              ? 'ended'
              : 'idle',
    // Ignore old percentages during preparation or idle.
    progress: running || state === 'Paused' || ended ? t.progress : undefined,
    issues,
    slot: selected(t),
    controls,
    left,
    // Paused prints keep their estimate without a finish time.
    remaining:
      tripped || t.remaining_minutes == null
        ? undefined
        : t.remaining_minutes < 1
          ? '<1m'
          : duration(t.remaining_minutes * 60),
    // Suspended estimates sort after known ones.
    eta: left == null ? undefined : now + left * 60000,
    running,
    preparing,
    ended,
  }
}

/** The UI consumes only this selector result and local interaction state. */
export type Panel = ReturnType<typeof derivePanel>

/** Build a time label such as "Done tomorrow at", so the time itself stays short. */
function timeLabel(event: string, time: number | string, now: number) {
  return [event, day(time, now), 'at'].filter(Boolean).join(' ')
}

/** Say what matters now, then the detail that qualifies it. */
export function headline(p: Panel): [string, string] {
  // Prefer the reported end over the latest possible end.
  const { t, now, eta } = p
  if (p.status === 'Stale') return ['Not updating', 'Showing the last report']
  if (p.status === 'Offline') return ['No connection', 'Check power and Wi-Fi']
  if (eta != null) return [p.remaining + ' left', timeLabel('Done', eta, now) + ' ' + clock(eta)]
  if (p.state === 'Paused')
    return p.remaining
      ? [p.remaining + ' left', 'After you resume']
      : ['Paused', 'No time estimate']
  if (p.ended)
    return t.ended_at
      ? [p.state + ' ' + when(t.ended_at, now), t.started_at ? 'Took ' + elapsed(p) : '']
      : [p.state, t.ended_before ? 'Before ' + when(t.ended_before, now) : 'End time unknown']
  if (p.running) return ['Printing', 'No time estimate']
  if (p.preparing) {
    // The sliced surface is a requirement, not a sensor reading.
    const plate = t.jobpreview?.job_preview.current && t.jobpreview.job_metadata?.plate?.bed_type
    return ['Preparing', plate ? 'Requires ' + words(plate) : 'No time estimate']
  }
  return p.state === 'Idle'
    ? ['No print', t.nozzle_diameter == null ? '' : reading(t.nozzle_diameter, ' mm', 2) + ' nozzle']
    : ['Waiting for status', 'No print state reported']
}

/** Time from the known start to the known end, or to now. */
export function elapsed(p: Panel) {
  // An unknown end does not justify an advancing timer.
  const end = p.t.ended_at ? Date.parse(p.t.ended_at) : p.ended ? undefined : p.now
  return p.t.started_at && end != null ? duration((end - Date.parse(p.t.started_at)) / 1000) : '—'
}

/** Labeled times that stay readable across a room. */
export function times(p: Panel): [string, string][] {
  // The label carries a day other than today so the time stays large.
  const { t, now, eta } = p
  if (eta != null)
    return [
      [timeLabel('Done', eta, now), clock(eta)],
      ['Time left', p.remaining!],
    ]
  // The age is absent until the printer sends its first report.
  if (p.tone === 'offline' && t.freshness?.last_report_age_seconds != null)
    return [['Last report', duration(t.freshness.last_report_age_seconds) + ' ago']]
  if (p.state === 'Paused' && p.remaining) return [['Time left', p.remaining]]
  if (p.ended && t.ended_at)
    return [
      [timeLabel(p.state, t.ended_at, now), clock(t.ended_at)],
      ...(t.started_at ? ([['Took', elapsed(p)]] as [string, string][]) : []),
    ]
  return [['Status', headline(p)[0]]]
}

/** A finding that needs the operator, not routine information. */
export function attention(p: Panel) {
  return p.issues.some((i) => i.rank < 6)
}

/** Replace a row of counters with the next thing the operator must know. */
export function summary(panels: Panel[]) {
  // Offline printers have their own state and filter.
  const waiting = panels.filter(attention).map((p) => p.t.name)
  // The earliest finish answers when to come back.
  const next = panels
    .filter((p) => p.eta != null)
    .sort((a, b) => a.eta! - b.eta!)
    .at(0)
  return (
    (waiting.length
      ? new Intl.ListFormat('en').format(waiting) + (waiting.length > 1 ? ' need' : ' needs') + ' attention. '
      : '') +
    (next
      ? timeLabel(next.t.name + ' finishes' + (panels.length > 1 ? ' next,' : ''), next.eta!, next.now) +
        ' ' +
        clock(next.eta) +
        '.'
      : panels.some((p) => p.running || p.preparing)
        ? 'No finish estimate yet.'
        : 'Nothing printing.')
  )
}
