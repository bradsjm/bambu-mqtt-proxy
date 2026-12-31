import { findings, rgb, spools, type Tile } from './modules'

/** The profile names match the control endpoint. */
export const profiles = ['silent', 'standard', 'sport', 'ludicrous']

/** State associated with just one mounted panel. */
export type Device = {
  /** Reported evidence for this serial. */
  tile: Tile
  /** Continuity with preceding reports. */
  history: Observations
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

/** Session history only. Never fill an unseen section from the slicer. */
export type Observations = {
  /** Color at each observed change, by whole percentage. */
  colors: Record<number, string>
  /** Proxy update loss is independent of the printer link. */
  stale?: boolean
  /** Requires a lower bed measurement on the same job. */
  falling?: boolean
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

/** Record at most one change per whole percent and discard discontinuities. */
export function observe(t: Tile, previous?: Tile, history?: Observations): Observations {
  if (!t.connected || !t.started_at || t.print_state === 'IDLE') return { colors: {} }
  // Only adjacent samples can prove a cooling trend.
  const continuous = previous && !history?.stale && sameJob(previous, t)
  // Clone before recording a newly selected material.
  const colors = continuous ? { ...history?.colors } : {}
  // Missing colors must not extend the previous segment.
  const color = rgb(selected(t)) ?? '#9ca5a8'
  if (t.print_state === 'RUNNING' && t.progress != null && Object.values(colors).at(-1) !== color)
    colors[Math.max(0, Math.min(100, Math.floor(t.progress)))] = color
  return {
    colors,
    falling:
      !!continuous && previous.bed_temp != null && t.bed_temp != null && t.bed_temp < previous.bed_temp,
  }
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

/** Display a measured value without manufacturing a zero. */
export function value(n: number | undefined | null, unit = '') {
  return n == null ? '—' : n + unit
}

/** Round only presentation values; keep full precision for comparisons and charts. */
export function reading(n: number | null | undefined, unit = ' °C', digits = 1) {
  return n == null || !Number.isFinite(n) ? '—' : Number(n.toFixed(digits)) + unit
}

/** Local time with a day offset for overnight estimates. */
export function clock(time: number | string | undefined, now?: number) {
  if (time == null) return '—'
  // Local midnight boundaries can straddle daylight-saving changes.
  const date = new Date(time)
  // Compare calendar dates without timezone offsets.
  const day = (d: Date) => Date.UTC(d.getFullYear(), d.getMonth(), d.getDate()) / 86400000
  // Only finish estimates need a future day.
  const diff = now == null ? 0 : day(date) - day(new Date(now))
  return (diff > 0 ? '+' + diff + 'd ' : '') + date.toTimeString().slice(0, 5)
}

/** Show the two largest units, carrying rounded seconds across minute and day boundaries. */
export function duration(seconds?: number) {
  if (seconds == null || !Number.isFinite(seconds) || seconds < 0) return '—'
  // Preserve short slice estimates without counting down the slicer's prediction.
  const total = Math.round(seconds),
    minutes = Math.floor(total / 60),
    hours = Math.floor(minutes / 60),
    days = Math.floor(hours / 24)
  if (days) return days + (days === 1 ? ' day' : ' days') + (hours % 24 ? ' ' + (hours % 24) + ' hr' : '')
  if (hours) return hours + ' hr' + (minutes % 60 ? ' ' + (minutes % 60) + ' min' : '')
  if (minutes) return minutes + ' min' + (total % 60 ? ' ' + (total % 60) + ' sec' : '')
  return total + ' sec'
}

/** Age belongs with the score. No score implies neither success nor failure. */
export function gadget(d: Tile['detection']) {
  if (!d) return '—'
  if (!d.enabled || d.suspended || d.camera_lost || !d.quality)
    return d.suspended ? 'Suspended' : d.camera_lost ? 'No camera' : d.state
  return (
    d.quality + '/10 · ' + (d.age_seconds != null && d.age_seconds > 120 ? '>2 min' : duration(d.age_seconds))
  )
}

/** Shared phase, readings, context and actions for either viewport. */
export function derivePanel(t: Tile, obs: Observations, now: number) {
  // Motion and attention are independent.
  const state = phase(t)
  // A failed refresh invalidates actions even if the previous link was up.
  const unavailable = obs.stale ? 'Stale' : !t.connected ? 'Offline' : ''
  // Combine printer and module evidence before selecting the leading issue.
  const issues = findings(t)
  if (unavailable)
    issues.splice(issues.filter((issue) => issue.rank === 0).length, 0, {
      rank: 1,
      text:
        unavailable === 'Offline'
          ? 'Printer offline. Check the connection.'
          : 'Updates stopped. Showing the last report.',
    })
  // Keep firmware state visible under a fault.
  const running = ['Printing', 'Changing filament', 'First layer'].includes(state)
  // In preparation a prior job's progress may still be present.
  const preparing = state === 'Job check' || state === 'Preparing'
  // A completed job can retain its measured progress.
  const ended = ['FINISH', 'FAILED'].includes(t.print_state ?? '')
  // Select only one feeder.
  const slot = selected(t)
  // Distinguish a loaded tray from an empty one.
  const material = slot?.loaded ? (slot.material ?? 'Loaded') : slot?.loaded === false ? 'Empty' : '—'
  // When idle no material is being deposited.
  const color = running && !unavailable ? rgb(slot) : undefined
  // State lighting is independent of the filament and never implies recovery.
  const light = unavailable
    ? 'off'
    : issues.some((i) => i.rank <= 3)
      ? 'fault'
      : running
        ? 'working'
        : preparing
          ? 'heating'
          : state === 'Paused'
            ? 'paused'
            : 'off'
  // Keep readings deduplicated by measurement name.
  const readings: Record<string, string> = {}
  // Measurements stay distinct from their set points.
  const nozzle = reading(t.nozzle_temp, ' °C', 0)
  // A missing bed reading is not a cold bed.
  const bed = reading(t.bed_temp, ' °C', 0)
  if (state === 'Printing')
    Object.assign(readings, {
      Filament: material,
      Gadget: gadget(t.detection),
    })
  else if (state === 'Paused') Object.assign(readings, { Filament: material, Bed: bed })
  else Object.assign(readings, { Nozzle: nozzle, Bed: bed })
  // Preserve four positions even on a minimal printer.
  const fallback: Record<string, string> = {
    Chamber: reading(t.chamber_temp, ' °C', 0),
    Power: reading(t.pandapwr?.power_w, ' W', 0),
    Bed: bed,
    Nozzle: nozzle,
    Layer: running ? value(t.layer_num) : '—',
    Remaining: value(slot?.remain, '%'),
  }
  for (const [label, v] of Object.entries(fallback))
    if (v !== '—' && !(label in readings)) readings[label] = v
  // Most recent live estimate only.
  const left = running && !unavailable ? t.remaining_minutes : undefined
  // Never expose commands from stale snapshots.
  const controls = unavailable
    ? []
    : running || preparing || state === 'Paused'
      ? t.controls
      : t.controls.filter((action) => action !== 'stop')
  // An ordinary pause is reversible; resolving a finding opens details first.
  const action =
    issues.some((i) => i.rank <= 3) && !unavailable
      ? 'How to fix'
      : state === 'Paused'
        ? 'Resume'
        : running
          ? 'Pause'
          : 'Details'
  // Ignore old percentages during preparation or idle.
  const progress = running || state === 'Paused' || ended ? t.progress : undefined
  // Missing status does not imply readiness.
  const status = unavailable || state
  // Suspended estimates sort after known ones.
  const eta = left == null ? undefined : now + left * 60000
  // Sentence case preserves firmware names without shouting.
  const stage = t.stage ? t.stage[0].toUpperCase() + t.stage.slice(1).replaceAll('_', ' ') : undefined
  // Full leading context is replaced by a single issue strip when needed.
  const context =
    issues[0]?.text ??
    (state === 'Preparing'
      ? (stage ?? 'Preparing')
      : state === 'Job check'
        ? t.jobpreview?.job_metadata?.plate?.bed_type
        : state === 'Changing filament'
          ? (stage ?? 'Changing filament') + ' · ' + (slot?.label ?? '—')
          : state === 'Paused'
            ? slot?.loaded
              ? slot.label + ' loaded'
              : 'Print paused'
            : ended
              ? (obs.falling ? 'Cooling · ' : '') +
                (t.ended_at
                  ? 'Ended ' + clock(t.ended_at)
                  : t.ended_before
                    ? 'Ended by ' + clock(t.ended_before)
                    : 'End time unknown')
              : state === 'Idle'
                ? 'Loaded filament'
                : state)
  return {
    t,
    now,
    state,
    status,
    context,
    progress,
    issues,
    color,
    light,
    slot,
    controls,
    action,
    eta,
    left,
    running,
    preparing,
    ended,
    readings: Object.entries(readings).slice(0, 4),
    colors: obs.colors,
  }
}

/** The UI consumes only this selector result and local interaction state. */
export type Panel = ReturnType<typeof derivePanel>
