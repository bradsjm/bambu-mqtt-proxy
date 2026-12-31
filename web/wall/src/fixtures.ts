import type { Tile } from './modules'
import { observe, profiles, type Device, type Command, type Snapshot } from './panel'

/** Fixture clock advances only with the operator's chosen sample. */
export const steps = [
  'Idle',
  'Job check',
  'Heating',
  'First layer',
  'Printing',
  'Filament change',
  'Filament out',
  'Reloaded',
  'Resumed',
  'Cooling',
  'Print removed',
]
/** Extra samples test failure paths separately from the normal lifecycle. */
export const conditions = [
  'Normal',
  'Lost updates',
  'Thermal trip',
  'Camera unavailable',
  'Unconfirmed command',
  'Rejected command',
  'New job',
  'Atlas disconnected',
  'Atlas removed',
  'No printers',
  'Waiting for status',
]
/** Files are embedded at build time, never retrieved by URL. */
declare const fixtureImages: Record<string, string>
/** Only the fixture entry looks up bundled frame data. */
function frame(key: string) {
  return typeof fixtureImages === 'undefined' ? key : fixtureImages[key]
}

/** Fixed local timestamps also make browser assertions independent of timezone. */
function time(minutes: number) {
  return new Date(2026, 5, 12, 12, minutes).toISOString()
}

/** Produce the same evidence as a status update, not a presentation phase. */
function atlas(i: number): Tile {
  // Temperatures and power sampled at each event.
  const [nozzle_temp, bed_temp, chamber_temp, power_w] = [
    [24, 23, 24, 7],
    [34, 25, 24, 32],
    [142, 60, 27, 238],
    [220, 60, 30, 124],
    [220, 60, 34, 96],
    [225, 60, 35, 118],
    [205, 60, 35, 58],
    [220, 60, 35, 103],
    [220, 60, 36, 92],
    [82, 52, 34, 21],
    [29, 31, 27, 8],
  ][i]
  // The final sample is an operator simulation, not a collection sensor.
  const idle = i === 0 || i === 10
  // Reload does not imply resumption.
  const paused = i === 6 || i === 7
  // Only the ended report has an actual finish time.
  const ended = i === 9
  // The physical slot changes at exactly 60 percent.
  const progress = [0, 0, 0, 0, 44, 60, 71, 71, 83, 100, 0][i]
  // Archive and live materials are separate observations.
  const colors = ['069E87FF', 'EDAB16FF', 'DDD9CDFF', '33383AFF']
  // The recorded object is absent before the first job.
  const job = 'Ribbed vase'
  return {
    serial: 'SIM-ATLAS',
    name: 'Atlas',
    model: 'P1S',
    connected: true,
    camera_supported: true,
    frame_age_seconds: 1,
    print_state: idle ? 'IDLE' : ended ? 'FINISH' : paused ? 'PAUSE' : i < 3 ? 'PREPARE' : 'RUNNING',
    stage: i === 2 ? 'heating_hotend' : i === 5 ? 'changing_filament' : undefined,
    job_name: idle ? undefined : job,
    started_at: idle ? undefined : time(20),
    outcome: ended ? 'finished' : undefined,
    ended_at: ended ? time(145) : undefined,
    progress: idle ? undefined : progress,
    layer_num: idle ? undefined : Math.max(i === 3 ? 1 : 0, progress * 2),
    total_layers: idle ? undefined : 200,
    remaining_minutes: idle || ended ? undefined : [0, 125, 122, 117, 73, 51, 37, 34, 21][i],
    nozzle_temp,
    bed_temp,
    chamber_temp,
    nozzle_target: idle || ended ? 0 : 220,
    bed_target: idle || ended ? 0 : 60,
    fans: { part: idle ? 0 : 70, aux: idle ? 0 : 45, chamber: 20, heatbreak: nozzle_temp > 50 ? 100 : 0 },
    nozzle_diameter: 0.4,
    nozzle_type: 'Hardened steel',
    wifi_signal_dbm: -48,
    sd_card: true,
    ext_spool_filament_detected: false,
    timelapse: true,
    first_layer_inspection: false,
    spaghetti_detection: false,
    freshness: { last_report_age_seconds: 1 },
    chamber_light: 'on',
    speed_profile: 'standard',
    speed_percent: 100,
    controls:
      idle || ended
        ? ['light']
        : ['light', 'stop', ...(i >= 3 ? [paused ? 'resume' : 'pause', 'speed'] : [])],
    ams: [
      {
        id: 0,
        temp: 26,
        humidity: 18,
        slots: colors.map((color, id) => ({
          id,
          color,
          material: 'PLA',
          sub_brand: 'Bambu PLA',
          nozzle_temp_min: 190,
          nozzle_temp_max: 230,
          active: !idle && id === (i < 5 ? 0 : 1),
          loaded: id !== 3 && !(id === 1 && i === 6),
          remain: id === 1 && i === 6 ? 0 : [54, i >= 7 ? 96 : 12, 37, 0][id],
        })),
      },
      {
        id: 1,
        humidity: 21,
        temp: 24.26,
        slots: ['E47B4AFF', 'FCE3B8FF', '4362C1FF', 'BF91D3FF'].map((color, id) => ({
          id,
          color,
          active: false,
          material: id === 2 ? 'PETG' : 'PLA',
          loaded: true,
          remain: [28, 79, undefined, 61][id],
        })),
      },
    ],
    problems:
      i === 6
        ? [
            {
              severity: 'error',
              message: 'AMS 1, slot 2 ran out. Load filament.',
              codes: [
                {
                  source: 'health',
                  code: '0700-2100-0002-0001',
                  message: 'Filament ran out. Check the feed path before resuming.',
                },
              ],
            },
          ]
        : [],
    pandapwr: { link: 'connected', power_w },
    pandabreath: {
      link: 'connected',
      chamber_c: chamber_temp,
      trend: ended ? 'cooling' : !idle && i < 4 ? 'warming' : 'steady',
      rate_c_per_min: ended ? -0.6 : !idle && i < 4 ? 0.4 : 0,
    },
    detection: {
      state: idle || ended ? 'idle' : i < 4 ? 'starting' : paused ? 'paused' : 'monitoring',
      enabled: true,
      session_id: idle || ended ? '' : 'vase-1',
      quality: i >= 4 && !idle ? 9 : undefined,
      age_seconds: i >= 4 && !idle ? 8 : undefined,
      last_inspected_layer: i >= 4 && !idle ? progress * 2 - 1 : undefined,
      next_check_seconds: idle || paused || ended ? undefined : 22,
      pause_state: 'none',
    },
    platecheck: idle
      ? undefined
      : {
          state: i === 1 ? 'checking' : 'clear',
          homing: i >= 2,
          cutoff: 0.9,
          min_clarity: 0.8,
          p_clear: i >= 2 ? 0.98 : undefined,
          p_assessable: i >= 2 ? 0.96 : undefined,
          first_layer: {
            state: i <= 3 ? 'idle' : 'clear',
            p_assessable: i > 3 ? 0.94 : undefined,
            p_detached: i > 3 ? 0.02 : undefined,
            p_incomplete: i > 3 ? 0.05 : undefined,
            p_nozzle_blob: i > 3 ? 0.01 : undefined,
            p_tangled: i > 3 ? 0.03 : undefined,
          },
        },
    jobpreview:
      i === 0
        ? undefined
        : {
            job_preview: {
              current: !idle,
              status: 'ready',
              job_name: job,
              retrieved_at: time(20),
              image_url: frame('render'),
            },
            job_metadata: {
              source: '3MF',
              title: job,
              designer: 'Studio sample',
              description: 'Two-color spiral vase',
              license: 'Sample only',
              plate: {
                index: 1,
                name: 'Vase',
                bed_type: 'Textured PEI',
                estimated_seconds: 7500,
                first_layer_seconds: 184,
                weight_g: 86,
                supports: false,
              },
              materials: colors.slice(0, 2).map((color, j) => ({
                id: String(j + 1),
                color,
                type: 'PLA',
                used_g: j ? 32 : 54,
                used_m: j ? 10.7 : 18.1,
              })),
              objects: [{ name: job, count: 1 }],
              process: { layer_height_mm: 0.2, infill_percent: 15 },
              warnings: [],
            },
          },
    activity: [
      { id: 1, time: time(20), severity: 'info', message: 'Job received.' },
      { id: 2, time: time(28), severity: 'info', message: 'First layer started.' },
      { id: 3, time: time(94), severity: 'info', message: 'Changed to AMS 1, slot 2.' },
      { id: 4, time: time(108), severity: 'error', message: 'Filament ran out. Print paused.' },
      { id: 5, time: time(111), severity: 'info', message: 'AMS 1, slot 2 loaded.' },
      { id: 6, time: time(124), severity: 'info', message: 'Print resumed.' },
      { id: 7, time: time(145), severity: 'info', message: 'Print finished.' },
    ]
      .slice(0, [0, 1, 1, 2, 2, 3, 4, 5, 6, 7, 7][i])
      .reverse(),
  }
}

/** Only the simulator has a playback position and a sample condition. */
export type Fleet = Snapshot & { step: number; condition: string }

/** A camera outage outlasts pauses, resumes and monitoring preference changes. */
function applyOutage(tile: Tile) {
  if (tile.camera_reason && tile.detection?.enabled && tile.detection.session_id)
    tile.detection = {
      ...tile.detection,
      state: 'degraded',
      camera_lost: true,
      age_seconds: tile.detection.quality ? 130 : undefined,
      next_check_seconds: undefined,
    }
}

/** Replay actual prior samples on seeks, including the first color observation. */
export function sample(step = 4, condition = 'Normal'): Fleet {
  // The times are fixed so overnight and stale values can be tested.
  const now = Date.parse(time([16, 20, 23, 28, 72, 94, 108, 111, 124, 145, 158][step]))
  // Independently simulated peers stay available while Atlas advances.
  const records: Record<string, Device> = {}
  if (['Waiting for status', 'No printers'].includes(condition)) return { records, step, condition, now }
  // The preview can be entered midway through a sample.
  let tile = atlas(0)
  // Consecutive observations establish history when seeking forward.
  let history = observe(tile)
  for (let i = 1; i <= step; i++) {
    // Process every change, not just the destination.
    const next = atlas(i)
    history = observe(next, tile, history)
    tile = next
  }
  // Camera frames are independent of control or status connectivity.
  let image = [
    'empty',
    'empty',
    'empty',
    'base',
    'teal',
    'change',
    'gold',
    'gold',
    'resume',
    'full',
    'empty',
  ][step]
  if (condition === 'Lost updates') history = { stale: true, colors: {} }
  if (condition === 'Thermal trip') {
    tile.bed_temp = 117
    history.falling = false
    tile.modules = {
      safety: {
        alerts: [
          {
            severity: 'error',
            text: 'Bed reached 117 °C (limit 110 °C). Fleet stop sent. Plug did not respond. Check the printer now.',
          },
        ],
      },
    }
  }
  if (condition === 'Camera unavailable') {
    image = ''
    tile.frame_age_seconds = undefined
    tile.camera_reason = 'Camera disconnected. Retrying.'
    applyOutage(tile)
  }
  if (condition === 'Atlas disconnected') {
    tile.connected = false
    tile.frame_age_seconds = 80
    history = observe(tile)
  }
  if (condition === 'New job') {
    tile = { ...atlas(3), started_at: time(159) }
    tile.detection = { ...tile.detection!, session_id: 'vase-2' }
    history = observe(tile)
    image = 'base'
  }
  if (condition !== 'Atlas removed') records[tile.serial] = { tile, history, image: image && frame(image) }
  // A minimal printer lacks power, checks and an AMS.
  const pico: Tile = {
    serial: 'SIM-PICO',
    name: 'Pico',
    model: 'A1',
    connected: true,
    print_state: 'IDLE',
    camera_supported: true,
    nozzle_temp: 27,
    bed_temp: 24,
    nozzle_diameter: 0.4,
    chamber_light: 'off',
    controls: ['light'],
    activity: [],
    ext_spool: { id: 0, active: true, loaded: true, material: 'PETG', color: '244BD5FF' },
  }
  records[pico.serial] = { tile: pico, history: observe(pico), image: frame('empty') }
  // A late join has no observed material history.
  const nova: Tile = {
    ...pico,
    name: 'Nova',
    serial: 'SIM-NOVA',
    model: 'X1C',
    print_state: 'RUNNING',
    job_name: 'Pleated lamp shade · large',
    started_at: time(-90),
    layer_num: 340,
    total_layers: 400,
    progress: 85,
    remaining_minutes: 1530,
    nozzle_temp: 220,
    bed_temp: 55,
    chamber_temp: 32,
    controls: ['pause', 'speed', 'light', 'stop'],
    speed_profile: 'ludicrous',
    speed_percent: 166,
    chamber_light: 'on',
    ext_spool: undefined,
    ams: [
      {
        id: 0,
        humidity: 20,
        temp: 23.76,
        slots: ['15181AFF', '9371CDFF', 'EFDA75FF', 'FEFEFEFF'].map((color, id) => ({
          id,
          color,
          active: id === 1,
          material: 'PLA',
          loaded: true,
          remain: [68, 31, 9, 92][id],
        })),
      },
    ],
    modules: { drybox: { readings: [{ text: 'Dry box · 28% humidity' }] } },
  }
  records[nova.serial] = { tile: nova, history: observe(nova), image: frame('lamp') }
  // The last frame is deliberately retained and labeled.
  const echo: Tile = {
    ...pico,
    serial: 'SIM-ECHO',
    name: 'Echo',
    model: 'P1P',
    connected: false,
    frame_age_seconds: 86,
    controls: [],
    nozzle_temp: 180,
    bed_temp: 45,
  }
  records[echo.serial] = { tile: echo, history: observe(echo), image: frame('blue') }
  // Seed a deterministic five-minute window ending at the recorded readings.
  const end = condition === 'New job' ? Date.parse(time(160)) : now
  for (const r of Object.values(records)) {
    if (!r.tile.connected || r.history.stale) continue
    r.samples = windowSamples(r.tile, end)
  }
  return { records, step, condition, now: end }
}

/** Seed small variations ending at the exact recorded values. */
function windowSamples(t: Tile, end: number) {
  // Only Atlas heats up and cools down; other printers remain independent.
  const heating = t.stage === 'heating_hotend',
    cooling = t.print_state === 'FINISH'
  return Array.from({ length: 300 }, (_, i) => {
    // End with the exact current report.
    const n = 299 - i,
      elapsed = n / 299,
      wave = Math.sin(elapsed * 6 * Math.PI)
    return {
      second: end / 1000 - n,
      Nozzle:
        t.nozzle_temp == null
          ? undefined
          : t.nozzle_temp + wave * 0.6 + elapsed * (heating ? -108 : cooling ? 110 : 0),
      Bed:
        t.bed_temp == null
          ? undefined
          : t.bed_temp + wave * 0.3 + elapsed * (heating ? -35 : cooling ? 8 : 0),
      Chamber:
        t.chamber_temp == null
          ? undefined
          : t.chamber_temp - (n * (t.pandabreath?.rate_c_per_min ?? 0)) / 60 + wave * 0.2,
      Power:
        t.pandapwr?.power_w == null
          ? undefined
          : t.pandapwr.power_w +
            elapsed * (heating ? -180 : cooling ? 65 : 0) +
            Math.min(t.pandapwr.power_w, 24) * wave,
    }
  })
}

/** Simulate dispatch separately from a subsequent report. No transport exists here. */
export function command(f: Fleet, serial: string, request: Command, reply = false): Fleet {
  // Replies refer to one exact dispatch, not just a matching action name.
  const record = f.records[serial]
  if (
    !record ||
    record.history.stale ||
    !record.tile.connected ||
    (reply ? record.pending !== request : record.pending && request.action !== 'stop')
  )
    return f
  // Apply effects only to a copy of the selected printer.
  const t = { ...record.tile }
  // Job-scoped Gadget controls use their own session identity.
  const { action, profile, token } = request
  if (action === 'monitor') {
    if (
      !t.detection ||
      token !== t.detection.session_id ||
      t.detection.suspended ||
      ['blocked', 'unsupported'].includes(t.detection.state)
    )
      return f
  } else if (!t.controls.includes(action)) return f
  if (action === 'resume' && t.problems?.some((p) => p.severity === 'error')) return f
  // Unconfirmed dispatches have no observed effect.
  const uncertain = f.condition === 'Unconfirmed command'
  // An explicit rejection is not an uncertain result.
  const rejected = f.condition === 'Rejected command'
  // Keep the current frame unless the recorded sample advances.
  let image = record.image
  // Resume from the scripted reload advances to the observed running sample.
  let step = f.step
  if (reply && !uncertain && !rejected) {
    if (action === 'pause' || action === 'resume') {
      t.print_state = action === 'pause' ? 'PAUSE' : 'RUNNING'
      t.controls = t.controls.map((c) => (c === action ? (action === 'pause' ? 'resume' : 'pause') : c))
      if (action === 'resume' && serial === 'SIM-ATLAS' && step === 7 && f.condition !== 'New job') {
        step = 8
        // Preserve independent settings and camera conditions when the print advances.
        const next = atlas(8)
        Object.assign(t, next, {
          chamber_light: t.chamber_light,
          speed_profile: t.speed_profile,
          speed_percent: t.speed_percent,
          detection: t.detection?.enabled && !t.camera_reason ? next.detection : t.detection,
          frame_age_seconds: t.frame_age_seconds,
        })
        if (image) image = frame('resume')
      }
    }
    if (action === 'light') t.chamber_light = t.chamber_light === 'on' ? 'off' : 'on'
    if (action === 'speed' && profile) {
      t.speed_profile = profile
      t.speed_percent = [50, 100, 124, 166][profiles.indexOf(profile)]
    }
    if (action === 'stop') {
      t.detection = t.detection ? { state: 'idle', enabled: true, session_id: '' } : undefined
      t.print_state = 'FAILED'
      t.outcome = 'cancelled'
      t.ended_at = new Date(f.now).toISOString()
      t.controls = ['light']
      t.stage = undefined
    }
    if (action === 'monitor' && t.detection)
      t.detection = {
        enabled: !t.detection.enabled,
        session_id: token,
        state: t.detection.enabled ? 'disabled' : t.detection.session_id ? 'starting' : 'idle',
      }
    applyOutage(t)
  }
  // Keep uncertain and rejected commands visible until the next interaction.
  const label =
    (
      { light: 'light change', speed: 'speed change', monitor: 'monitoring change' } as Record<string, string>
    )[action] ?? action
  // Explain which request failed without reporting a change to the printer.
  const feedback = !reply
    ? 'Sending ' + label + '…'
    : uncertain
      ? 'No confirmation for ' + label + '. Check the printer.'
      : rejected
        ? 'Printer busy. Retry ' + label + '.'
        : undefined
  // A scripted resume advances the sample clock and the recorded readings together.
  const now = step === f.step ? f.now : Date.parse(time(124))
  // Replace only the targeted record.
  const updated = {
    ...record,
    samples: step === f.step ? record.samples : windowSamples(t, now),
    tile: t,
    image,
    pending: reply ? undefined : request,
    feedback,
    history: observe(t, record.tile, record.history),
  }
  return {
    ...f,
    step,
    now,
    records: { ...f.records, [serial]: updated },
  }
}
