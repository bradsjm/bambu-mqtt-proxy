/** A spool can be selected even while the feeder reports it empty. */
export type Slot = {
  /** Zero-based tray number. */
  id: number
  /** Reported selection. */
  active: boolean
  /** Unknown when the sensor is unavailable. */
  loaded?: boolean | null
  /** Filament family. */
  material?: string
  /** Printer RGBA, without a hash. */
  color?: string
  /** Remaining percentage, when measured. */
  remain?: number
  /** Manufacturer's material designation. */
  sub_brand?: string
  /** Recommended low nozzle temperature. */
  nozzle_temp_min?: number
  /** Recommended high nozzle temperature. */
  nozzle_temp_max?: number
}

/** Shared module contribution, including unknown modules. */
type Display = {
  /** Values supplied already formatted. */
  readings?: { text: string }[]
  /** Conditions independent of printer motion. */
  alerts?: { text: string; severity: string }[]
  /** Module detail rows. */
  panel?: { title: string; rows: { label: string; value: string; section?: string; note?: string }[] }
}

/** Normalized printer evidence shared by the live and recorded entries. */
export type Tile = {
  /** Stable printer identity. */
  serial: string
  /** Configured label. */
  name: string
  /** Hardware family. */
  model: string
  /** MQTT link state. */
  connected: boolean
  /** Reported job state. */
  print_state?: string | null
  /** Firmware operation name. */
  stage?: string
  /** Job identity together with the start time. */
  job_name?: string
  /** ISO timestamp of this run. */
  started_at?: string
  /** Last known end. */
  ended_at?: string
  /** Latest possible end if the link was lost. */
  ended_before?: string
  /** Reported completion reason. */
  outcome?: string
  /** Whole-job percentage. */
  progress?: number
  /** Live estimate, not the slice estimate. */
  remaining_minutes?: number
  /** Layer in progress. */
  layer_num?: number
  /** Sliced layer count. */
  total_layers?: number
  /** Current speed setting. */
  speed_profile?: string
  /** Speed multiplier in percent. */
  speed_percent?: number
  /** Reported lamp state. */
  chamber_light?: string
  /** Nozzle measurement in Celsius. */
  nozzle_temp?: number
  /** Nozzle set point. */
  nozzle_target?: number
  /** Bed measurement in Celsius. */
  bed_temp?: number
  /** Bed set point. */
  bed_target?: number
  /** Primary chamber measurement. */
  chamber_temp?: number
  /** Fan readings in percent. */
  fans?: Partial<Record<'part' | 'aux' | 'chamber' | 'heatbreak', number>>
  /** Installed nozzle size in millimeters. */
  nozzle_diameter?: number
  /** Nozzle material. */
  nozzle_type?: string
  /** Signal strength. */
  wifi_signal_dbm?: number
  /** Storage presence. */
  sd_card?: boolean
  /** External feed sensor. */
  ext_spool_filament_detected?: boolean
  /** Native recording setting. */
  timelapse?: boolean
  /** Native inspection setting. */
  first_layer_inspection?: boolean
  /** Native detection setting. */
  spaghetti_detection?: boolean
  /** Age is diagnostic, not connectivity. */
  freshness?: { last_report_age_seconds: number }
  /** Camera capability, independent of MQTT. */
  camera_supported: boolean
  /** Explanation supplied when capture is unavailable. */
  camera_reason?: string
  /** Time since the last image. */
  frame_age_seconds?: number
  /** Available printer commands. */
  controls: string[]
  /** Merged printer issues with original identifiers. */
  problems?: {
    /** Reported problem severity. */
    severity: string
    /** Full diagnosis from the printer. */
    message: string
    /** Constituent health or print errors. */
    codes: { source: string; code: string; message: string; url?: string }[]
  }[]
  /** Reported material units. */
  ams?: { id: number; temp?: number; humidity?: number; slots: Slot[] }[]
  /** External feed, when present. */
  ext_spool?: Slot
  /** Most recent camera frame identity. */
  frame_seq?: number
  /** Total retained events, including the entries beyond the tile. */
  activity_total?: number
  /** Newest embedded events. */
  activity: { id: number; time: string; severity: string; message: string; url?: string }[]
  /** Module-owned presentation. */
  modules?: Record<string, Display>
  /** Chamber accessory. */
  pandabreath?: { link: string; chamber_c?: number; trend?: string; rate_c_per_min?: number }
  /** Power accessory. */
  pandapwr?: { link: string; power_w?: number }
  /** Gadget state, separate from native settings. */
  detection?: {
    /** Worker availability. */
    state: string
    /** Reason monitoring is unavailable. */
    reason?: string
    /** Latest inspection message. */
    message?: string
    /** Reported monitoring preference. */
    enabled: boolean
    /** Identity for a job-scoped change. */
    session_id?: string
    /** Most recent result and scheduling. */
    quality?: number
    /** Time since the last inspection. */
    age_seconds?: number
    /** Layer evaluated by Gadget. */
    last_inspected_layer?: number
    /** Seconds before the next scheduled check. */
    next_check_seconds?: number
    /** Inspection conditions. */
    pause_state?: string
    /** Whether Gadget flagged the print. */
    warning?: boolean
    /** Worker suspension independent of the printer state. */
    suspended?: boolean
    /** Missing camera coverage. */
    camera_lost?: boolean
    /** Worker mode. */
    using_fallback?: boolean
    /** Whether an inspection is underway. */
    processing?: boolean
    /** Whether checks run at a higher frequency. */
    faster_inspection?: boolean
    /** End of temporary suspension. */
    disabled_until?: string
  }
  /** Last occupancy check and independent layer inspection. */
  platecheck?: {
    /** Latest occupancy evidence. */
    state: string
    /** Explanation for the reported occupancy result. */
    reason?: string
    /** Whether this check follows homing. */
    homing: boolean
    /** Required clearance score. */
    cutoff: number
    /** Required image clarity. */
    min_clarity: number
    /** Occupancy probability. */
    p_occupied?: number
    /** Observed bed clearance score. */
    p_clear?: number
    /** Observed visibility score. */
    p_assessable?: number
    /** Findings apply only to the visible part of the bed. */
    first_layer?: {
      /** First-layer check status. */
      state: string
      /** Explanation for the layer result. */
      reason?: string
      /** Reported pause outcome. */
      pause?: string
      /** Layer-specific threshold. */
      cutoff?: number
      /** Required layer clarity. */
      min_clarity?: number
      /** Visibility of the first layer. */
      p_assessable?: number
      /** Missing material score, for warnings only. */
      p_incomplete?: number
      /** Detached part score. */
      p_detached?: number
      /** Tangle score. */
      p_tangled?: number
      /** Nozzle buildup score. */
      p_nozzle_blob?: number
    }
  }
  /** Slice plan, not evidence of installed hardware. */
  jobpreview?: {
    /** Preview ownership and retrieval state. */
    job_preview: {
      /** Preview retrieval status. */
      status: string
      /** Whether the archive belongs to the current run. */
      current: boolean
      /** Name stored with this preview. */
      job_name: string
      /** Time the archive was read. */
      retrieved_at?: string
      /** Resolved preview source supplied by the entry. */
      image_url?: string
    }
    /** Optional archive contents. */
    job_metadata?: {
      /** Archive attribution. */
      source: string
      /** Model title. */
      title?: string
      /** Model description. */
      description?: string
      /** Designer credit. */
      designer?: string
      /** Archive license. */
      license?: string
      /** Slicer settings. */
      process?: { layer_height_mm: number; infill_percent: number }
      /** Selected plate. */
      plate?: {
        /** Plate number from the slicer. */
        index: number
        /** Plate label. */
        name?: string
        /** Required surface, not a reading from the bed. */
        bed_type?: string
        /** Total sliced duration. */
        estimated_seconds?: number
        /** Sliced duration for the first layer. */
        first_layer_seconds?: number
        /** Planned weight in grams. */
        weight_g?: number
        /** Whether the slice includes supports. */
        supports?: boolean
      }
      /** Planned material quantities. */
      materials?: { id: string; type: string; color: string; used_g: number; used_m: number }[]
      /** Printed parts. */
      objects?: { name: string; count: number }[]
      /** Slicer warnings. */
      warnings?: { code: string; message: string }[]
    }
  }
}

/** Validate the wire color before using it in CSS. */
export function rgb(slot?: Pick<Slot, 'loaded' | 'color'>) {
  return slot?.loaded && slot.color && /^[a-f0-9]{8}$/i.test(slot.color)
    ? '#' + slot.color.slice(0, 6).toUpperCase()
    : undefined
}

/** Match AMS health codes by both unit and slot, not by color. */
export function spools(t: Tile) {
  // Retain every constituent code for the inspector.
  const faults = new Set(
    t.problems?.flatMap((p) =>
      p.codes.flatMap((c) => {
        // The device encodes the unit in hex and the slot in the next field.
        const match = c.source === 'health' && /^07([0-9A-F]{2})-2([0-3])00-/.exec(c.code)
        return match ? [parseInt(match[1], 16) + ':' + match[2]] : []
      }),
    ),
  )
  // Preserve unit identity even when only one unit is present.
  const slots = (t.ams ?? []).flatMap((unit) =>
    [0, 1, 2, 3].map((id) => ({
      ...unit.slots.find((slot) => slot.id === id),
      id,
      unit,
      label: 'AMS ' + (unit.id + 1) + ' · Slot ' + (id + 1),
      fault: faults.has(unit.id + ':' + id),
    })),
  )
  return t.ext_spool
    ? [...slots, { ...t.ext_spool, unit: undefined, label: 'External spool', fault: false }]
    : slots
}

/** Combine alerts once, without inferring that motion has stopped. */
export function findings(t: Tile) {
  // Lower priority numbers sort first.
  const issues = Object.entries(t.modules ?? {}).flatMap(([name, m]) =>
    (m.alerts ?? []).map((a) => ({
      text: a.text,
      rank: name === 'safety' ? 0 : a.severity === 'error' ? 2 : a.severity === 'warning' ? 4 : 6,
    })),
  )
  for (const p of t.problems ?? [])
    issues.push({ text: p.message, rank: p.severity === 'info' ? 6 : p.severity === 'warning' ? 4 : 2 })
  // Keep Gadget intervention and loss of coverage separate.
  const d = t.detection
  // Attention can describe the same pause rather than a second finding.
  const intervention = d?.pause_state === 'pending' || d?.pause_state === 'unconfirmed'
  if (intervention)
    issues.push({ text: 'Gadget pause: ' + d.pause_state + (d.message ? ' · ' + d.message : ''), rank: 3 })
  else if (d?.pause_state === 'confirmed' && ['PAUSE', 'PAUSED'].includes(t.print_state ?? ''))
    issues.push({ text: d.message || 'Gadget requested a pause. Inspect the print.', rank: 4 })
  else if ((d?.warning || d?.state === 'attention') && d.enabled && d.state !== 'disabled')
    issues.push({ text: d.message || 'Gadget flagged the print. Check the camera.', rank: 4 })
  if (
    d &&
    (d.suspended || (d.enabled && (d.camera_lost || d.state === 'degraded'))) &&
    ['RUNNING', 'PREPARE', 'SLICING'].includes(t.print_state ?? '')
  )
    issues.push({
      text:
        d.message ||
        d.reason?.replaceAll('_', ' ') ||
        (d.camera_lost
          ? 'Gadget cannot inspect this print. Check the camera.'
          : 'Gadget cannot inspect this print.'),
      rank: 5,
    })
  if (t.outcome === 'failed' && t.print_state === 'FAILED')
    issues.push({ text: 'Print failed. Inspect the bed.', rank: 2 })
  return issues
    .sort((a, b) => a.rank - b.rank)
    .filter((a, i, all) => all.findIndex((b) => b.text === a.text) === i)
}

/** Age belongs with the score. No score implies neither success nor failure. */
export function gadget(d: Tile['detection']) {
  if (!d) return '—'
  if (!d.enabled || d.suspended || d.camera_lost || !d.quality)
    return d.suspended ? 'Suspended' : d.camera_lost ? 'No camera' : d.state
  return (
    d.quality +
    '/10 · ' +
    (d.age_seconds == null ? '—' : d.age_seconds > 120 ? '>2m' : Math.round(d.age_seconds) + 's')
  )
}
