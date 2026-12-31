import type { Tile } from './modules'
import { observe, type Snapshot } from './panel'
import { measure } from './trends'

/** Keep the reported cause without a redundant JavaScript exception prefix. */
export function cause(e: unknown) {
  return (e instanceof Error && e.message ? e.message : String(e)).replace(/\.$/, '')
}

/** Parse trusted proxy JSON, mapping nullable printer fields to absent observations. */
async function readJSON(path: string, signal: AbortSignal) {
  // Use a fresh deadline for each request, including the response body.
  const res = await fetch(path, {
    cache: 'no-store',
    signal: AbortSignal.any([signal, AbortSignal.timeout(5000)]),
  })
  if (!res.ok) throw Error('HTTP ' + res.status)
  return JSON.parse(await res.text(), (_, v) => (v === null ? undefined : v))
}

/** Both activity endpoints use the same event records. */
function events(value: unknown): value is Tile['activity'] {
  return (
    Array.isArray(value) &&
    value.every(
      (e) =>
        e &&
        Number.isSafeInteger(e.id) &&
        typeof e.time === 'string' &&
        typeof e.message === 'string' &&
        typeof e.severity === 'string',
    )
  )
}

/** Reject an incomplete fleet as one unit; do not silently remove printers. */
export function decode(data: unknown): Tile[] {
  if (!data || typeof data !== 'object' || !('printers' in data) || !Array.isArray(data.printers))
    throw Error('Missing printer list')
  // Duplicate serials would bind two panels to one command target.
  const seen = new Set<string>()
  return data.printers.map((t: Tile) => {
    if (
      !t ||
      typeof t.serial !== 'string' ||
      !t.serial ||
      seen.has(t.serial) ||
      typeof t.name !== 'string' ||
      typeof t.model !== 'string' ||
      typeof t.connected !== 'boolean' ||
      typeof t.camera_supported !== 'boolean' ||
      !Array.isArray(t.controls) ||
      t.controls.some((c) => typeof c !== 'string') ||
      (t.activity != null && !events(t.activity)) ||
      (t.print_state != null && typeof t.print_state !== 'string') ||
      (t.stage != null && typeof t.stage !== 'string') ||
      (t.started_at != null &&
        (typeof t.started_at !== 'string' || !Number.isFinite(Date.parse(t.started_at)))) ||
      (t.progress != null && !Number.isFinite(t.progress)) ||
      (t.ams != null &&
        !t.ams.every((u) => Array.isArray(u.slots) && u.slots.every((s) => s && Number.isInteger(s.id)))) ||
      (t.problems != null &&
        !t.problems.every(
          (p) =>
            typeof p.message === 'string' &&
            Array.isArray(p.codes) &&
            p.codes.every((c) => typeof c.code === 'string'),
        )) ||
      (t.job_name != null && typeof t.job_name !== 'string') ||
      (t.detection &&
        (typeof t.detection.enabled !== 'boolean' ||
          typeof t.detection.state !== 'string' ||
          (t.detection.session_id != null && typeof t.detection.session_id !== 'string'))) ||
      Object.values(t.modules ?? {}).some(
        (m) =>
          !m ||
          typeof m !== 'object' ||
          m.alerts?.some((a) => typeof a.text !== 'string' || typeof a.severity !== 'string') ||
          m.readings?.some((r) => typeof r.text !== 'string') ||
          m.panel?.rows?.some((r) => typeof r.label !== 'string' || typeof r.value !== 'string'),
      ) ||
      (t.jobpreview &&
        (!t.jobpreview.job_preview ||
          [
            t.jobpreview.job_metadata?.materials,
            t.jobpreview.job_metadata?.objects,
            t.jobpreview.job_metadata?.warnings,
          ].some((rows) => rows != null && (!Array.isArray(rows) || rows.some((r) => !r)))))
    )
      throw Error('Invalid printer status')
    seen.add(t.serial)
    return { ...t, name: t.name || t.serial, activity: t.activity ?? [] }
  })
}

/** Keep an expanded log only for the printer that requested it. */
export async function history(serial: string, signal: AbortSignal) {
  // Do not merge an old or misrouted log into a new tab.
  const data = await readJSON('/activity/' + encodeURIComponent(serial), signal)
  if (data?.serial !== serial || !events(data.events)) throw Error('Invalid activity log')
  return data.events.slice(0, 50)
}

/** Replace the complete snapshot, keeping only continuous observations. */
export function update(last: Snapshot, tiles: Tile[], now: number): Snapshot {
  return {
    now,
    records: Object.fromEntries(
      tiles.map((tile) => {
        // Empty response order and membership come from the proxy, not storage.
        const prior = Object.hasOwn(last.records, tile.serial) ? last.records[tile.serial] : undefined
        return [
          tile.serial,
          {
            tile,
            history: observe(tile, prior?.tile, prior?.history),
            samples: measure(tile, now, prior?.samples),
          },
        ]
      }),
    ),
  }
}

/** Stop old readings from advancing or enabling commands after a missed poll. */
export function stale(last: Snapshot, error?: string): Snapshot {
  return {
    ...last,
    error,
    records: Object.fromEntries(
      Object.entries(last.records).map(([id, r]) => [
        id,
        { ...r, samples: [], history: { stale: true, colors: {} } },
      ]),
    ),
  }
}

/** Serialize visible status reads and invalidate old responses on visibility changes. */
export function poll(accept: (tiles: Tile[], generation: number) => void, lost: (error?: string) => void) {
  // A generation orders requests against command dispatch, not against the wall clock.
  let generation = 0
  // Cancel only the active read, never a command.
  let active: AbortController | undefined
  // There is at most one scheduled read between requests.
  let timer: number | undefined
  // A conflict needs a new read even if one is already in flight.
  let again = false
  /** Poll immediately or coalesce into one follow-up read. */
  async function refresh() {
    if (document.hidden) return
    if (active) {
      again = true
      return
    }
    clearTimeout(timer)
    // A hidden-page response must never restore controls.
    const ctrl = (active = new AbortController())
    // Keep a one-second cadence without overlapping slow responses.
    const start = performance.now()
    generation++
    try {
      // Decode before committing any new data to the wall.
      const tiles = decode(await readJSON('/camera/status', ctrl.signal))
      if (!ctrl.signal.aborted) accept(tiles, generation)
    } catch (e) {
      if (!ctrl.signal.aborted) lost('Printer updates stopped: ' + cause(e) + '. Retrying…')
    } finally {
      if (active === ctrl) {
        active = undefined
        timer = window.setTimeout(refresh, again ? 0 : Math.max(0, 1000 - (performance.now() - start)))
        again = false
      }
    }
  }
  /** Resume only from a fresh snapshot. */
  function visibility() {
    if (!document.hidden) {
      void refresh()
      return
    }
    clearTimeout(timer)
    active?.abort()
    active = undefined
    again = false
    lost()
  }
  document.addEventListener('visibilitychange', visibility)
  void refresh()
  return { refresh, generation: () => generation }
}
