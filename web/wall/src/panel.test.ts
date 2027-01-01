// Protect the offline report-to-panel contract against stale evidence and misdirected commands.
// Go tests exercise the server, not these UI selectors or the local action reducer.
import { expect, test } from 'bun:test'
import { command, sample, steps } from './fixtures'
import { duration, grams, reading, split, when, words } from './format'
import { attention, derivePanel, gadget, headline, summary, times } from './panel'
import { spools, rgb } from './modules'

const id = 'SIM-ATLAS'
const atlas = (step: number) => sample(step).records[id].tile
const panel = (step: number, condition?: string) => {
  const { records, now } = sample(step, condition)
  return derivePanel(records[id].tile, records[id].stale, now)
}

test('replay follows reports, distinguishing a loaded slot from motion', () => {
  const states = [
    'Idle',
    'Job check',
    'Preparing',
    'First layer',
    'Printing',
    'Changing filament',
    'Paused',
    'Paused',
    'Printing',
    'Finished',
    'Idle',
  ]
  expect(steps).toHaveLength(states.length)
  states.forEach((state, i) => {
    const p = panel(i)
    expect(p.status).toBe(state)
    if (i === 6 || i === 7) {
      expect(p.eta).toBeUndefined()
      expect(p.controls).toContain('resume')
      expect(p.slot?.fault).toBe(i === 6)
      expect(p.progress).toBe(71)
      expect(p.remaining).toBe(i === 6 ? '37m' : '34m')
    }
  })
  // The operation, not the generic state, labels a preparing printer.
  expect(panel(2).label).not.toBe(panel(2).state)
})

test('stale, disconnected and unknown reports cannot imply live motion or a finish time', () => {
  const t = atlas(4)
  for (const edit of [
    { print_state: 'PREPARE' },
    { print_state: 'SLICING' },
    { layer_num: 0 },
    { print_state: null },
    { print_state: 'UNKNOWN' },
  ])
    expect(derivePanel({ ...t, ...edit }, false, 0).progress).toBeUndefined()
  for (const edit of [
    { print_state: null },
    { print_state: 'UNKNOWN' },
    { remaining_minutes: undefined },
    // The previous job leaves zero minutes behind while the next one prepares.
    { print_state: 'PREPARE', remaining_minutes: 0 },
  ])
    expect(derivePanel({ ...t, ...edit }, false, 0).eta).toBeUndefined()
  for (const stale of [false, true]) {
    const p = derivePanel({ ...t, connected: stale }, stale, 0)
    expect(p.controls).toEqual([])
    expect(p.eta).toBeUndefined()
    expect(attention(p)).toBe(false)
  }
})

test('wire colors from printers and print files are valid, and slot faults keep their address', () => {
  expect(rgb('069e87ff')).toBe('#069E87')
  expect(rgb('#161616')).toBe('#161616')
  expect(rgb('invalid!')).toBeUndefined()
  expect(rgb('red;background:url(x)')).toBeUndefined()
  expect(
    spools(atlas(6))
      .filter((s) => s.fault)
      .map((s) => s.id),
  ).toEqual([1])
})

test('Gadget scores keep their band, and a missing score explains itself', () => {
  const d = atlas(4).detection!
  expect(gadget(d)).toMatchObject({ band: 'good', score: 9, old: false })
  expect(gadget({ ...d, quality: 5 }).band).toBe('fair')
  expect(gadget({ ...d, quality: 3 }).band).toBe('poor')
  expect(gadget({ ...d, age_seconds: 121 }).old).toBe(true)
  for (const edit of [
    { enabled: false },
    { suspended: true },
    { camera_lost: true },
    { quality: undefined },
    { quality: undefined, state: 'idle' },
  ]) {
    const result = gadget({ ...d, ...edit })
    expect(result.score).toBeUndefined()
    expect(result.text).not.toBe('')
  }
})

test('one local command per printer, delayed responses, supersession and token rejection', () => {
  const a = sample(4),
    pause = { action: 'pause' },
    stop = { action: 'stop' }
  const sent = command(a, id, pause)
  expect(sent.records[id].tile.print_state).toBe('RUNNING')
  expect(command(sent, id, { action: 'light' })).toBe(sent)
  const stopping = command(sent, id, stop)
  expect(command(stopping, id, pause, true)).toBe(stopping)
  const stopped = command(stopping, id, stop, true)
  expect(stopped.records[id].tile.outcome).toBe('cancelled')
  expect(stopped.records['SIM-NOVA']).toBe(a.records['SIM-NOVA'])
  const next = sample(4, 'New job')
  expect(command(next, id, pause, true)).toBe(next)
  expect(command(a, id, { action: 'monitor', token: 'wrong' })).toBe(a)
  for (const mode of ['Rejected command', 'Unconfirmed command']) {
    const denied = command(command(sample(4, mode), id, pause), id, pause, true)
    expect(denied.records[id].tile.print_state).toBe('RUNNING')
    expect(denied.records[id].feedback).toBe(
      mode === 'Rejected command'
        ? 'Printer busy. Retry pause.'
        : 'No confirmation for pause. Check the printer.',
    )
  }
})

test('monitoring history cannot block the next printer action', () => {
  const f = sample(7)
  const { tile } = f.records[id]
  tile.detection = {
    ...tile.detection!,
    pause_state: 'confirmed',
    enabled: false,
    state: 'disabled',
    warning: true,
  }
  tile.problems = [{ severity: 'info', message: 'Notice', codes: [] }]
  const request = { action: 'resume' }
  const r = command(command(f, id, request), id, request, true).records[id]
  expect(r.pending).toBeUndefined()
  expect(derivePanel(r.tile, r.stale, f.now).controls).toContain('pause')
  expect(derivePanel(r.tile, r.stale, f.now).issues).toEqual([])
  const lost = sample(7, 'Camera unavailable')
  const resumed = command(command(lost, id, request), id, request, true)
  const toggle = { action: 'monitor', token: resumed.records[id].tile.detection!.session_id }
  const disabled = command(command(resumed, id, toggle), id, toggle, true)
  expect(disabled.records[id].tile.detection?.enabled).toBe(false)
  const enabled = command(command(disabled, id, toggle), id, toggle, true)
  for (const snapshot of [sample(4, 'Camera unavailable'), resumed, enabled]) {
    const record = snapshot.records[id]
    const p = derivePanel(record.tile, record.stale, snapshot.now)
    expect(p.state).toBe('Printing')
    expect(p.issues.map((i) => i.rank)).toEqual([5])
    expect(record.image).toBe('')
  }
})

test('times name another day and never show an ended print as recent', () => {
  const start = new Date(2026, 5, 12, 23, 30).getTime()
  expect(when(start + 90 * 60000, start)).toBe('tomorrow 01:00')
  expect(when(start, start)).toBe('23:30')
  expect(when(start - 24 * 3600000, start)).toBe('yesterday 23:30')
  const t = { ...atlas(4), remaining_minutes: 90 }
  const p = derivePanel(t, false, start)
  expect(p.remaining).toBe('1h 30m')
  // The large value holds only the time; its label carries the day.
  expect(times(p).map(([, value]) => value)).toEqual(['01:00', '1h 30m'])
  for (const text of [headline(p)[1], times(p)[0][0], summary([p])]) expect(text).toContain('tomorrow')
  expect(derivePanel({ ...t, remaining_minutes: 0 }, false, start).remaining).toBe('<1m')
  // The last minute of a paused print is still an estimate.
  const paused = derivePanel({ ...t, print_state: 'PAUSE', remaining_minutes: 0 }, false, start)
  expect(times(paused).map(([, value]) => value)).toEqual(['<1m'])
  // An over-temperature stop cannot keep promising a finish.
  const hot = { ...t, modules: { safety: { alerts: [{ severity: 'error', text: 'Hot' }] } } } as typeof t
  expect(derivePanel(hot, false, start).eta).toBeUndefined()
  // A pause before the stop must not offer the time that remains after a resume.
  const held = derivePanel({ ...hot, print_state: 'PAUSE' }, false, start)
  for (const text of [...times(held).flat(), ...headline(held)]) expect(text).not.toContain('1h 30m')
  // A printer that never reported has no report age.
  const silent = derivePanel({ ...t, connected: false, freshness: {} }, false, start)
  for (const text of [...times(silent).flat(), ...headline(silent)]) expect(text).not.toContain('—')
})

test('the summary names printers that need attention, then the next finish', () => {
  const { records, now } = sample(6)
  const panels = Object.values(records).map((r) => derivePanel(r.tile, r.stale, now))
  expect(summary(panels)).toMatch(/Atlas.*Nova/)
  // Idle and offline printers have nothing to announce.
  expect(summary(panels)).not.toMatch(/Pico|Echo/)
})

test('every formatter rounds and preserves a missing value', () => {
  expect([219.84375, 0, undefined, null, NaN].map((n) => reading(n))).toEqual(['220°', '0°', '—', '—', '—'])
  expect(reading(0.4000000059, ' mm', 2)).toBe('0.4 mm')
  expect([54.04, 8.29, undefined].map(grams)).toEqual(['54 g', '8.3 g', '—'])
  expect([undefined, -1, 0, 59.7, 701.01, 3599, 4320, 86399, 93600].map(duration)).toEqual([
    '—',
    '—',
    '0s',
    '1m',
    '12m',
    '1h 00m',
    '1h 12m',
    '1d',
    '1d 2h',
  ])
  for (const name of ['supertack_plate', 'hardened_steel']) expect(words(name)).not.toContain('_')
  expect(split('Bed reached 117.5 °C. Check the printer now.')).toEqual([
    'Bed reached 117.5 °C',
    'Check the printer now.',
  ])
  expect(split('Jam')).toEqual(['Jam', ''])
})

test('warnings retain the reported state, and two active feeders name none', () => {
  const a = atlas(4)
  const p = derivePanel(
    {
      ...a,
      detection: { ...a.detection!, warning: true },
      ext_spool: { id: 0, active: true, loaded: true, color: '00FF00FF' },
    },
    false,
    0,
  )
  expect(p.issues.map((issue) => issue.rank)).toEqual([4])
  for (const flags of [{ suspended: true }, { camera_lost: true }, { state: 'degraded' }]) {
    const interrupted = derivePanel({ ...a, detection: { ...a.detection!, ...flags } }, false, 0)
    expect(interrupted.issues.map((issue) => issue.rank)).toEqual([5])
  }
  expect(p.state).toBe('Printing')
  expect(p.slot).toBeUndefined()
})
