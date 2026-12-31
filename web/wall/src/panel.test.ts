// Protect the offline report-to-panel contract against stale evidence and misdirected commands.
// Go tests exercise the server, not these UI selectors or the local action reducer.
import { expect, test } from 'bun:test'
import { command, sample, steps } from './fixtures'
import { clock, derivePanel, duration, gadget, observe } from './panel'
import { spools, rgb } from './modules'

const id = 'SIM-ATLAS'
const atlas = (step: number) => sample(step).records[id].tile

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
    const { records, now } = sample(i)
    const { tile, history } = records[id]
    const p = derivePanel(tile, history, now)
    expect(p.status).toBe(state)
    if (i === 6 || i === 7) {
      expect(p.eta).toBeUndefined()
      expect(p.action).toBe(i === 6 ? 'How to fix' : 'Resume')
      expect(p.slot?.fault).toBe(i === 6)
      expect(p.progress).toBe(71)
    }
  })
  expect(sample(9).records[id].history.colors).toEqual({ 0: '#069E87', 60: '#EDAB16' })
  expect(sample(10).records[id].history.colors).toEqual({})
})

test('preparing and disconnected reports cannot imply live motion or an ETA', () => {
  const t = atlas(4)
  for (const edit of [
    { print_state: 'PREPARE' },
    { print_state: 'SLICING' },
    { layer_num: 0 },
    { print_state: null },
    { print_state: 'UNKNOWN' },
  ]) {
    const p = derivePanel({ ...t, ...edit }, { colors: {} }, 0)
    expect(p.progress).toBeUndefined()
    expect(p.eta).toBeUndefined()
  }
  for (const stale of [false, true]) {
    const p = derivePanel({ ...t, connected: stale }, { colors: {}, stale }, 0)
    expect(p.controls).toEqual([])
    expect(p.eta).toBeUndefined()
  }
  expect(derivePanel({ ...t, remaining_minutes: undefined }, { colors: {} }, 0).eta).toBeUndefined()
})

test('observations never bridge unknown history or job replacement', () => {
  const a = atlas(4),
    b = atlas(8),
    h = observe(a)
  expect(h.colors).toEqual({ 44: '#069E87' })
  for (const changed of [
    { serial: 'different' },
    { started_at: undefined },
    { started_at: 'another' },
    { progress: 12 },
    { job_name: 'another' },
  ]) {
    expect(observe({ ...b, ...changed }, a, h).colors[44]).toBeUndefined()
  }
  expect(observe(b, a, { ...h, stale: true }).colors[44]).toBeUndefined()
  expect(rgb({ loaded: true, color: 'invalid!' })).toBeUndefined()
  expect(
    spools(atlas(6))
      .filter((s) => s.fault)
      .map((s) => s.id),
  ).toEqual([1])
  expect(rgb({ loaded: true, color: '069e87ff' })).toBe('#069E87')
  expect(gadget({ ...a.detection!, age_seconds: 121 })).toBe('9/10 · >2 min')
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
  const { tile, history } = f.records[id]
  tile.detection = {
    ...tile.detection!,
    pause_state: 'confirmed',
    enabled: false,
    state: 'disabled',
    warning: true,
  }
  tile.problems = [{ severity: 'info', message: 'Notice', codes: [] }]
  expect(derivePanel(tile, history, f.now).action).toBe('Resume')
  const request = { action: 'resume' }
  const r = command(command(f, id, request), id, request, true).records[id]
  expect(r.pending).toBeUndefined()
  expect(derivePanel(r.tile, r.history, f.now).action).toBe('Pause')
  expect(derivePanel(r.tile, r.history, f.now).issues).toEqual([])
  const lost = sample(7, 'Camera unavailable')
  const resumed = command(command(lost, id, request), id, request, true)
  const toggle = { action: 'monitor', token: resumed.records[id].tile.detection!.session_id }
  const disabled = command(command(resumed, id, toggle), id, toggle, true)
  expect(disabled.records[id].tile.detection?.enabled).toBe(false)
  const enabled = command(command(disabled, id, toggle), id, toggle, true)
  for (const snapshot of [sample(4, 'Camera unavailable'), resumed, enabled]) {
    const record = snapshot.records[id]
    const panel = derivePanel(record.tile, record.history, snapshot.now)
    expect(panel.state).toBe('Printing')
    expect(panel.issues.map((i) => i.rank)).toEqual([5])
    expect(gadget(record.tile.detection)).toBe('No camera')
    expect(record.image).toBe('')
  }
})

test('finish times cross midnight without losing the day', () => {
  const start = new Date(2026, 5, 12, 23, 30).getTime()
  expect(clock(start + 90 * 60000, start)).toBe('+1d 01:00')
  expect(duration(1530 * 60)).toBe('1 day 1 hr')
})

test('slice and report durations use human units and preserve missing values', () => {
  expect(duration()).toBe('—')
  expect(duration(0)).toBe('0 sec')
  expect(duration(59.7)).toBe('1 min')
  expect(duration(701)).toBe('11 min 41 sec')
  expect(duration(4320)).toBe('1 hr 12 min')
  expect(duration(93600)).toBe('1 day 2 hr')
})

test('warnings retain reported state; muted active feeds use neutral color', () => {
  const a = atlas(4)
  const p = derivePanel(
    {
      ...a,
      detection: { ...a.detection!, warning: true },
      ext_spool: { id: 0, active: true, loaded: true, color: '00FF00FF' },
    },
    { colors: {} },
    0,
  )
  expect(p.issues.map((issue) => issue.rank)).toEqual([4])
  for (const flags of [{ suspended: true }, { camera_lost: true }, { state: 'degraded' }]) {
    const interrupted = derivePanel({ ...a, detection: { ...a.detection!, ...flags } }, { colors: {} }, 0)
    expect(interrupted.issues.map((issue) => issue.rank)).toEqual([5])
  }
  expect(p.state).toBe('Printing')
  expect(p.slot).toBeUndefined()
  expect(p.color).toBeUndefined()
})
