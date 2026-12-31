// The live client must reject partial status and match only observed effects.
// A missed poll must break trends; missing trays must not shift physical addresses.
// The offline simulator bypasses decoding and can never expose a wrong-job
// acknowledgement from the real control adapter.
import { expect, test } from 'bun:test'
import { decode, stale, update } from './live'
import { matchesEffect } from './commands'
import { derivePanel } from './panel'
import { spools, type Tile } from './modules'
import { trend } from './trends'

const t: Tile = {
  serial: 'P',
  name: 'Printer',
  model: 'P1S',
  connected: true,
  camera_supported: true,
  print_state: 'RUNNING',
  started_at: '2026-12-01T00:30:00Z',
  progress: 45,
  job_name: 'Tray',
  controls: ['pause', 'stop'],
  activity: [],
}

// Only deterministic poll replay can cover time corrections and a complete bounded window.
test('measurement windows survive idle and job changes but not gaps, stale status or disconnects', () => {
  let fleet = update({ records: {}, now: 0 }, [t], 0)
  const samples = () => fleet.records.P.samples!
  for (let i = 1; i <= 305; i++) {
    fleet = update(
      fleet,
      [
        {
          ...t,
          nozzle_temp: i,
          print_state: i === 302 ? 'IDLE' : 'RUNNING',
          started_at: String(Math.floor(i / 100)),
        },
      ],
      i * 1000,
    )
  }
  expect(samples()).toHaveLength(300)
  expect(trend(samples(), 'Nozzle')).toMatchObject({ low: 6, high: 305, direction: 'Rising' })
  fleet = update(fleet, [{ ...t, nozzle_temp: 0 }], 305900)
  expect(samples()).toHaveLength(300)
  expect(trend(samples(), 'Nozzle').direction).toBe('Falling')
  fleet = update(fleet, [{ ...t, nozzle_temp: 20 }], 309000)
  expect(trend(samples(), 'Nozzle').data.slice(-5)).toEqual([0, null, null, null, 20])
  expect(trend(samples(), 'Nozzle').direction).toBeUndefined()
  fleet = update(fleet, [{ ...t, nozzle_temp: 20.1 }], 311000)
  expect(trend(samples(), 'Nozzle').direction).toBe('Stable')
  fleet = update(fleet, [t], 312000)
  expect(trend(samples(), 'Nozzle').direction).toBeUndefined()
  expect(trend(samples(), 'Bed').line).toBe(false)
  expect(stale(fleet).records.P.samples).toEqual([])
  expect(update(fleet, [{ ...t, connected: false }], 313000).records.P.samples).toEqual([])
  expect(update(fleet, [t], 0).records.P.samples).toHaveLength(1)
})

// Physical slot addressing must not depend on array position or a previous inspection.
test('sparse trays preserve unknown and empty positions and scope faults to one unit', () => {
  const slots = spools({
    ...t,
    ams: [
      {
        id: 1,
        slots: [
          { id: 3, active: true },
          { id: 1, active: false, loaded: false },
        ],
      },
      { id: 2, slots: [] },
    ],
    problems: [
      {
        severity: 'error',
        message: 'Slot error',
        codes: [{ source: 'health', code: '0701-2100-0002-0001', message: 'Slot error' }],
      },
    ],
  })
  expect(slots.map((s) => s.id)).toEqual([0, 1, 2, 3, 0, 1, 2, 3])
  expect(slots[0].loaded).toBeUndefined()
  expect(slots[1].loaded).toBe(false)
  expect(slots.filter((s) => s.fault).map((s) => [s.unit?.id, s.id])).toEqual([[1, 1]])
  expect(slots[3].active).toBe(true)
})

test('status is atomic and loss breaks history even if the same job reappears', () => {
  for (const bad of [
    null,
    {},
    { printers: [t, t] },
    { printers: [t, { ...t, serial: 'Q', controls: null }] },
    { printers: [{ ...t, modules: { test: { alerts: {} } } }] },
  ])
    expect(() => decode(bad)).toThrow()
  const tiles = decode({ printers: [{ ...t, activity: undefined, name: '' }] })
  expect(tiles[0].activity).toEqual([])
  expect(tiles[0].name).toBe('P')
  const f = update({ now: 0, records: {} }, tiles, 1)
  const lost = stale(f, 'failed')
  expect(lost.records.P.tile).toBe(f.records.P.tile)
  expect(derivePanel(t, lost.records.P.history, 2).controls).toEqual([])
  const next = update(lost, [{ ...t, progress: 56 }], 3)
  expect(Object.keys(next.records.P.history.colors)).toEqual(['56'])
  expect(update(next, [], 4).records).toEqual({})
})

test('Gadget reports one intervention even when the same frame also carries a warning', () => {
  for (const pause_state of ['pending', 'unconfirmed', 'none']) {
    for (const warning of [true, false]) {
      const detection = {
        enabled: true,
        state: 'attention',
        pause_state,
        warning,
        message: 'Inspection result',
      }
      const issues = derivePanel({ ...t, detection }, { colors: {} }, 0).issues
      expect(issues.map((i) => i.rank)).toEqual([pause_state === 'none' ? 4 : 3])
      expect(issues[0].text).toContain(detection.message)
    }
  }
})

test('only exact same-job effects establish motion, never an acknowledgement or a different job', () => {
  for (const state of ['IDLE', 'UNKNOWN', 'FINISH', 'FAILED', 'PREPARE', 'PAUSED', 'RUNNING']) {
    const next = { ...t, print_state: state }
    expect(matchesEffect(t, { action: 'resume' }, next)).toBe(state === 'RUNNING')
    expect(matchesEffect(t, { action: 'pause' }, next)).toBe(state === 'PAUSED')
    expect(matchesEffect(t, { action: 'stop' }, next)).toBe(['FINISH', 'FAILED'].includes(state))
    expect(derivePanel(next, { colors: {} }, 0).controls.includes('stop')).toBe(
      ['PREPARE', 'PAUSED', 'RUNNING'].includes(state),
    )
  }
  for (const patch of [
    { started_at: undefined },
    { progress: 2 },
    { connected: false },
    { serial: 'Q' },
    { job_name: 'New' },
    { problems: [{ message: 'Jam', severity: 'error', codes: [] }] },
  ])
    expect(matchesEffect(t, { action: 'resume' }, { ...t, ...patch })).toBe(false)
  expect(matchesEffect(t, { action: 'speed', profile: 'sport' }, { ...t, speed_profile: 'standard' })).toBe(
    false,
  )
  expect(matchesEffect(t, { action: 'light', on: false }, t)).toBe(false)
  expect(
    matchesEffect(
      t,
      { action: 'monitor', token: 'A', on: false },
      { ...t, detection: { session_id: 'B', state: 'disabled', enabled: false } },
    ),
  ).toBe(false)
})
