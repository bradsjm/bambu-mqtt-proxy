// The live client must reject partial status and match only observed effects.
// The offline simulator bypasses decoding and can never expose a wrong-job
// acknowledgement from the real control adapter.
import { expect, test } from 'bun:test'
import { decode, stale, update } from './live'
import { matchesEffect } from './commands'
import { derivePanel } from './panel'
import type { Tile } from './modules'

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
