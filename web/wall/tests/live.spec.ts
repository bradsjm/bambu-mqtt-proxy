// Exercise the embedded entry at the HTTP boundary. Offline replay cannot
// detect duplicated camera requests, lost retries, or real commands sent
// after target replacement, stale evidence or a session conflict.
import { expect, test, type Page, type Route } from '@playwright/test'
import { readFileSync } from 'node:fs'

const html = readFileSync('../../internal/camera/camwall.html')
const frame = readFileSync('frames/base.webp')
const origin = 'http://wall.test'
const first = 'article[data-serial="01P01"]'
const events = Array.from({ length: 25 }, (_, i) => ({
  id: 1781000000000000 - i,
  time: '2026-06-10T11:00:00Z',
  severity: 'info',
  message: 'Event number ' + (i + 1),
}))

function tile(id = '01P01') {
  return {
    serial: id,
    name: 'Press ' + id,
    model: 'P1S',
    connected: true,
    print_state: 'RUNNING',
    job_name: 'Bowl',
    stage: null,
    layer_num: 18,
    progress: 12,
    started_at: '2026-06-10T11:00:00Z',
    chamber_light: null,
    controls: ['pause', 'speed', 'light', 'stop'],
    camera_supported: true,
    frame_seq: 1,
    frame_age_seconds: 0.9,
    activity: events.slice(0, 20),
    activity_total: events.length,
    problems: null,
    ams: null,
    detection: { enabled: true, state: 'monitoring', session_id: 'print-1', quality: 9, age_seconds: 4 },
    modules: { addon: { panel: { title: 'Accessory', rows: [{ label: 'Temperature', value: '19 °C' }] } } },
  }
}

async function setup(page: Page, count = 1, query = '') {
  const printers = Array.from({ length: count }, (_, i) => tile('01P0' + (i + 1)))
  const state = {
    printers,
    reads: 0,
    invalid: false,
    history: 0,
    cameras: [] as string[],
    writes: [] as { path: string; data: Record<string, unknown> }[],
    reject: false,
    errors: [] as string[],
    slow: false,
    release: undefined as undefined | (() => void),
  }
  page.on('pageerror', (e) => state.errors.push(e.message))
  await page.route('**/*', async (route: Route) => {
    const req = route.request()
    const { pathname: path, origin: host } = new URL(req.url())
    if (host !== origin) {
      state.errors.push(req.url())
      return route.abort()
    }
    if (path === '/camwall') return route.fulfill({ body: html, contentType: 'text/html' })
    if (path === '/camera/status') {
      state.reads++
      return route.fulfill({
        json: { printers: state.invalid ? [{ ...printers[0], controls: null }] : printers },
      })
    }
    if (path.startsWith('/camera/')) {
      state.cameras.push(path)
      return route.fulfill({ body: frame, contentType: 'image/webp' })
    }
    if (path.startsWith('/activity/')) {
      state.history++
      if (state.history === 1) return route.fulfill({ status: 503 })
      return route.fulfill({ json: { serial: path.split('/').at(-1), events } })
    }
    if (path.startsWith('/control/') || path.startsWith('/detection/')) {
      const data = req.postDataJSON()
      state.writes.push({ path, data })
      if (state.slow)
        await new Promise<void>((resolve) => {
          state.release = resolve
        })
      if (state.reject) return route.fulfill({ status: 409, json: { error: 'Wrong print session' } })
      return route.fulfill({
        json:
          req.method() === 'PUT'
            ? { enabled: data.enabled }
            : { serial: path.split('/').at(-1), action: data.action, sent: true },
      })
    }
    return route.fulfill({ status: 404 })
  })
  await page.goto(origin + '/camwall' + query)
  await expect(page.locator(first)).toHaveAttribute('data-state', 'Printing')
  return state
}

// Raw firmware values, long labels and missing quantities reach the page only through the formatters.
test('live values are rounded, and the external spool lines up with the AMS slots', async ({ page }) => {
  const s = await setup(page)
  const card = page.locator(first)
  Object.assign(s.printers[0], {
    nozzle_temp: 219.84375,
    nozzle_target: 220,
    bed_temp: 58.9375,
    bed_target: 75,
    chamber_temp: 30.0625,
    remaining_minutes: 176,
    nozzle_diameter: 0.4000000059,
    nozzle_type: 'hardened_steel',
    pandapwr: { link: 'connected', power_w: 54.31234 },
    freshness: { last_report_age_seconds: 1.8828317 },
    ams: [
      {
        id: 0,
        humidity: 31.4159,
        slots: ['PLA High Speed', 'PLA', 'PLA Basic', 'PLA Matte'].map((material, id) => ({
          id,
          material,
          active: id === 0,
          loaded: true,
          remain: id ? undefined : 41.6667,
        })),
      },
    ],
    ext_spool: { id: 254, material: 'PLA High Speed', loaded: true },
    detection: { ...s.printers[0].detection, age_seconds: 0.399948964, next_check_seconds: 19.600050952 },
    jobpreview: {
      job_preview: { current: true, status: 'missing', job_name: 'Bowl' },
      job_metadata: {
        source: 'printer_3mf',
        plate: { index: 1, bed_type: 'supertack_plate', first_layer_seconds: 701.010803, weight_g: 81.0123 },
        materials: [{ id: '1', type: 'PLA', color: '#F98C36', used_g: 10.4123, used_m: 3.4412 }],
      },
    },
  })
  await expect(card.locator('.strip li')).toHaveCount(5)
  await expect(card.locator('[data-reading=Nozzle] .heat b')).toHaveCount(1)
  // A target appears as text only while the heater is still below it.
  await expect(card.locator('[data-reading=Bed] small')).toHaveCount(1)
  await expect(card.locator('[data-reading=Nozzle] small')).toHaveCount(0)
  const tops = await card
    .locator('.strip li span')
    .evaluateAll((els) => els.map((el) => Math.round(el.getBoundingClientRect().top)))
  expect(new Set(tops).size).toBe(1)
  // Weights below 10 g, filament lengths and nozzle sizes may keep one decimal.
  const raw = () =>
    page.locator('article').evaluate((el) => {
      const labels = [...el.querySelectorAll('[title], [aria-label]')].map(
        (n) => n.getAttribute('title') + ' ' + n.getAttribute('aria-label'),
      )
      return ((el as HTMLElement).innerText + ' ' + labels.join(' ')).match(
        /\d+\.\d{2,}|\w+_\w+|NaN|undefined/g,
      )
    })
  expect(await raw()).toBeNull()
  await card.locator('.camera').click()
  await expect(card.locator('.ring')).toHaveCount(5)
  for (const tab of await page.getByRole('tab').all()) {
    await tab.click()
    for (const summary of await page.locator('[role=tabpanel] summary').all()) await summary.click()
    expect(await raw()).toBeNull()
  }
  await page.getByRole('tab').nth(1).click()
  await expect(card.locator('.legend i')).toHaveCSS('background-color', 'rgb(249, 140, 54)')
  expect(s.writes).toEqual([])
  expect(s.errors).toEqual([])
})

test('real entry: status loss, stale action gating and fresh report evidence', async ({ page }) => {
  const s = await setup(page)
  const card = page.locator(first)
  await card.locator('.motion').click()
  await expect.poll(() => s.writes.length).toBe(1)
  await expect(card.locator('.motion')).toBeDisabled()
  expect(s.writes).toEqual([{ path: '/control/01P01', data: { action: 'pause' } }])
  Object.assign(s.printers[0], { print_state: 'PAUSE', controls: ['resume', 'light', 'stop'] })
  await expect(card).toHaveAttribute('data-state', 'Paused')
  await expect(card.locator('.motion')).toBeEnabled()
  await card.locator('.actions select').first().selectOption('off')
  await expect.poll(() => s.writes.length).toBe(2)
  expect(s.writes[1].data).toEqual({ action: 'light', on: false })
  s.invalid = true
  await expect(card).toHaveAttribute('data-state', 'Stale')
  await expect(card.locator('.camera img')).toHaveAttribute('src', /stream/)
  await expect(card.locator('.feedNote')).not.toBeEmpty()
  await expect(card.locator('.actions select').first()).toBeDisabled()
  await card.locator('.camera').click()
  await expect(card.locator('.act.stop')).toBeDisabled()
  s.invalid = false
  await expect(card.locator('.act.stop')).toBeEnabled()
  await card.locator('.act.stop').click()
  await expect(card.locator('.confirm')).toBeVisible()
  s.printers[0].started_at = '2026-06-11T00:00:00Z'
  await expect(card.locator('.confirm')).toHaveCount(0)
  await expect(page.locator('.connection')).toBeVisible()
  await expect(page.locator('.connection')).toBeInViewport()
  expect(
    await page
      .locator('.connection')
      .evaluate(
        (el) =>
          el.getBoundingClientRect().bottom <= document.querySelector('.act.stop')!.getBoundingClientRect().top,
      ),
  ).toBe(true)
  expect(s.writes).toHaveLength(2)
  expect(s.errors).toEqual([])
})

test('a live pause cannot turn the open issue action into Resume', async ({ page }) => {
  const s = await setup(page)
  const card = page.locator(first)
  const codes = Array.from({ length: 24 }, (_, i) => ({
    code: String(i),
    message: 'Check the filament path.',
  }))
  Object.assign(s.printers[0], { problems: [{ message: 'Jam', severity: 'error', codes }] })
  await card.locator('.issue').click()
  const buttons = page.locator('dialog button')
  await expect(buttons).toHaveCount(2)
  await expect(buttons.last()).toBeFocused()
  await expect(page.locator('dialog h2')).toBeInViewport()
  await expect(buttons.last()).toBeInViewport()
  Object.assign(s.printers[0], { print_state: 'PAUSE', controls: ['resume', 'light', 'stop'] })
  await expect(card).toHaveAttribute('data-state', 'Paused')
  await expect(buttons).toHaveCount(1)
  await page.keyboard.press('Enter')
  await expect(page.locator('dialog')).toHaveCount(0)
  expect(s.writes).toEqual([])
  expect(s.errors).toEqual([])
})

test('Focus reuses the camera, caps live connections and expands only selected history', async ({ page }) => {
  await page.setViewportSize({ width: 1280, height: 880 })
  const s = await setup(page, 6, '?maxLive=20&interval=2')
  await expect.poll(() => s.cameras.filter((u) => u.endsWith('/stream')).length).toBe(4)
  await expect.poll(() => s.cameras.filter((u) => u.endsWith('/snapshot')).length).toBeGreaterThanOrEqual(2)
  const camera = page.locator(first + ' .camera')
  await expect(camera.locator('img')).toBeVisible()
  await camera.locator('img').evaluate((el) => el.setAttribute('data-original', '1'))
  await camera.click()
  await page.getByRole('tab').first().click()
  await expect(page.locator(first).getByText('Accessory', { exact: true })).toBeVisible()
  await page.getByRole('tab').nth(2).click()
  expect(s.history).toBe(0)
  await page.locator('aside [aria-expanded]').click()
  await expect(page.locator('aside [role=status]')).toContainText('503')
  await expect(page.getByText('Event number 25', { exact: false })).toBeVisible()
  expect(s.history).toBe(2)
  s.printers[0].frame_age_seconds = 90
  await expect(camera.locator('.feedNote')).toContainText(/\b2m\b/)
  await expect(camera.locator('[data-original]')).toHaveCount(1)
  expect(s.cameras.filter((u) => u === '/camera/01P01/stream')).toHaveLength(1)
  await expect(page.locator('img[data-feed][src]')).toHaveCount(1)
  await page.locator('.back').click()
  await page.locator('header .tool').last().click()
  await expect(page.locator('dialog select').nth(1)).toHaveValue('4')
  await expect(page.locator('dialog select').nth(2)).toHaveValue('2')
  expect(s.errors).toEqual([])
})

test('camera-independent monitoring conflict refreshes without replay; Stop supersedes a delayed write', async ({
  page,
}) => {
  const s = await setup(page, 1, '?kiosk=1')
  // An unattended display starts in the full screen layout without wall buttons.
  await expect(page.locator('.app')).toHaveAttribute('data-mode', 'full')
  await expect(page.locator('.tool')).toHaveCount(0)
  await page.locator(first + ' .camera').click()
  s.reject = true
  const reads = s.reads
  await page.getByRole('switch').click()
  await expect(page.locator('.side .feedback')).toContainText('Wrong print session')
  await expect.poll(() => s.reads).toBeGreaterThan(reads)
  expect(s.writes).toEqual([{ path: '/detection/01P01', data: { enabled: false, session_id: 'print-1' } }])
  s.reject = false
  s.slow = true
  await page.locator(first + ' .motion').click()
  await expect.poll(() => !!s.release).toBe(true)
  s.slow = false
  await page.locator('.act.stop').click()
  await page.locator('.confirm .danger').click()
  await expect.poll(() => s.writes.length).toBe(3)
  await expect(page.locator('.act.stop')).toBeDisabled()
  s.release!()
  Object.assign(s.printers[0], { print_state: 'FINISH', outcome: 'finished', controls: ['light', 'stop'] })
  await expect(page.locator('.act.stop')).toBeDisabled()
  await expect(page.locator(first)).toHaveAttribute('data-state', 'Finished')
  expect(s.writes.map((w) => w.data.action)).toEqual([undefined, 'pause', 'stop'])
  expect(s.errors).toEqual([])
})
