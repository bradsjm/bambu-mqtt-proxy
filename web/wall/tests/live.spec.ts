// Exercise the embedded entry at the HTTP boundary. Offline replay cannot
// detect duplicated camera requests, lost retries, or real commands sent
// after target replacement, stale evidence or a session conflict.
import { expect, test, type Page, type Route } from '@playwright/test'
import { readFileSync } from 'node:fs'

const html = readFileSync('../../internal/camera/wall-next.html')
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
    if (path === '/wall-next') return route.fulfill({ body: html, contentType: 'text/html' })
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
  await page.goto(origin + '/wall-next' + query)
  await expect(page.locator(first + ' .panel')).toHaveAttribute('data-state', 'Printing')
  return state
}

// Check the built layout with real-world label lengths, missing quantities and a fractional slice estimate.
test('external spool occupies one position and first-layer measurements stay visible', async ({ page }) => {
  const s = await setup(page)
  const card = page.locator(first)
  const rack = card.locator('.rack')
  Object.assign(s.printers[0], {
    layer_num: 1,
    nozzle_temp: 219.8,
    nozzle_target: 220,
    bed_temp: 40,
    bed_target: 40,
    ams: [
      {
        id: 0,
        slots: ['PLA High Speed', 'PLA', 'PLA Basic', 'PLA Matte'].map((material, id) => ({
          id,
          material,
          active: id === 0,
          loaded: true,
        })),
      },
    ],
    ext_spool: { id: 254, material: 'PLA High Speed', loaded: true },
    jobpreview: {
      job_preview: { current: true, status: 'ready' },
      job_metadata: { plate: { first_layer_seconds: 701.01 } },
    },
  })
  await expect(rack.locator('.bay')).toHaveCount(5)
  await expect(rack).not.toContainText('—')
  await expect(card.locator('.context .adhesion')).toBeVisible()
  await expect(card.locator('.readings .heatTrack i')).toHaveCount(2)
  for (const width of [320, 1366]) {
    await page.setViewportSize({ width, height: 900 })
    if (width === 1366) await card.locator('.camera').click()
    await expect(rack).toHaveClass(width === 320 ? /mini/ : /expanded/)
    const height = await rack.evaluate((el) => el.getBoundingClientRect().height)
    expect(Math.abs(height - (width === 320 ? 105 : 140))).toBeLessThanOrEqual(1)
    const bounds = await rack.locator('.bay').evaluateAll((bays) =>
      bays.map((el) => {
        const label = el.querySelector('.slotInfo')!
        return [
          el.clientWidth,
          el.querySelector('.feeder')!.getBoundingClientRect().top,
          label.scrollWidth - label.clientWidth,
        ]
      }),
    )
    for (const [w, y, overflow] of bounds) {
      expect(Math.abs(w - bounds[0][0])).toBeLessThanOrEqual(2)
      expect(Math.abs(y - bounds[0][1])).toBeLessThanOrEqual(1)
      expect(overflow).toBeLessThanOrEqual(1)
    }
  }
  await expect(page.locator('.curve .heatTrack')).toHaveCount(2)
  await page.getByRole('tab', { name: 'Job', exact: true }).click()
  await expect(page.locator('aside')).toContainText('11 min 41 sec')
  await rack.locator('.external .bay').click()
  await expect(page.locator('[role=tabpanel] h2').first()).toContainText('External spool')
  await expect(rack.locator('.bay').first()).toHaveClass(/feeding/)
  await page.locator('.back').click()
  await page.setViewportSize({ width: 320, height: 900 })
  Object.assign(s.printers[0], {
    ams: [
      { id: 0, slots: [{ id: 0, loaded: true, material: 'PLA', remain: 0 }] },
      { id: 1, temp: 24, humidity: 32, slots: [{ id: 0, loaded: true, material: 'PETG', remain: 90 }] },
    ],
  })
  await expect(rack.locator('.bank')).toHaveCount(2)
  await expect(rack.locator('.external')).toHaveCount(1)
  await expect(rack.locator('.leftpct')).toHaveText(['0%', '90%'])
  await expect(rack.locator('.unitname').last()).toContainText('32%')
  await expect(rack.locator('.unitname').last()).toContainText('24 °C')
  const positions = await rack
    .locator('.feeder')
    .evaluateAll((els) => els.map((el) => el.getBoundingClientRect().top))
  expect(Math.abs(positions[0] - positions[8])).toBeLessThanOrEqual(1)
  expect(s.writes).toEqual([])
})

test('real entry: status loss, stale action gating and fresh report evidence', async ({ page }) => {
  const s = await setup(page)
  const card = page.locator(first)
  await card.locator('.primary').click()
  await expect.poll(() => s.writes.length).toBe(1)
  await expect(card.locator('.primary')).toBeDisabled()
  expect(s.writes).toEqual([{ path: '/control/01P01', data: { action: 'pause' } }])
  Object.assign(s.printers[0], { print_state: 'PAUSE', controls: ['resume', 'light', 'stop'] })
  await expect(card.locator('.panel')).toHaveAttribute('data-state', 'Paused')
  await expect(card.locator('.primary')).toBeEnabled()
  await card.locator('.actions select').first().selectOption('off')
  await expect.poll(() => s.writes.length).toBe(2)
  expect(s.writes[1].data).toEqual({ action: 'light', on: false })
  s.invalid = true
  await expect(card.locator('.panel')).toHaveAttribute('data-state', 'Stale')
  await expect(card.locator('.camera img')).toHaveAttribute('src', /stream/)
  await expect(card.locator('.feedNote')).not.toBeEmpty()
  await expect(card.locator('.actions select').first()).toBeDisabled()
  await card.locator('.camera').click()
  await expect(card.locator('.danger')).toBeDisabled()
  s.invalid = false
  await expect(card.locator('.danger')).toBeEnabled()
  await card.locator('.danger').click()
  await expect(page.locator('dialog')).toBeVisible()
  s.printers[0].started_at = '2026-06-11T00:00:00Z'
  await expect(page.locator('dialog')).toHaveCount(0)
  await expect(page.locator('.connection')).toBeVisible()
  await expect(page.locator('.connection')).toBeInViewport()
  expect(
    await page
      .locator('.connection')
      .evaluate(
        (el) =>
          el.getBoundingClientRect().bottom <= document.querySelector('.danger')!.getBoundingClientRect().top,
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
  await expect(card.locator('.panel')).toHaveAttribute('data-state', 'Paused')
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
  await expect(page.getByText('Accessory', { exact: true })).toBeVisible()
  await page.getByRole('tab').nth(4).click()
  expect(s.history).toBe(0)
  await page.locator('aside [aria-expanded]').click()
  await expect(page.locator('aside [role=status]')).toContainText('503')
  await expect(page.getByText('Event number 25', { exact: false })).toBeVisible()
  expect(s.history).toBe(2)
  s.printers[0].frame_age_seconds = 90
  await expect(camera.locator('.feedNote')).toContainText(/1 min 3[01] sec/)
  await expect(camera.locator('[data-original]')).toHaveCount(1)
  expect(s.cameras.filter((u) => u === '/camera/01P01/stream')).toHaveLength(1)
  await expect(page.locator('img[data-feed][src]')).toHaveCount(1)
  await page.locator('.back').click()
  await page.locator('header button[aria-label="Wall settings"]').click()
  await expect(page.locator('dialog select').nth(1)).toHaveValue('4')
  await expect(page.locator('dialog select').nth(2)).toHaveValue('2')
  expect(s.errors).toEqual([])
})

test('camera-independent monitoring conflict refreshes without replay; Stop supersedes a delayed write', async ({
  page,
}) => {
  const s = await setup(page, 1, '?kiosk=1')
  await expect(page.locator('.grip')).toHaveCount(0)
  await page.locator(first + ' .camera').click()
  await page.getByRole('tab').nth(3).click()
  s.reject = true
  const reads = s.reads
  await page.getByRole('checkbox').click()
  await expect(page.locator('.band')).toContainText('Wrong print session')
  await expect.poll(() => s.reads).toBeGreaterThan(reads)
  expect(s.writes).toEqual([{ path: '/detection/01P01', data: { enabled: false, session_id: 'print-1' } }])
  s.reject = false
  s.slow = true
  await page.locator(first + ' .primary').click()
  await expect.poll(() => !!s.release).toBe(true)
  s.slow = false
  await page.locator('.danger').click()
  await page.locator('dialog .urgent').click()
  await expect.poll(() => s.writes.length).toBe(3)
  await expect(page.locator('.danger')).toBeDisabled()
  s.release!()
  Object.assign(s.printers[0], { print_state: 'FINISH', outcome: 'finished', controls: ['light', 'stop'] })
  await expect(page.locator('.danger')).toBeDisabled()
  await expect(page.locator('.panel')).toHaveAttribute('data-state', 'Finished')
  expect(s.writes.map((w) => w.data.action)).toEqual([undefined, 'pause', 'stop'])
  await expect(page.locator('.primary')).toBeEnabled()
  expect(s.errors).toEqual([])
})
