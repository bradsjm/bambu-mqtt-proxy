// Protect camera identity, input targeting and layout across simulated updates and view changes.
// Selector tests cannot detect DOM replacement, keyboard focus loss or external requests.
import { expect, test, type Page } from '@playwright/test'
import { pathToFileURL } from 'node:url'

const file = pathToFileURL(process.cwd() + '/dist/simulator.html').href
const atlas = 'article[data-serial="SIM-ATLAS"]'
const stage = (page: Page, i: number) => page.locator('.transport select').first().selectOption(String(i))
const mode = (page: Page, i: number) => page.locator('.transport select').last().selectOption({ index: i })
const overflow = (page: Page) => page.evaluate(() => document.documentElement.scrollWidth - innerWidth)

test.beforeEach(async ({ page }) => {
  page.on('pageerror', (error) => {
    throw error
  })
  await page.goto(file)
  await page.evaluate(() => document.fonts.ready)
})

test('every state fits every view without clipped values or a sideways scroll', async ({ page }) => {
  test.setTimeout(120000)
  for (const width of [320, 390, 656, 900, 1280, 1920]) {
    await page.setViewportSize({ width, height: 900 })
    await page.emulateMedia({ colorScheme: width % 3 ? 'dark' : 'light' })
    for (const view of ['wall', 'detail', 'full']) {
      if (view === 'detail') await page.locator(atlas + ' .camera').click()
      if (view === 'full') await page.locator('.tool').first().click()
      await expect(page.locator('.app')).toHaveAttribute('data-mode', view)
      const clipped = await page.evaluate(async () => {
        const select = document.querySelector('select')!
        const found = new Set<string>()
        for (let i = 0; i < 11; i++) {
          select.value = String(i)
          select.dispatchEvent(new Event('change', { bubbles: true }))
          await new Promise((r) => requestAnimationFrame(r))
          if (document.documentElement.scrollWidth > innerWidth) found.add(i + ' page')
          for (const el of document.querySelectorAll(
            'article:not([hidden]) :is(.readings dd, .act, .headline, .times strong)',
          ))
            if (el.clientWidth && el.scrollWidth > el.clientWidth + 1) found.add(i + ' ' + el.className)
        }
        return [...found]
      })
      expect(clipped, width + ' ' + view).toEqual([])
      if (view === 'detail') await page.locator('.back').click()
      if (view === 'full') await page.locator('.tool').first().click()
    }
  }
})

test('the button that stops a print never covers the button that asked', async ({ page }) => {
  test.setTimeout(90000)
  const card = page.locator(atlas)
  for (const width of [390, 768, 1024, 1280, 1920, 2560])
    for (const view of ['wall', 'detail', 'full']) {
      await page.setViewportSize({ width, height: 1000 })
      if (view === 'detail') await card.locator('.camera').click()
      if (view === 'full') {
        await page.locator('.tool').first().click()
        await card.locator('.toggle').click()
      }
      await expect(page.locator('.app')).toHaveAttribute('data-mode', view)
      const asked = (await card.locator('.act.stop').boundingBox())!
      await card.locator('.act.stop').click()
      const stops = (await card.locator('.confirm .danger').boundingBox())!
      // A second tap lands in the same column even if the question moves the row.
      const shared = Math.min(asked.x + asked.width, stops.x + stops.width) - Math.max(asked.x, stops.x)
      expect(shared, width + ' ' + view).toBeLessThanOrEqual(0)
      await card.locator('.confirm button').last().click()
      if (view === 'detail') await page.locator('.back').click()
      if (view === 'full') await page.locator('.tool').first().click()
    }
})

test('full screen fills the display, shows every printer and keeps the controls one step away', async ({
  page,
}) => {
  await page.setViewportSize({ width: 1280, height: 720 })
  await page.locator('.filters button').nth(1).click()
  await expect(page.locator(atlas)).toBeVisible()
  await expect(page.locator('article:not([hidden])')).toHaveCount(2)
  await page.locator('.tool').first().click()
  await expect(page.locator('article:not([hidden])')).toHaveCount(4)
  const app = (await page.locator('.app').boundingBox())!
  // A browser that enters real full screen changes the window height.
  expect(app.height).toBe(await page.evaluate(() => innerHeight))
  for (const tile of await page.locator('article').all()) {
    const box = (await tile.boundingBox())!
    expect(box.y + box.height).toBeLessThanOrEqual(app.y + app.height)
  }
  const card = page.locator(atlas)
  await expect(card.locator('.actions')).toHaveCount(0)
  await card.locator('.toggle').click()
  await card.locator('.act.stop').click()
  // The safe answer takes the focus. Escape would also leave browser full screen.
  await expect(card.locator('.confirm button').last()).toBeFocused()
  await page.keyboard.press('Enter')
  await expect(page.locator('.app')).toHaveAttribute('data-mode', 'full')
  await expect(card.locator('.act.stop')).toBeFocused()
  // A runout replaces the finish time with the problem and its action.
  await card.locator('.toggle').click()
  await stage(page, 6)
  await expect(card.locator('[data-loud]')).toBeVisible()
  await expect(card.locator('.times')).toHaveCount(0)
  await expect(card.locator('.act.primary')).toBeEnabled()
  // Opening a printer returns to the shared display, not to the wall.
  await card.locator('.camera').click()
  await expect(page.locator('.app')).toHaveAttribute('data-mode', 'detail')
  await page.locator('.back').click()
  await expect(page.locator('.app')).toHaveAttribute('data-mode', 'full')
})

test('sixty changes preserve the mounted camera, tab and keyboard focus without live traffic', async ({
  page,
}) => {
  const traffic: string[] = []
  page.on('request', (r) => {
    if (!r.url().startsWith('data:') && r.url() !== file) traffic.push(r.url())
  })
  await page.reload()
  await page.locator(atlas + ' .camera img').evaluate((el) => el.setAttribute('data-first', 'yes'))
  await expect(page.locator(atlas + ' .camera')).toHaveAccessibleDescription(/Ribbed vase.*88.*44/)
  await page.locator(atlas + ' .camera').click()
  const tabs = page.getByRole('tab')
  await tabs.first().focus()
  await page.keyboard.press('End')
  await page.keyboard.press('ArrowLeft')
  await page.evaluate(async () => {
    const select = document.querySelector('select')!
    for (let i = 0; i < 60; i++) {
      select.value = String(i % 11)
      select.dispatchEvent(new Event('change', { bubbles: true }))
      await new Promise((r) => requestAnimationFrame(r))
    }
  })
  await expect(tabs.nth(1)).toBeFocused()
  await expect(tabs.nth(1)).toHaveAttribute('aria-selected', 'true')
  await expect(page.locator(atlas + ' img[data-first]')).toHaveCount(1)
  const pico = page.locator('.switcher button').nth(1)
  await pico.focus()
  await pico.press('Enter')
  await expect(pico).toBeFocused()
  await expect(page.locator('.switcher button').first()).toHaveAccessibleName(/Atlas.*44%/)
  const atlasButton = page.locator('.switcher button').first()
  // Reproduce a pointer switch without implicit focus on the clicked button.
  await page.locator('.back').focus()
  await atlasButton.evaluate((button: HTMLButtonElement) => button.click())
  await expect(atlasButton).toBeFocused()
  await page.keyboard.press('Escape')
  await expect(page.locator(atlas + ' .camera')).toBeFocused()
  await page.locator('.tool').first().click()
  await expect(page.locator(atlas + ' img[data-first]')).toHaveCount(1)
  expect(traffic).toEqual([])
})

test('inspecting a spool never changes the active feeder', async ({ page }) => {
  await page.locator(atlas + ' .camera').click()
  const rings = page.locator(atlas + ' .ring')
  await expect(rings).toHaveCount(8)
  await expect(rings.first()).toHaveClass(/active/)
  await expect(rings.first()).toHaveAttribute('aria-pressed', 'true')
  await rings.nth(6).press('Enter')
  await stage(page, 6)
  await expect(rings.nth(1)).toHaveClass(/active.*fault/)
  await expect(rings.nth(6)).toHaveAttribute('aria-pressed', 'true')
})

test('problems open without sending; stop needs one confirmation', async ({ page }) => {
  const card = page.locator(atlas)
  await stage(page, 6)
  await card.locator('.issue').tap()
  await expect(page.locator('dialog')).toBeVisible()
  await page.keyboard.press('Escape')
  await expect(page.locator('dialog')).toHaveCount(0)
  await stage(page, 7)
  await card.locator('.motion').tap()
  await expect(card).toHaveAttribute('data-state', 'Printing')
  await card.locator('.act.stop').tap()
  await page.keyboard.press('Escape')
  await expect(card.locator('.confirm')).toHaveCount(0)
  await expect(card.locator('.act.stop')).toBeFocused()
  await card.locator('.act.stop').tap()
  await card.locator('.confirm .danger').tap()
  await expect(card).toHaveAttribute('data-state', 'Canceled')
  await card.locator('.camera').tap()
  await mode(page, 8)
  await expect(page.locator('.back')).toHaveCount(0)
})

test('manual ordering persists, automatic sorting freezes and alerts override filters', async ({ page }) => {
  const first = page.locator('article').first()
  await page.locator('.grip').first().press('ArrowRight')
  await expect(first).toHaveAttribute('data-serial', 'SIM-PICO')
  await page.reload()
  await expect(first).toHaveAttribute('data-serial', 'SIM-PICO')
  await page.locator('.tool').last().click()
  await page.getByRole('switch').check()
  await page.keyboard.press('Escape')
  await expect(first).toHaveAttribute('data-serial', 'SIM-ATLAS')
  await expect(page.locator('.grip')).toHaveCount(0)
  // Nova becomes the only print, but the focused grid keeps its order.
  await page.locator(atlas + ' .camera').focus()
  await page.evaluate(() => {
    const select = document.querySelector('select')!
    select.value = '0'
    select.dispatchEvent(new Event('change', { bubbles: true }))
  })
  await expect(page.locator(atlas)).toHaveAttribute('data-state', 'Idle')
  await expect(first).toHaveAttribute('data-serial', 'SIM-ATLAS')
  await mode(page, 2)
  await expect(page.locator('.notices .emergency')).toBeVisible()
  await page.locator('.filters button').last().click()
  await expect(page.locator(atlas)).toBeHidden()
  await expect(page.locator('.notices .emergency')).toBeVisible()
})

test('grip commits a pointer drag to the saved order', async ({ page, browserName }) => {
  const grip = page.locator('.grip').first()
  const start = (await grip.boundingBox())!
  const end = (await page.locator('.camera').nth(1).boundingBox())!
  const x = start.x + 20,
    y = start.y + 20
  const target = end.x + end.width / 2
  await page.mouse.move(x, y)
  await page.mouse.down()
  await page.mouse.move(target, end.y + 90, { steps: 24 })
  // Drop only once the destination is selected, not before the next layout frame.
  await expect(page.locator('article').first()).toHaveAttribute('data-serial', 'SIM-PICO')
  await page.mouse.up()
  await expect(page.locator('article').first()).toHaveAttribute('data-serial', 'SIM-PICO')
  await page.reload()
  await expect(page.locator('article').first()).toHaveAttribute('data-serial', 'SIM-PICO')
  if (browserName !== 'chromium') return
  // The Playwright touchscreen API only provides taps. Use Chromium's touch input for the reverse drag.
  const session = await page.context().newCDPSession(page)
  await session.send('Input.dispatchTouchEvent', { type: 'touchStart', touchPoints: [{ x, y }] })
  for (let i = 1; i <= 12; i++) {
    await session.send('Input.dispatchTouchEvent', {
      type: 'touchMove',
      touchPoints: [{ x: x + ((target - x) * i) / 12, y }],
    })
    // A finger moves across rendered frames. The sorter measures the new layout between them.
    await page.evaluate(() => new Promise((r) => requestAnimationFrame(r)))
  }
  await expect(page.locator('article').first()).toHaveAttribute('data-serial', 'SIM-ATLAS')
  await session.send('Input.dispatchTouchEvent', { type: 'touchEnd', touchPoints: [] })
  await expect(page.locator('article')).toHaveCount(4)
  await expect(page.locator('article').first()).toHaveAttribute('data-serial', 'SIM-ATLAS')
})

test('lamp, speed and monitoring stay scoped to one printer', async ({ page }) => {
  const card = page.locator(atlas)
  const lamp = card.locator('button.light')
  await lamp.tap()
  await expect(lamp).toHaveAttribute('aria-pressed', 'false')
  await card.locator('.speed select').selectOption('sport')
  await expect(card.locator('.speed select')).toHaveValue('sport')
  await card.locator('.camera').click()
  const monitoring = page.getByRole('switch')
  await monitoring.click()
  await expect(monitoring).not.toBeChecked()
  await expect(monitoring).toBeEnabled()
  await page.locator('.switcher button').nth(2).tap()
  await expect(page.locator('article:not([hidden]) .speed select')).toHaveValue('ludicrous')
})

test('enlarged text stays reachable and stale printers offer no controls', async ({ page }) => {
  await page.setViewportSize({ width: 320, height: 800 })
  await page.evaluate(() => (document.documentElement.style.fontSize = '200%'))
  for (const step of [4, 6, 7]) {
    await stage(page, step)
    expect(await overflow(page)).toBe(0)
  }
  await page.locator(atlas + ' .camera').click()
  for (const tab of await page.getByRole('tab').all()) {
    await tab.click()
    expect(await overflow(page)).toBe(0)
  }
  await page.locator('.back').click()
  await mode(page, 1)
  for (const control of await page.locator(atlas + ' .actions :is(button, select)').all())
    await expect(control).toBeDisabled()
})
