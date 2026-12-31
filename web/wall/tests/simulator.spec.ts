// Protect wall geometry, camera identity and input targeting across simulated updates.
// Changing tab, feeder or card size must not retarget the active slot or hide trends.
// Selector tests cannot detect DOM replacement, keyboard focus loss or external requests.
import { expect, test, type Page } from '@playwright/test'
import { pathToFileURL } from 'node:url'

const file = pathToFileURL(process.cwd() + '/dist/simulator.html').href
const atlas = 'article[data-serial="SIM-ATLAS"]'
const stage = (page: Page, i: number) => page.locator('.transport select').first().selectOption(String(i))
const mode = (page: Page, i: number) => page.locator('.transport select').last().selectOption({ index: i })

test.beforeEach(async ({ page }) => {
  page.on('pageerror', (error) => {
    throw error
  })
  await page.goto(file)
  await page.evaluate(() => document.fonts.ready)
})

test('eleven states keep camera, context, readings and actions aligned', async ({ page }) => {
  test.setTimeout(90000)
  for (const [width, count] of [
    [320, 1],
    [360, 1],
    [390, 1],
    [430, 1],
    [656, 2],
    [728, 2],
    [936, 2],
    [1280, 4],
    [1920, 6],
  ]) {
    await page.setViewportSize({ width, height: 900 })
    await page.emulateMedia({ colorScheme: width % 3 ? 'dark' : 'light' })
    expect(
      await page
        .locator('.gridwall')
        .evaluate((e) => getComputedStyle(e).gridTemplateColumns.split(' ').length),
    ).toBe(count)
    for (const focus of [false, true]) {
      if (focus) await page.locator(atlas + ' .camera').tap()
      const result = await page.evaluate(async () => {
        const select = document.querySelector('select')!
        const card = document.querySelector('article')!
        const sizes: number[][] = []
        for (let i = 0; i < 11; i++) {
          select.value = String(i)
          select.dispatchEvent(new Event('change', { bubbles: true }))
          await new Promise((r) => requestAnimationFrame(r))
          const top = card.getBoundingClientRect().top
          sizes.push(
            ['.rack', '.camera', '.context', '.readings', '.actions', '.primary', '.speed'].flatMap((s) => {
              const box = card.querySelector(s)!.getBoundingClientRect()
              return [box.y - top, box.x, box.height, box.width]
            }),
          )
        }
        return {
          delta: sizes.flatMap((row, i) => (row.some((v, j) => Math.abs(v - sizes[0][j]) > 1) ? [i] : [])),
          overflow: document.documentElement.scrollWidth - innerWidth,
        }
      })
      expect(result, width + ' focus=' + focus).toEqual({ delta: [], overflow: 0 })
      if (focus) await page.locator('.back').tap()
    }
  }
})

test('Printer charts, compact arrows and rack inspection stay independent of the reported feeder', async ({
  page,
}) => {
  await page.setViewportSize({ width: 390, height: 900 })
  const card = page.locator(atlas)
  const rack = card.locator('.rack')
  const active = rack.locator('.bay').first()
  const tray = rack.locator('.bay').nth(6)
  await expect(rack.locator('.bay')).toHaveCount(8)
  await expect(active).toHaveAccessibleName(/^Atlas,/)
  await expect(active).toHaveClass(/feeding/)
  await expect(active.locator('.led')).toHaveCSS('animation-name', 'none')
  await expect(card.locator('.readings .mc-root')).toHaveCount(2)
  await page.setViewportSize({ width: 320, height: 900 })
  await expect(card.locator('[data-meter=Chamber] .direction')).toBeVisible()
  await expect(card.locator('.readings .spark').first()).toBeHidden()
  await expect(card.locator('.readings small').first()).toBeVisible()
  await expect(card.locator('.readings small').nth(1)).toBeVisible()
  await tray.press('Enter')
  await expect(page.getByRole('tab').nth(2)).toBeFocused()
  await expect(page.locator('[role=tabpanel] h2').first()).toBeInViewport()
  await expect(page.locator('.spools button').nth(6)).toHaveAttribute('aria-pressed', 'true')
  await expect(active).toHaveClass(/feeding/)
  await stage(page, 6)
  await expect(rack.locator('.bay').nth(1)).toHaveClass(/feeding alarm/)
  await expect(tray).toHaveAttribute('aria-pressed', 'true')
  await page.keyboard.press('Escape')
  await expect(tray).toBeFocused()
  await card.locator('.camera').click()
  await expect(page.getByRole('tab').first()).toHaveAttribute('aria-selected', 'true')
  await page.getByRole('tab').last().click()
  await card.locator('.camera').click()
  await expect(page.locator('.curve .mc-root')).toHaveCount(4)
  await stage(page, 2)
  await expect(card.locator('.readings .heatTrack i')).toHaveCount(2)
  await expect(card.locator('.curve .heatTrack i')).toHaveCount(2)
  const chamber = card.locator('[data-meter=Chamber] .direction')
  await expect(chamber).toHaveAttribute('data-direction', 'Rising')
  await stage(page, 9)
  await expect(chamber).toHaveAttribute('data-direction', 'Falling')
  await card.locator('.primary').click()
  await expect(page.getByRole('tab').nth(1)).toHaveAttribute('aria-selected', 'true')
})

test('sixty changes preserve the mounted camera, tab and keyboard focus without live traffic', async ({
  page,
}) => {
  const traffic: string[] = []
  page.on('request', (r) => {
    if (!r.url().startsWith('data:') && r.url() !== file) traffic.push(r.url())
  })
  await page.reload()
  await page.evaluate(() => document.querySelector('img')!.setAttribute('data-first', 'yes'))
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
  await expect(tabs.nth(3)).toBeFocused()
  await expect(page.locator(atlas + ' .printed')).toHaveCSS('transition-duration', '0s')
  await expect(page.locator(atlas + ' img[data-first]')).toHaveCount(1)
  const pico = page.locator('.rail button').nth(1)
  await pico.focus()
  await pico.press('Enter')
  await expect(pico).toBeFocused()
  await expect(page.locator('.rail button').first()).toHaveAccessibleName(/Atlas.*44%/)
  await expect(tabs.first()).toHaveAttribute('aria-selected', 'true')
  const atlasButton = page.locator('.rail button').first()
  // Reproduce a pointer switch without implicit focus on the clicked button.
  await page.locator('.back').focus()
  await atlasButton.evaluate((button: HTMLButtonElement) => button.click())
  await expect(atlasButton).toBeFocused()
  await expect(tabs.nth(3)).toHaveAttribute('aria-selected', 'true')
  await page.keyboard.press('Escape')
  await expect(page.locator(atlas + ' .camera')).toBeFocused()
  expect(traffic).toEqual([])
})

test('issue and stop dialogs cancel without sending; stop needs one confirmation', async ({ page }) => {
  const card = page.locator(atlas)
  await stage(page, 6)
  await card.locator('.primary').tap()
  await expect(page.locator('dialog')).toBeVisible()
  await page.keyboard.press('Escape')
  await stage(page, 7)
  await card.locator('.primary').tap()
  await expect(card.locator('.panel')).toHaveAttribute('data-state', 'Printing')
  await card.locator('.camera').tap()
  await card.locator('.danger').tap()
  await page.keyboard.press('Escape')
  await expect(card.locator('.danger')).toBeEnabled()
  await card.locator('.danger').tap()
  await page.locator('dialog button').last().tap()
  await expect(card.locator('.panel')).toHaveAttribute('data-state', 'Canceled')
  await mode(page, 8)
  await expect(page.locator('.back')).toHaveCount(0)
})

test('manual ordering persists, auto-arrange freezes and alerts override filters', async ({ page }) => {
  const first = page.locator('article').first()
  await page.locator('.grip').first().press('ArrowRight')
  await expect(first).toHaveAttribute('data-serial', 'SIM-PICO')
  await page.reload()
  await expect(first).toHaveAttribute('data-serial', 'SIM-PICO')
  await page.getByRole('switch').check()
  await expect(first).toHaveAttribute('data-serial', 'SIM-ECHO')
  await page.locator(atlas + ' .camera').focus()
  await page.evaluate(() => {
    const select = document.querySelectorAll('select')[1]
    select.selectedIndex = 2
    select.dispatchEvent(new Event('change', { bubbles: true }))
  })
  await expect(page.locator('.emergency')).toBeVisible()
  await expect(first).toHaveAttribute('data-serial', 'SIM-ECHO')
  await page.locator('.filters button').nth(5).click()
  await expect(page.locator('.emergency')).toBeVisible()
  await expect(first).toHaveAttribute('data-serial', 'SIM-ATLAS')
  await expect(page.locator(atlas)).toBeHidden()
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
  }
  await expect(page.locator('article').first()).toHaveAttribute('data-serial', 'SIM-ATLAS')
  await session.send('Input.dispatchTouchEvent', { type: 'touchEnd', touchPoints: [] })
  await expect(page.locator('article')).toHaveCount(4)
  await expect(page.locator('article').first()).toHaveAttribute('data-serial', 'SIM-ATLAS')
})

test('lamp, speed and monitoring stay scoped to one printer', async ({ page }) => {
  const card = page.locator(atlas)
  const lamp = card.getByRole('button', { name: 'Atlas light' })
  await lamp.tap()
  await expect(lamp).toHaveAttribute('aria-pressed', 'false')
  await card.locator('select').selectOption('sport')
  await expect(card.locator('.speed span')).toHaveText('sport')
  await card.locator('.camera').click()
  await page.getByRole('tab').nth(3).click()
  const monitoring = page.getByRole('checkbox')
  await monitoring.click()
  await expect(monitoring).not.toBeChecked()
  await expect(monitoring).toBeEnabled()
  await page.locator('.rail button').nth(2).tap()
  await expect(page.locator('article:not([hidden]) .speed select')).toHaveValue('ludicrous')
})

test('text scaling, narrow inspector and unavailable controls', async ({ page }) => {
  await page.setViewportSize({ width: 320, height: 800 })
  await page.evaluate(() => (document.documentElement.style.fontSize = '200%'))
  await page.locator(atlas + ' .camera').click()
  await expect(page.locator(atlas + ' .readings dt')).toHaveCount(4)
  for (const step of [4, 6, 7]) {
    await stage(page, step)
    expect(
      await page.locator(atlas + ' .panel').evaluate((el) =>
        Array.from(el.querySelectorAll('dt,dd,.speed,.actions button,.band'))
          .filter((x) => x.scrollWidth > x.clientWidth + 1)
          .map((x) => x.className),
      ),
    ).toEqual([])
  }
  await page.locator('.back').click()
  await mode(page, 1)
  await expect(page.locator(atlas + ' .speed select')).toBeDisabled()
  await page.locator(atlas + ' .camera').click()
  for (const tab of await page.getByRole('tab').all()) {
    await tab.click()
    expect(await page.evaluate(() => document.documentElement.scrollWidth - innerWidth)).toBe(0)
  }
})
