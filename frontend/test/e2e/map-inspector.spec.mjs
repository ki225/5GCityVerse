import { test, expect } from '@playwright/test'
import { readFileSync } from 'node:fs'
import { clickCityObject } from '../helpers/city-map.mjs'

const fixture = JSON.parse(readFileSync(new URL('../fixtures/city.json', import.meta.url), 'utf8'))

test('map component cards preserve the experiment pane and its unsent intent', async ({ page }) => {
  const errors = [], writes = []
  page.on('pageerror', e => errors.push(e.message))
  await page.routeWebSocket(/\/ws(?:\?|$)/, ws => ws.onMessage(() => {}))
  await page.route('**/*', route => {
    const path = new URL(route.request().url()).pathname
    if (!/^\/(api|free5gc|network|metrics|health)(\/|$)/.test(path)) return route.continue()
    if (route.request().method() !== 'GET') writes.push(path)
    const data = {
      '/api/onprem/bootstrap': { state: 'ready', stage: null, message: 'Explicit UI fixture', retryable: false },
      '/api/onprem/service-profiles': fixture.services,
      '/api/onprem/scenario-rounds/current': fixture.round,
      '/api/capabilities': fixture.formalCapabilities,
      '/api/intents': { items: [] },
    }[path]
    return route.fulfill({ status: data ? 200 : 503, json: data ?? { error: 'Explicit unavailable observation fixture' } })
  })
  await page.goto('/')
  await clickCityObject(page, 'home-0')
  const demand = page.getByTestId('city-demand-card')
  await demand.getByLabel('需求 UE 數量', { exact: true }).fill('2')
  await demand.getByRole('button', { name: '儲存需求', exact: true }).click()
  await page.keyboard.press('Escape')
  await page.getByRole('button', { name: '下一步：意圖與啟動', exact: true }).click()
  await page.locator('#city-service-intent').fill('保留未提交的服務意圖')
  const right = page.locator('.city-flow-panel')
  const before = await right.innerText()
  for (const id of ['edge-sw', 'central', 'distributed', 'gnb-0-0']) {
    await page.locator(`[data-lamp-id="${id}"]`).click()
    const inspector = page.getByTestId('city-map-inspector')
    await expect(inspector).toHaveAttribute('aria-hidden', 'false')
    await expect(page.getByTestId('city-network-map').getByTestId('city-monitor-panel')).toBeVisible()
    await expect(right.getByTestId('city-monitor-panel')).toHaveCount(0)
    expect(await right.innerText()).toBe(before)
    await expect(page.locator('#city-service-intent')).toHaveValue('保留未提交的服務意圖')
    await expect(right.locator('[aria-current=step]')).toContainText('意圖與啟動')
    await page.keyboard.press('Escape')
    await expect(inspector).toHaveAttribute('aria-hidden', 'true')
    await expect.poll(() => page.locator('canvas').evaluate(e => new DOMMatrix(getComputedStyle(e).transform).m41)).toBe(0)
  }
  expect(errors).toEqual([])
  expect(writes).toEqual([])
})
