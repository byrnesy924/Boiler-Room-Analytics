import AxeBuilder from '@axe-core/playwright';
import { expect, type Page, test } from '@playwright/test';
import { samplePayload } from '../src/testing/sampleGraph';

// Stub the graph file with the small fixture so tests don't depend on the real export.
async function stubGraph(page: Page, status = 200) {
  await page.route('**/data/graph.v1.json', (route) =>
    status === 200
      ? route.fulfill({ json: samplePayload() })
      : route.fulfill({ status, body: 'boom' }),
  );
}

const search = (page: Page) => page.getByRole('combobox', { name: 'Search artists' });
const panelHeading = (page: Page) =>
  page.getByRole('complementary').getByRole('heading', { level: 2 });

test.beforeEach(async ({ page }) => {
  await stubGraph(page);
});

test('keyboard only: search, select, follow a neighbour, close', async ({ page }) => {
  await page.goto('/');
  await expect(page.getByText('4 artists · 4 connections')).toBeVisible();
  // The header counts appear before the lazy graph chunk; wait for the search box itself.
  await expect(search(page)).toBeVisible();

  await page.keyboard.press('Tab');
  await expect(search(page)).toBeFocused();
  await page.keyboard.type('joy');
  await page.keyboard.press('ArrowDown');
  await page.keyboard.press('Enter');

  await expect(panelHeading(page)).toHaveText('Joy Orbison');
  await expect(panelHeading(page)).toBeFocused();
  await expect(page).toHaveURL(/\?node=Joy\+Orbison$/);
  await expect(page.getByText('Selected Joy Orbison, 2 connected artists.')).toBeAttached();

  // Neighbour lists are grouped by relation; follow one with the keyboard.
  const remixed = page.getByRole('region', { name: /^Remixed \(/ });
  await remixed.getByRole('button', { name: 'Skream' }).focus();
  await page.keyboard.press('Enter');
  await expect(panelHeading(page)).toHaveText('Skream');

  await page.keyboard.press('Escape');
  await expect(page.getByRole('complementary')).toHaveCount(0);
  await expect(search(page)).toBeFocused();
  await expect(page).toHaveURL(/\/$/);
});

test('deep link opens the details panel; unknown ids are dropped', async ({ page }) => {
  await page.goto('/?node=Bj%C3%B6rk');
  await expect(panelHeading(page)).toHaveText('Björk');
  await expect(page.getByText('Back to back with')).toBeVisible();

  await page.goto('/?node=Nobody');
  await expect(page.getByText('4 artists · 4 connections')).toBeVisible();
  await expect(page.getByRole('complementary')).toHaveCount(0);
  await expect(page).toHaveURL(/\/$/);
});

test('search ignores accents and says when nothing matches', async ({ page }) => {
  await page.goto('/');
  await search(page).fill('bjork');
  await expect(page.getByRole('option')).toHaveText(['Björk']);
  await search(page).fill('zzz');
  await expect(page.getByText('No artists match “zzz”')).toBeVisible();
});

test('no axe violations, with and without the panel', async ({ page }) => {
  await page.goto('/');
  await expect(search(page)).toBeVisible();
  expect((await new AxeBuilder({ page }).analyze()).violations).toEqual([]);

  await page.goto('/?node=Ben%20UFO');
  await expect(panelHeading(page)).toHaveText('Ben UFO');
  expect((await new AxeBuilder({ page }).analyze()).violations).toEqual([]);
});

test('a failed graph request shows the error with Retry', async ({ page }) => {
  await page.unrouteAll();
  await stubGraph(page, 500);
  await page.goto('/');
  await expect(page.getByRole('alert')).toContainText('HTTP 500');
  await expect(page.getByRole('button', { name: 'Retry' })).toBeVisible();
});
