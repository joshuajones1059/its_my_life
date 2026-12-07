import { strict as assert } from "node:assert";
import { mkdir, readFile } from "node:fs/promises";
import { createRequire } from "node:module";
import { after, before, test } from "node:test";
import { pathToFileURL } from "node:url";
import { gunzipSync } from "node:zlib";

const require = createRequire(import.meta.url);
const { chromium } = require(process.env.PULSE_PLAYWRIGHT || "playwright");
const base = process.env.PULSE_URL || "http://127.0.0.1:4173";
const snapshots = process.env.PULSE_SCREENSHOTS;
const portable = process.env.PULSE_PORTABLE;
let fixedDate;
let firstDate;
let browser;
let fixtures;

before(async () => {
  browser = await chromium.launch(process.env.PULSE_CHROME ? { executablePath: process.env.PULSE_CHROME } : {});
  if (snapshots) await mkdir(snapshots, { recursive: true });
  if (portable) {
    const html = await readFile(portable, "utf8");
    const bytes = html.match(/window\.__PULSE_EMBEDDED__="([A-Za-z0-9+/=]+)"/)[1];
    fixtures = JSON.parse(gunzipSync(Buffer.from(bytes, "base64")).toString());
    const dates = Object.keys(fixtures);
    firstDate = dates[0];
    fixedDate = dates[55];
  }
});

after(async () => browser?.close());

async function screenshot(page, name) {
  if (snapshots) await page.screenshot({ path: snapshots + "/" + name, fullPage: true, animations: "disabled" });
}

function fixture(view = fixedDate) {
  const data = fixtures[view];
  return data && firstDate <= view && view <= fixedDate
    ? { ...data, oldestView: firstDate, latestView: fixedDate }
    : null;
}

function earlierThan(date, days) {
  const utc = new Date(date + "T12:00:00Z");
  utc.setUTCDate(utc.getUTCDate() - days);
  return utc.toISOString().slice(0, 10);
}

async function setupPage(page) {
  if (!fixtures) return;
  await page.route(base + "/**", async route => {
    const url = new URL(route.request().url());
    if (url.pathname === "/api/v1/dashboard") {
      const json = fixture(url.searchParams.get("view") ?? undefined);
      await route.fulfill(json ? { json } : { status: 400, json: { detail: "Invalid date." } });
    } else if (url.pathname === "/" || url.pathname.startsWith("/assets/")) {
      await route.fulfill({ path: "dist" + (url.pathname === "/" ? "/index.html" : url.pathname) });
    } else {
      await route.fulfill({ status: 404 });
    }
  });
}

async function getDashboard(page) {
  return fixtures ? fixture() : (await page.request.get(base + "/api/v1/dashboard")).json();
}

test("desktop compares real coverage, explores a gap, filters cost and navigates", async () => {
  const page = await browser.newPage({ viewport: { width: 1440, height: 1050 }, timezoneId: "America/Los_Angeles" });
  try {
    const errors = [];
    page.on("pageerror", error => errors.push(error.message));
    await setupPage(page);
    await page.goto(base);
    await page.getByRole("heading", { name: "Daily usage" }).waitFor();
    const data = await getDashboard(page);
    const date = page.getByLabel(/Viewing date/);
    assert.equal(await date.inputValue(), data.latestView);
    assert.equal(await page.locator(".day-button").count(), 7);
    assert.equal(await page.locator(".summary .metric-label").allTextContents().then(items => items[0]), "Recent usage");
    assert.equal(await page.locator(".summary .metric-label").allTextContents().then(items => items[1]), "Prior usage");
    const recent = page.locator(".summary .metric").nth(0);
    assert.match(await recent.innerText(), /Partial/);
    const price = new Intl.NumberFormat("en-US", { style: "currency", currency: "USD" }).format(data.recent.wh * data.assumptions.rateCents / 100000);
    assert.match(await page.locator(".summary .metric").nth(3).innerText(), new RegExp(price.replace(/[$.]/g, "\\$&")));
    assert.match(await page.locator("#interval-value").innerText(), /Missing reading/);
    const gapIndex = Number(await page.getByRole("slider").inputValue());
    assert.ok(gapIndex >= 0);
    await screenshot(page, "pulse-atlas-desktop.png");
    const slider = page.getByRole("slider", { name: "Explore intervals" });
    await slider.press("Home");
    assert.match(await page.locator("#interval-value").innerText(), /00:00 E[DS]T/);
    await slider.press("ArrowRight");
    assert.match(await page.locator("#interval-value").innerText(), /00:15 E[DS]T/);
    await page.locator(".day-button").nth(6).press("Enter");
    assert.equal(await page.locator(".day-button").nth(6).getAttribute("aria-pressed"), "true");
    await page.getByRole("button", { name: /^Prior ·/ }).click();
    assert.equal(await page.getByRole("button", { name: /^Prior ·/ }).getAttribute("aria-pressed"), "true");
    await page.getByText("Cost", { exact: true }).click();
    assert.match(await page.locator(".daily-ticks").innerText(), /\$/);
    await page.getByRole("button", { name: "Earlier week" }).click();
    await page.waitForFunction(earlier => document.querySelector("#view-date").value === earlier, earlierThan(data.latestView, 7));
    const custom = earlierThan(data.latestView, 11);
    await date.fill(custom);
    await page.waitForFunction(earlier => document.querySelector("#view-date").value === earlier, custom);
    await page.getByRole("button", { name: "Latest", exact: true }).click();
    await page.waitForFunction(newest => document.querySelector("#view-date").value === newest, data.latestView);
    if (!fixtures) {
      const rejected = await page.request.get(base + "/api/v1/dashboard?view=1900-01-01");
      assert.equal(rejected.status(), 400);
    }
    assert.deepEqual(errors, []);
  } finally {
    await page.close();
  }
});

test("mobile fits narrow screens and persists the selected theme", async () => {
  const page = await browser.newPage({
    viewport: { width: 390, height: 844 }, isMobile: true, hasTouch: true, deviceScaleFactor: 1,
  });
  try {
    await setupPage(page);
    await page.goto(base);
    await page.getByRole("heading", { name: "15-minute detail" }).waitFor();
    const fits = () => page.evaluate(() => document.documentElement.scrollWidth <= window.innerWidth);
    assert.equal(await fits(), true);
    await screenshot(page, "pulse-atlas-mobile.png");
    await page.locator(".day-button").nth(2).tap();
    assert.equal(await page.locator(".day-button").nth(2).getAttribute("aria-pressed"), "true");
    await page.getByRole("link", { name: "Intervals", exact: true }).tap();
    assert.match(page.url(), /#intervals$/);
    await page.getByRole("button", { name: "Switch to light theme" }).tap();
    await page.reload();
    await page.getByRole("heading", { name: "Daily usage" }).waitFor();
    assert.equal(await page.locator("html").getAttribute("data-theme"), "light");
    await page.waitForFunction(() => {
      const intervals = document.querySelector("#intervals").getBoundingClientRect();
      return intervals.top >= 0 && intervals.top < 200;
    });
    await page.getByRole("link", { name: "Overview", exact: true }).tap();
    await screenshot(page, "pulse-atlas-mobile-light.png");
    await page.setViewportSize({ width: 320, height: 700 });
    assert.equal(await fits(), true);
  } finally {
    await page.close();
  }
});

test("loading, failure, retry and empty states are distinct", async () => {
  const page = await browser.newPage();
  const api = "**/api/v1/dashboard";
  let allowResponse;
  const pending = new Promise(resolve => { allowResponse = resolve; });
  try {
    const payload = structuredClone(await getDashboard(page));
    await setupPage(page);
    await page.route(api, async route => {
      await pending;
      await route.fulfill({ status: 503, json: {} });
    });
    await page.goto(base);
    await page.getByText("Loading electricity readings…", { exact: true }).last().waitFor();
    allowResponse();
    await page.getByRole("alert").waitFor();
    await page.unroute(api);
    for (const side of ["recent", "prior"]) {
      Object.assign(payload[side], { wh: null, recorded: 0 });
      for (const day of payload.days) {
        Object.assign(day[side], { wh: null, recorded: 0 });
        for (const slot of day[side].slots) slot.wh = null;
      }
    }
    for (const band of Object.values(payload.bands)) Object.assign(band, { wh: null, recorded: 0 });
    const emptyComparison = { matched: 0, deltaWh: null, percent: null, recentWh: null, priorWh: null };
    Object.assign(payload.comparison, emptyComparison);
    for (const day of payload.days) {
      Object.assign(day.comparison, emptyComparison);
      Object.assign(day.typical, { wh: null, samples: 0 });
    }
    await page.route(api, route => route.fulfill({ json: payload }));
    await page.getByRole("button", { name: "Try again" }).click();
    await page.getByText("No readings are available in either period.").waitFor();
    await page.getByText("No readings for this day.").waitFor();
    assert.equal(await page.locator(".bar").count(), 0);
    assert.equal(await page.locator(".band-track").count(), 0);
    assert.doesNotMatch(await page.locator(".bands").innerText(), /0%/);
  } finally {
    allowResponse();
    await page.close();
  }
});

test("a missing band does not produce a zero or full usage share", async () => {
  const page = await browser.newPage();
  try {
    const payload = structuredClone(await getDashboard(page));
    await setupPage(page);
    Object.assign(payload.bands.peak, { wh: null, recorded: 0 });
    await page.route("**/api/v1/dashboard", route => route.fulfill({ json: payload }));
    await page.goto(base);
    await page.getByRole("heading", { name: "When you use energy" }).waitFor();
    assert.equal(await page.locator(".band-track").count(), 0);
    assert.match(await page.locator(".bands .band-line").first().innerText(), /Peak\s+—/);
  } finally {
    await page.close();
  }
});

test("standalone preview opens from disk and navigates without HTTP", { skip: !portable }, async () => {
  const page = await browser.newPage({ viewport: { width: 1440, height: 1050 } });
  try {
    const httpRequests = [];
    page.on("request", request => { if (/^https?:/.test(request.url())) httpRequests.push(request.url()); });
    await page.clock.setFixedTime(new Date(fixedDate + "T18:00:00Z"));
    await page.goto(pathToFileURL(portable).href);
    await page.getByRole("heading", { name: "Daily usage" }).waitFor();
    const date = page.getByLabel(/Viewing date/);
    assert.equal(await date.inputValue(), fixedDate);
    await page.getByRole("button", { name: "Earlier week" }).click();
    await page.waitForFunction(earlier => document.querySelector("#view-date").value === earlier, earlierThan(fixedDate, 7));
    assert.deepEqual(httpRequests, []);
  } finally {
    await page.close();
  }
});
