import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { once } from "node:events";
import { mkdtemp, readFile, rm, utimes, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { DatabaseSync } from "node:sqlite";
import { after, before, test } from "node:test";
import { chromium } from "playwright";

let browser, server, directory, base;

before(async () => {
  directory = await mkdtemp(join(tmpdir(), "pulse-private-browser-"));
  server = spawn(process.env.PULSE_PYTHON || "python", [
    "-m", "uvicorn", "private_browser_fixture:app", "--app-dir", "tests",
    "--host", "127.0.0.1", "--port", "0", "--no-use-colors",
  ], {
    env: { ...process.env, PULSE_BROWSER_TMP: directory },
    stdio: ["ignore", "ignore", "pipe"],
  });
  base = await new Promise((resolve, reject) => {
    let output = "";
    const timeout = setTimeout(() => reject(new Error(output || "Private fixture did not start")), 10000);
    server.once("error", error => { clearTimeout(timeout); reject(error); });
    server.once("exit", code => { clearTimeout(timeout); reject(new Error(`Private fixture exited (${code})\n${output}`)); });
    server.stderr.on("data", chunk => {
      output += chunk;
      const url = output.match(/running on (http:\/\/127\.0\.0\.1:\d+)/)?.[1];
      if (url) { clearTimeout(timeout); resolve(url); }
    });
  });
  browser = await chromium.launch(process.env.PULSE_CHROME ? { executablePath: process.env.PULSE_CHROME } : {});
});

after(async () => {
  try {
    await browser?.close();
  } finally {
    if (server?.pid && server.exitCode === null && server.signalCode === null) {
      const exited = once(server, "exit");
      server.kill();
      await exited;
    }
    if (directory) await rm(directory, { recursive: true, force: true });
  }
});

async function openPrivate(t) {
  const page = await browser.newPage({ viewport: { width: 390, height: 844 } });
  page.setDefaultTimeout(5000);
  const errors = [];
  page.on("pageerror", error => errors.push(error.message));
  t.after(async () => {
    await page.close();
    assert.deepEqual(errors, []);
  });
  await page.goto(base + "/private");
  await page.getByLabel("Access password").fill("test-fixture-password-only");
  await page.getByRole("button", { name: "Sign in" }).click();
  await page.getByRole("heading", { name: "Thursday, December 10, 2026" }).waitFor();
  const { meters } = await (await page.request.get(base + "/api/private/day")).json();
  const labels = new Map(await Promise.all(meters.map(async ({ id }) => {
    const response = await page.request.get(base + "/api/private/day?day=2026-12-06&meter=" + id);
    const day = await response.json();
    return [day.stats.kwh, id];
  })));
  return { page, full: labels.get("24.00"), short: labels.get("72.00") };
}

const date = page => page.getByLabel("Choose Syracuse date");
const meter = page => page.getByRole("combobox", { name: /^Meter/ });
const interval = page => page.getByLabel("Choose interval");
const pinButton = (page, method) => page.getByRole("button", { name: method === "PUT" ? "Save pin" : "Remove pin" });

async function showDay(page, day, heading, kwh, meterId) {
  if (meterId !== await meter(page).inputValue()) await meter(page).selectOption(meterId);
  await date(page).fill(day);
  await page.getByRole("heading", { name: heading }).waitFor();
  const energy = page.locator(".pa-metrics > div").filter({ hasText: "Recorded energy" });
  await energy.getByText(kwh, { exact: true }).waitFor();
}

async function delayPin(page, method) {
  let started, release;
  const waiting = new Promise(resolve => { started = resolve; });
  const pending = new Promise(resolve => { release = resolve; });
  await page.route("**/api/private/pin", async route => {
    if (route.request().method() === method) {
      started(route.request().postDataJSON());
      await pending;
    }
    await route.continue();
  });
  return { waiting, release };
}

async function pins(page, day, meterId) {
  const response = await page.request.get(base + "/api/private/day?" + new URLSearchParams({ day, meter: meterId }));
  assert.equal(response.status(), 200);
  return (await response.json()).pins;
}

function storedPin(meterId, utc) {
  const db = new DatabaseSync(join(directory, "pins", "pins.sqlite"), { readOnly: true });
  try {
    return db.prepare("SELECT tag, text FROM pins WHERE meter = ? AND utc = ?").get(meterId, utc);
  } finally {
    db.close();
  }
}

test("delayed save writes to its original day without changing the new interval or draft", { timeout: 20000 }, async t => {
  const { page, full } = await openPrivate(t);
  await showDay(page, "2026-12-06", "Sunday, December 6, 2026", "24.00 kWh", full);
  await interval(page).selectOption("2");
  await page.getByRole("textbox", { name: "Note" }).fill("Original day note");
  const gate = await delayPin(page, "PUT");
  try {
    await pinButton(page, "PUT").click();
    assert.deepEqual(await gate.waiting, {
      meter: full, utc: "2026-12-06T05:30:00+00:00", tag: "Personal note", text: "Original day note",
    });
    await showDay(page, "2026-11-29", "Sunday, November 29, 2026", "48.00 kWh", full);
    await interval(page).selectOption("4");
    await page.getByLabel("Tag").selectOption("Laundry");
    await page.getByRole("textbox", { name: "Note" }).fill("New day draft");
    const extraReads = dayRequests(page);
    const saved = page.waitForResponse(response => response.url().endsWith("/pin") && response.request().method() === "PUT");
    gate.release();
    assert.equal((await saved).status(), 200);
    await pinButton(page, "PUT").and(page.locator(":enabled")).waitFor();
    assert.equal(await date(page).inputValue(), "2026-11-29");
    assert.equal(await meter(page).inputValue(), full);
    assert.equal(await interval(page).inputValue(), "4");
    assert.match(await page.locator(".pa-readout").innerText(), /UTC 2026-11-29T06:00:00\+00:00/);
    assert.match(await page.locator(".pa-card > h2").first().innerText(), /November 29, 2026/);
    assert.match(await page.locator(".pa-metrics").innerText(), /48\.00 kWh/);
    assert.equal(await page.getByLabel("Tag").inputValue(), "Laundry");
    assert.equal(await page.getByRole("textbox", { name: "Note" }).inputValue(), "New day draft");
    assert.equal(await page.getByRole("status").innerText(), "");
    assert.deepEqual(extraReads, []);

    await showDay(page, "2026-12-06", "Sunday, December 6, 2026", "24.00 kWh", full);
    await interval(page).selectOption("2");
    assert.equal(await page.getByRole("textbox", { name: "Note" }).inputValue(), "Original day note");
    assert.ok((await pins(page, "2026-12-06", full)).some(pin => pin.text === "Original day note"));
  } finally {
    gate.release();
  }
});

test("delayed removal deletes only the original meter's pin", { timeout: 20000 }, async t => {
  const { page, full, short } = await openPrivate(t);
  await showDay(page, "2026-12-06", "Sunday, December 6, 2026", "24.00 kWh", full);
  await interval(page).selectOption("5");
  await page.getByRole("textbox", { name: "Note" }).fill("Remove from full meter");
  await pinButton(page, "PUT").click();
  await page.getByRole("status").getByText("Pin saved privately.").waitFor();
  const gate = await delayPin(page, "DELETE");
  try {
    await pinButton(page, "DELETE").click();
    const target = await gate.waiting;
    assert.equal(target.meter, full);
    assert.equal(target.utc, "2026-12-06T06:15:00+00:00");
    await meter(page).selectOption(short);
    await page.locator(".pa-metrics").getByText("72.00 kWh", { exact: true }).waitFor();
    await interval(page).selectOption("7");
    await page.getByLabel("Tag").selectOption("Cooking");
    await page.getByRole("textbox", { name: "Note" }).fill("Short meter draft");
    const removed = page.waitForResponse(response => response.url().endsWith("/pin") && response.request().method() === "DELETE");
    gate.release();
    assert.equal((await removed).status(), 200);
    await pinButton(page, "PUT").and(page.locator(":enabled")).waitFor();
    assert.equal(await date(page).inputValue(), "2026-12-06");
    assert.equal(await meter(page).inputValue(), short);
    assert.equal(await interval(page).inputValue(), "7");
    assert.match(await page.locator(".pa-readout").innerText(), /UTC 2026-12-06T06:45:00\+00:00/);
    assert.match(await page.locator(".pa-card > h2").first().innerText(), /December 6, 2026/);
    assert.match(await page.locator(".pa-metrics").innerText(), /72\.00 kWh/);
    assert.equal(await page.getByLabel("Tag").inputValue(), "Cooking");
    assert.equal(await page.getByRole("textbox", { name: "Note" }).inputValue(), "Short meter draft");
    assert.equal(await page.getByRole("status").innerText(), "");
    assert.ok(!(await pins(page, "2026-12-06", full)).some(pin => pin.utc === target.utc));
  } finally {
    gate.release();
  }
});

test("a late post-save refresh cannot replace the destination view", { timeout: 20000 }, async t => {
  const { page, full, short } = await openPrivate(t);
  await showDay(page, "2026-12-06", "Sunday, December 6, 2026", "24.00 kWh", full);
  await interval(page).selectOption("8");
  await page.getByRole("textbox", { name: "Note" }).fill("Saved before navigation");
  let refreshStarted, releaseRefresh;
  const started = new Promise(resolve => { refreshStarted = resolve; });
  const released = new Promise(resolve => { releaseRefresh = resolve; });
  const originalView = new URLSearchParams({ day: "2026-12-06", meter: full });
  await page.route(url => url.pathname === "/api/private/day" && url.search === "?" + originalView, async route => {
    const savedDay = await route.fetch();
    refreshStarted(await savedDay.json());
    await released;
    await route.fulfill({ response: savedDay });
  });

  try {
    await pinButton(page, "PUT").click();
    const saved = await started;
    assert.ok(saved.pins.some(pin => pin.utc === "2026-12-06T07:00:00+00:00" && pin.text === "Saved before navigation"));
    await showDay(page, "2026-12-05", "Saturday, December 5, 2026", "72.00 kWh", short);
    await interval(page).selectOption("9");
    await page.getByLabel("Tag").selectOption("Cooking");
    await page.getByRole("textbox", { name: "Note" }).fill("Destination draft");
    await pinButton(page, "PUT").and(page.locator(":enabled")).waitFor();
    await pinButton(page, "PUT").click();
    await page.getByRole("status").getByText("Pin saved privately.").waitFor();
    assert.equal(storedPin(short, "2026-12-05T07:15:00+00:00")?.text, "Destination draft");
    await page.getByRole("textbox", { name: "Note" }).fill("New destination draft");
    const late = page.waitForResponse(response => new URL(response.url()).search === "?" + originalView);
    releaseRefresh();
    assert.equal(await (await late).finished(), null);
    await page.evaluate(() => new Promise(resolve => requestAnimationFrame(() => requestAnimationFrame(resolve))));
    assert.equal(await date(page).inputValue(), "2026-12-05");
    assert.equal(await meter(page).inputValue(), short);
    assert.equal(await interval(page).inputValue(), "9");
    assert.match(await page.locator(".pa-readout").innerText(), /0\.75 kWh · 3\.00 kW/);
    assert.match(await page.locator(".pa-readout").innerText(), /UTC 2026-12-05T07:15:00\+00:00/);
    assert.match(await page.locator(".pa-card > h2").first().innerText(), /December 5, 2026/);
    assert.match(await page.locator(".pa-metrics").innerText(), /72\.00 kWh/);
    assert.equal(await page.getByLabel("Tag").inputValue(), "Cooking");
    assert.equal(await page.getByRole("textbox", { name: "Note" }).inputValue(), "New destination draft");
    assert.equal(await page.getByRole("status").innerText(), "");
  } finally {
    releaseRefresh();
  }
});

test("returning to the same interval keeps the new draft clear of the earlier save status", { timeout: 20000 }, async t => {
  const { page, full } = await openPrivate(t);
  await showDay(page, "2026-12-06", "Sunday, December 6, 2026", "24.00 kWh", full);
  await interval(page).selectOption("10");
  await page.getByRole("textbox", { name: "Note" }).fill("Submitted note");
  const gate = await delayPin(page, "PUT");

  try {
    await pinButton(page, "PUT").click();
    const target = await gate.waiting;
    await interval(page).selectOption("11");
    await interval(page).selectOption("10");
    await page.getByLabel("Tag").selectOption("Laundry");
    await page.getByRole("textbox", { name: "Note" }).fill("New unsaved draft");
    gate.release();
    await pinButton(page, "PUT").and(page.locator(":enabled")).waitFor();
    const saved = (await pins(page, "2026-12-06", full)).find(pin => pin.utc === target.utc);
    assert.equal(saved?.text, "Submitted note");
    assert.equal(saved?.tag, "Personal note");
    assert.equal(await page.getByLabel("Tag").inputValue(), "Laundry");
    assert.equal(await page.getByRole("textbox", { name: "Note" }).inputValue(), "New unsaved draft");
    assert.equal(await page.getByRole("status").innerText(), "");
  } finally {
    gate.release();
  }
});

for (const dirtyTag of [false, true]) {
  test(`a revisited interval hydrates its untouched note before a tag-only save (${dirtyTag ? "edited tag" : "clean revisit"})`,
    { timeout: 20000 }, async t => {
      const { page, full } = await openPrivate(t);
      await showDay(page, "2026-12-06", "Sunday, December 6, 2026", "24.00 kWh", full);
      const index = dirtyTag ? "13" : "12";
      const note = page.getByRole("textbox", { name: "Note" });
      const tag = page.getByLabel("Tag");
      await interval(page).selectOption(index);
      await note.fill("Previously saved note");
      await pinButton(page, "PUT").click();
      await page.getByRole("status").getByText("Pin saved privately.").waitFor();
      const gate = await delayPin(page, "PUT");
      try {
        await note.fill("Newly saved note");
        await pinButton(page, "PUT").click();
        const { utc } = await gate.waiting;
        await interval(page).selectOption("16");
        await interval(page).selectOption(index);
        assert.equal(await note.inputValue(), "Previously saved note");
        if (dirtyTag) await tag.selectOption("Cooking");

        gate.release();
        await pinButton(page, "PUT").and(page.locator(":enabled")).waitFor();
        assert.equal(storedPin(full, utc)?.text, "Newly saved note");
        const hydratedNote = await note.inputValue();
        assert.equal(await page.getByRole("status").innerText(), "");
        if (dirtyTag) assert.equal(await tag.inputValue(), "Cooking");
        else await tag.selectOption("Cooking");
        await pinButton(page, "PUT").click();
        await page.getByRole("status").getByText("Pin saved privately.").waitFor();
        assert.equal(storedPin(full, utc)?.tag, "Cooking");
        assert.equal(storedPin(full, utc)?.text, "Newly saved note");
        assert.equal(hydratedNote, "Newly saved note");
      } finally {
        gate.release();
      }
    });
}

for (const method of ["PUT", "DELETE"]) {
  test(`a slow day round trip keeps a confirmed ${method} in the loaded day`, { timeout: 20000 }, async t => {
    const { page, full } = await openPrivate(t);
    const originalDay = "2026-12-06";
    const otherDay = "2026-11-29";
    await showDay(page, originalDay, "Sunday, December 6, 2026", "24.00 kWh", full);
    await interval(page).selectOption(method === "PUT" ? "32" : "33");
    const note = page.getByRole("textbox", { name: "Note" });
    const save = pinButton(page, "PUT");
    await note.fill("Original note");
    await save.click();
    await page.getByRole("status").getByText("Pin saved privately.").waitFor();
    await page.getByRole("button", { name: "Refresh", exact: true }).and(page.locator(":enabled")).waitFor();

    const write = await delayPin(page, method);
    let releaseReads;
    const readsHeld = new Promise(resolve => { releaseReads = resolve; });
    const requestedDay = (request, day) => {
      const url = new URL(request.url());
      return url.pathname === "/api/private/day" && url.searchParams.get("day") === day;
    };
    await page.route("**/api/private/day?**", async route => {
      await readsHeld;
      await route.continue();
    });
    try {
      if (method === "PUT") await note.fill("Updated note");
      await pinButton(page, method).click();
      const { utc } = await write.waiting;
      const outbound = page.waitForRequest(request => requestedDay(request, otherDay));
      await date(page).fill(otherDay);
      await outbound;
      assert.equal(await save.isDisabled(), true);

      const committed = page.waitForResponse(response =>
        response.url().endsWith("/pin") && response.request().method() === method);
      write.release();
      const response = await committed;
      assert.equal(response.status(), 200);
      assert.equal(await response.finished(), null);
      await page.evaluate(() => new Promise(resolve => requestAnimationFrame(() => requestAnimationFrame(resolve))));
      const expectedText = method === "PUT" ? "Updated note" : "";
      if (method === "PUT") assert.equal(storedPin(full, utc)?.text, expectedText);
      else assert.equal(storedPin(full, utc), undefined);

      const inbound = page.waitForRequest(request => requestedDay(request, originalDay));
      await date(page).fill(originalDay);
      await inbound;
      await save.and(page.locator(":enabled")).waitFor();
      const visibleText = await note.inputValue();
      await page.getByLabel("Tag").selectOption("Cooking");
      await save.click();
      await page.getByRole("status").getByText("Pin saved privately.").waitFor();
      const stored = storedPin(full, utc);
      assert.equal(stored?.tag, "Cooking");
      assert.equal(stored?.text, expectedText);
      assert.equal(visibleText, expectedText);
    } finally {
      write.release();
      releaseReads();
      await page.unrouteAll({ behavior: "wait" });
    }
  });
}

test("editing in place during and after a save leaves feedback tied to the submitted draft", { timeout: 20000 }, async t => {
  const { page, full } = await openPrivate(t);
  await showDay(page, "2026-12-06", "Sunday, December 6, 2026", "24.00 kWh", full);
  await interval(page).selectOption("17");
  const note = page.getByRole("textbox", { name: "Note" });
  const status = page.getByRole("status");
  await note.fill("Submitted in place");
  const gate = await delayPin(page, "PUT");
  try {
    await pinButton(page, "PUT").click();
    const { utc } = await gate.waiting;
    await note.fill("Edited during save");
    gate.release();
    await pinButton(page, "PUT").and(page.locator(":enabled")).waitFor();
    assert.equal(storedPin(full, utc)?.text, "Submitted in place");
    assert.equal(await note.inputValue(), "Edited during save");
    assert.equal(await status.innerText(), "");

    await pinButton(page, "PUT").click();
    await status.getByText("Pin saved privately.").waitFor();
    assert.equal(storedPin(full, utc)?.text, "Edited during save");
    await page.getByLabel("Tag").selectOption("Laundry");
    assert.equal(await status.innerText(), "");
  } finally {
    gate.release();
  }
});

for (const edit of ["note", "tag"]) {
  test(`editing only the ${edit} during removal preserves both draft fields`, { timeout: 20000 }, async t => {
    const { page, full } = await openPrivate(t);
    await showDay(page, "2026-12-06", "Sunday, December 6, 2026", "24.00 kWh", full);
    await interval(page).selectOption(edit === "note" ? "14" : "15");
    const note = page.getByRole("textbox", { name: "Note" });
    const tag = page.getByLabel("Tag");
    await note.fill("Previous note");
    await tag.selectOption("Laundry");
    await pinButton(page, "PUT").click();
    await page.getByRole("status").getByText("Pin saved privately.").waitFor();

    const gate = await delayPin(page, "DELETE");
    try {
      await pinButton(page, "DELETE").click();
      const { utc } = await gate.waiting;
      if (edit === "note") await note.fill("Replacement note");
      else await tag.selectOption("Cooking");
      gate.release();
      await pinButton(page, "PUT").and(page.locator(":enabled")).waitFor();
      assert.equal(storedPin(full, utc), undefined);
      assert.equal(await note.inputValue(), edit === "note" ? "Replacement note" : "Previous note");
      assert.equal(await tag.inputValue(), edit === "tag" ? "Cooking" : "Laundry");
      assert.equal(await page.getByRole("status").innerText(), "");
    } finally {
      gate.release();
    }
  });
}

function dayRequests(page) {
  const requests = [];
  page.on("request", request => {
    const url = new URL(request.url());
    if (url.pathname === "/api/private/day") requests.push(url);
  });
  return requests;
}

test("switching to a meter with shorter history clamps the selected date", async t => {
  const { page, full, short } = await openPrivate(t);
  await showDay(page, "2026-11-15", "Sunday, November 15, 2026", "Unavailable", full);
  const requests = dayRequests(page);
  await meter(page).selectOption(short);
  await page.getByRole("heading", { name: "Saturday, December 5, 2026" }).waitFor();
  assert.equal(await meter(page).inputValue(), short);
  assert.equal(await date(page).inputValue(), "2026-12-05");
  assert.deepEqual(requests.map(url => [url.searchParams.get("day"), url.searchParams.get("meter")]), [["2026-12-05", short]]);
});

test("the requested meter stays selected during slow and failed reads and can be switched back", { timeout: 20000 }, async t => {
  const { page, full, short } = await openPrivate(t);
  await showDay(page, "2026-12-06", "Sunday, December 6, 2026", "24.00 kWh", full);
  const shortDay = url => url.pathname === "/api/private/day" && url.searchParams.get("meter") === short;
  let started, release;
  const held = new Promise(resolve => { started = resolve; });
  const waiting = new Promise(resolve => { release = resolve; });
  await page.route(shortDay, async route => {
    const response = await route.fetch();
    started();
    await waiting;
    await route.fulfill({ response });
  });
  try {
    await meter(page).selectOption(short);
    await held;
    assert.equal(await meter(page).inputValue(), short);
    assert.equal(await pinButton(page, "PUT").isDisabled(), true);
    await meter(page).selectOption(full);
    await pinButton(page, "PUT").and(page.locator(":enabled")).waitFor();
    const late = page.waitForResponse(response => shortDay(new URL(response.url())));
    release();
    assert.equal(await (await late).finished(), null);
    await page.evaluate(() => new Promise(resolve => requestAnimationFrame(() => requestAnimationFrame(resolve))));
    assert.equal(await meter(page).inputValue(), full);
    await page.locator(".pa-metrics").getByText("24.00 kWh", { exact: true }).waitFor();
    await page.unroute(shortDay);

    await page.route(shortDay, route => route.fulfill({ status: 500, json: { detail: "Fixture failure" } }));
    await meter(page).selectOption(short);
    const error = page.getByRole("alert").filter({ hasText: "Refresh failed" });
    await error.waitFor();
    assert.equal(await meter(page).inputValue(), short);
    await meter(page).selectOption(full);
    await error.waitFor({ state: "detached" });
    await pinButton(page, "PUT").and(page.locator(":enabled")).waitFor();
  } finally {
    release();
  }
});

test("out-of-range dates do not fetch or disable the valid day", async t => {
  const { page, full, short } = await openPrivate(t);
  await showDay(page, "2026-12-06", "Sunday, December 6, 2026", "24.00 kWh", full);
  await meter(page).selectOption(short);
  await page.locator(".pa-metrics").getByText("72.00 kWh", { exact: true }).waitFor();
  const requests = dayRequests(page);
  for (const value of ["2026-12-04", "2026-12-11"]) {
    await date(page).fill(value);
    assert.equal(await date(page).inputValue(), "2026-12-06");
    assert.equal(await pinButton(page, "PUT").isEnabled(), true);
  }
  assert.deepEqual(requests, []);
  await showDay(page, "2026-12-05", "Saturday, December 5, 2026", "72.00 kWh", short);
  assert.equal(requests[0]?.searchParams.get("day"), "2026-12-05");
});

test("Today fetches once and empty comparisons omit units", async t => {
  const { page, full } = await openPrivate(t);
  await showDay(page, "2026-11-15", "Sunday, November 15, 2026", "Unavailable", full);
  const requests = dayRequests(page);
  const comparison = await page.getByText(/^0\/96 matched quarters/).innerText();
  await page.getByRole("button", { name: "Today", exact: true }).click();
  await page.getByRole("heading", { name: "Thursday, December 10, 2026" }).waitFor();
  assert.equal(await date(page).inputValue(), "2026-12-10");
  assert.deepEqual(requests.map(url => url.searchParams.get("day")), [null]);
  assert.equal(comparison, "0/96 matched quarters · Unavailable vs Unavailable");
});

test("a newer meter and touched file do not hide stale or retained readings", async t => {
  const { page, full, short } = await openPrivate(t);
  await showDay(page, "2026-12-06", "Sunday, December 6, 2026", "72.00 kWh", short);
  await page.getByText(/Meter data collected Dec 10.* · 0 min old/).waitFor();
  await meter(page).selectOption(full);
  const banner = page.getByText(/Stale snapshot · Meter data collected Dec 7.* · 4320 min old/);
  await banner.waitFor();

  const path = join(directory, "export.csv");
  const raw = await readFile(path);
  const warning = page.getByRole("alert").filter({ hasText: "Export unavailable or invalid; last successful revision retained" });
  const refresh = async () => {
    const result = page.waitForResponse(response => new URL(response.url()).pathname === "/api/private/day");
    await page.getByRole("button", { name: "Refresh", exact: true }).click();
    assert.equal((await result).status(), 200);
  };
  try {
    const now = new Date("2026-12-10T17:00:00Z");
    await utimes(path, now, now);
    await refresh();
    await banner.waitFor();
    const original = raw.toString();
    const revised = original.replace("2026-12-06T05:15:00+00:00,0.25,2026-12-07", "2026-12-06T05:15:00+00:00,0.50,2026-12-07");
    assert.notEqual(revised, original);
    for (const [restored, energy] of [[raw, "24.00 kWh"], [revised, "24.25 kWh"]]) {
      await writeFile(path, "bad,csv,data\n1,2,3\n");
      await refresh();
      await page.getByText(/Stale snapshot · Retained meter data collected Dec 7.* · 4320 min old/).waitFor();
      await warning.waitFor();
      assert.equal(await page.getByRole("status").innerText(), "");
      await page.locator(".pa-metrics").getByText("24.00 kWh", { exact: true }).waitFor();

      await writeFile(path, restored);
      await refresh();
      await warning.waitFor({ state: "detached" });
      await banner.waitFor();
      await page.locator(".pa-metrics").getByText(energy, { exact: true }).waitFor();
    }
  } finally {
    await writeFile(path, raw);
  }
});
