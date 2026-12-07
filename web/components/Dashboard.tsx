import { useState } from "react";
import { DailyBars, IntervalChart } from "./UsageCharts";
import { Button } from "./ui/button";
import { ToggleGroup, ToggleGroupItem } from "./ui/toggle-group";
import { cost, dateLabel, fullDate, kwh, num, percent, range, signed, status } from "../format";
import type { Comparison, Dashboard as Data, Day, Period, Totals, Unit } from "../types";

type Side = "recent" | "prior";

function usage(wh: number | null) {
  return wh === null ? "—" : kwh(wh) + " kWh";
}

function matchText(match: Comparison) {
  if (match.deltaWh === null) return "Unavailable";
  if (match.percent === null) return signed(match.deltaWh / 1000) + " kWh";
  return signed(match.percent) + "%";
}

function PeriodTotal({ label, window, tone }: { label: string; window: Period; tone: Side }) {
  return <div className="metric">
    <div className="metric-label"><span className={"swatch " + tone} />{label}</div>
    <div className="metric-value">{kwh(window.wh)}{window.wh !== null && <span className="value-unit">kWh</span>}</div>
    <div className="metric-caption">{range(window.start, window.end)} <span className="separator">·</span> {status(window)}</div>
  </div>;
}

function QualityRow({ label, row, tone }: { label: string; row: Totals; tone: Side }) {
  return <div className="quality-row">
    <div className="quality-line"><strong>{label}</strong><span>{percent(row.recorded, row.expected)}</span></div>
    <div className={"meter " + tone} aria-hidden="true"><span style={{ width: percent(row.recorded, row.expected) }} /></div>
    <p>{num(row.recorded)} / {num(row.expected)} readings · {num(row.expected - row.recorded)} missing</p>
  </div>;
}

function Bands({ data }: { data: Data }) {
  const { peak, offPeak } = data.bands;
  const total = peak.wh === null || offPeak.wh === null ? null : peak.wh + offPeak.wh;
  const share = total && peak.wh !== null ? Math.round(peak.wh * 100 / total) : undefined;
  const { peakStart, peakEnd } = data.assumptions;
  return <section className="panel bands">
    <h2>When you use energy</h2><p>Recent period · observed usage</p>
    {share !== undefined && <div className="band-track" aria-hidden="true"><div style={{ width: share + "%" }} /></div>}
    <div className="band-line"><div><i className="swatch peak" />Peak</div><strong>{usage(peak.wh)} {share !== undefined && <small>· {share}%</small>}</strong></div>
    <div className="band-line"><div><i className="swatch off" />Off-peak</div><strong>{usage(offPeak.wh)}</strong></div>
    <p className="band-explainer">Illustrative peak · weekdays {peakStart - 12}–{peakEnd - 12} p.m. ET. All other hours are off-peak.</p>
    <p className="band-explainer">Coverage {peak.recorded}/{peak.expected} peak · {offPeak.recorded}/{offPeak.expected} off-peak.</p>
  </section>;
}

export function Dashboard({ data, unit, onUnit, onDay }: {
  data: Data; unit: Unit; onUnit: (unit: Unit) => void; onDay: (date: string) => void;
}) {
  const { recent, prior, comparison, assumptions } = data;
  const [selected, select] = useState(() => Math.max(0, data.days.findIndex(pair => pair.recent.recorded > 0 && pair.recent.recorded < pair.recent.expected)));
  const [period, setPeriod] = useState<Side>("recent");
  const rate = cost(1000, assumptions.rateCents) + " / kWh";
  const empty = recent.recorded + prior.recorded === 0;
  const pair = data.days[selected]!;
  const day = pair[period];
  const value = (wh: number | null) => unit === "cost" ? cost(wh, assumptions.rateCents) : usage(wh);
  const peakInterval = Math.max(...[pair.recent, pair.prior].flatMap(item => item.slots.map(slot => slot.wh ?? 0)));
  const ceiling = Math.max(400, Math.ceil(peakInterval / 200) * 200);
  const typical = pair.typical.wh === null
    ? "Typical unavailable · requires a complete 96-slot day and ≥3 complete historical weekdays"
    : "Typical " + value(pair.typical.wh) + " · median of " + pair.typical.samples + " complete historical weekdays";
  const dayMatch = pair.comparison.matched
    ? matchText(pair.comparison) + " on " + pair.comparison.matched + " matched intervals"
    : "No matched intervals";

  function dayTile(side: Side, label: string, day: Day) {
    return <Button key={side} className="day-tile" aria-pressed={period === side} onClick={() => setPeriod(side)}>
      <span><i className={"swatch " + side} /> {label} · {dateLabel(day.date)}</span>
      <strong>{value(day.wh)}</strong><small>{day.recorded} / {day.expected} readings · {status(day)}</small>
    </Button>;
  }

  return <>
    {empty && <p className="state empty">No readings are available in either period.</p>}
    <section className="panel summary" aria-label="Weekly electricity summary">
      <PeriodTotal label="Recent usage" window={recent} tone="recent" />
      <PeriodTotal label="Prior usage" window={prior} tone="prior" />
      <div className="metric">
        <div className="metric-label">Matched change</div>
        <div className="metric-value change">{matchText(comparison)}</div>
        <div className="metric-caption">
          {comparison.deltaWh !== null && comparison.percent !== null && <>{signed(comparison.deltaWh / 1000)} kWh <span className="separator">·</span> </>}
          Matched intervals
        </div>
      </div>
      <div className="metric">
        <div className="metric-label">Recent estimated cost</div><div className="metric-value">{cost(recent.wh, assumptions.rateCents)}</div>
        <div className="metric-caption">{rate} <span className="separator">·</span> Recorded usage</div>
      </div>
    </section>
    <div className="dashboard-grid">
      <section className="panel trend" aria-labelledby="trend-title">
        <div className="panel-head">
          <div><h2 id="trend-title">Daily usage</h2><p>Same weekdays, one week apart. Select a day to explore its intervals.</p></div>
          <ToggleGroup type="single" value={unit} aria-label="Daily chart units"
            onValueChange={value => { if (value === "energy" || value === "cost") onUnit(value); }}>
            <ToggleGroupItem value="energy">kWh</ToggleGroupItem><ToggleGroupItem value="cost">Cost</ToggleGroupItem>
          </ToggleGroup>
        </div>
        <div className="chart-legend"><span><i className="swatch recent" /> Recent</span><span><i className="swatch prior" /> Prior</span>
          <span><i className="swatch hatched" /> Partial</span></div>
        <DailyBars data={data} unit={unit} selected={selected} onSelect={index => { select(index); onDay(data.days[index]!.recent.date); }} />
        <div className="trend-foot"><span>{num(comparison.matched)} / {num(comparison.eligible)} comparable slots</span>
          <span>Recent period ends 4 days before the viewing date</span></div>
      </section>
      <section id="intervals" tabIndex={-1} className="panel intervals" aria-labelledby="interval-title">
        <div className="panel-head">
          <div><h2 id="interval-title">15-minute detail</h2><p>{fullDate(pair.recent.date)} compared with the previous week.</p></div>
          <span className="interval-label"><i className="swatch hatched" /> Missing reading</span>
        </div>
        <div className="day-tiles" role="group" aria-label="Interval chart period">
          {dayTile("recent", "Recent", pair.recent)}{dayTile("prior", "Prior", pair.prior)}
        </div>
        <p className="interval-meta">{dayMatch} <span className="separator">·</span> {typical}</p>
        <IntervalChart key={day.date} day={day} ceiling={ceiling} tone={period} />
      </section>
      <aside id="coverage" tabIndex={-1} className="panel coverage" aria-labelledby="coverage-title">
        <h2 id="coverage-title">Data quality</h2><p>Coverage of expected 15-minute readings.</p>
        <QualityRow label="Recent period" row={recent} tone="recent" /><QualityRow label="Prior period" row={prior} tone="prior" />
        <div className="quality-note"><strong>How the comparison works</strong>
          <p>Change uses readings present in both weeks at the same local time. Period totals use all recorded readings.</p>
        </div>
      </aside>
      <aside className="side-stack">
        <Bands data={data} />
        <section className="panel rate"><h2>Cost assumptions</h2><div className="rate-value">{rate}</div>
          <p>Illustrative flat rate in USD, applied to recorded kWh. Excludes fixed charges, taxes and credits.</p>
        </section>
      </aside>
    </div>
  </>;
}
