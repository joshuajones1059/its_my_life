import { useId, useState, type CSSProperties, type PointerEvent } from "react";
import { Area, AreaChart, ReferenceArea, ResponsiveContainer, XAxis, YAxis, CartesianGrid, ReferenceLine } from "recharts";
import { cost, dateLabel, fullDate, kwh, status, weekday } from "../format";
import type { Dashboard, Day, Unit } from "../types";

export function DailyBars({ data, unit, selected, onSelect }: {
  data: Dashboard; unit: Unit; selected: number; onSelect: (index: number) => void;
}) {
  const price = data.assumptions.rateCents;
  const factor = unit === "cost" ? price / 100000 : 0.001;
  const maximum = Math.max(0, ...data.days.flatMap(pair => [pair.recent.wh, pair.prior.wh]).map(wh => (wh ?? 0) * factor));
  const step = unit === "cost" ? Math.max(1, Math.ceil(maximum / 4)) : Math.max(2, Math.ceil(maximum / 8) * 2);
  const format = (wh: number | null) => unit === "cost" ? cost(wh, price) : wh === null ? "—" : kwh(wh) + " kWh";

  function bar(day: Day, tone: string) {
    if (day.wh === null) return <span className="no-bar" aria-hidden="true">✕</span>;
    const height = { "--height": 100 * day.wh * factor / (4 * step) + "%" } as CSSProperties;
    return <span className={"bar " + tone + (day.recorded < day.expected ? " partial" : "")} style={height} aria-hidden="true" />;
  }

  return <div className="daily-plot">
    <div className="daily-ticks" aria-hidden="true">
      {[4, 3, 2, 1, 0].map(i => <span key={i}>{unit === "cost" ? "$" : ""}{i * step}</span>)}
    </div>
    <div className="daily-bars">
      <div className="daily-grid" aria-hidden="true" />
      {data.days.map(({ recent, prior }, index) => {
        const summary = "Recent " + format(recent.wh) + ", " + status(recent) + " · Prior " + format(prior.wh) + ", " + status(prior);
        return <button key={recent.date} className="day-button" type="button" aria-pressed={selected === index}
          aria-label={fullDate(recent.date) + " · " + summary} title={summary} onClick={() => onSelect(index)}>
          <span className="bar-pair">{bar(recent, "recent")}{bar(prior, "prior")}</span>
          <span className="day-tick">{weekday(recent.date)}</span>
          <span className="day-date">{dateLabel(recent.date)}</span>
        </button>;
      })}
    </div>
  </div>;
}

const timeTickLabels = new Set(["00:00", "06:00", "12:00", "18:00", "23:45"]);

export function IntervalChart({ day, ceiling, tone }: { day: Day; ceiling: number; tone: "recent" | "prior" }) {
  const id = useId();
  const max = day.slots.length - 1;
  const gap = day.slots.findIndex(slot => slot.wh === null);
  const [index, select] = useState(Math.max(0, gap >= 0 ? gap : day.slots.findIndex(slot => slot.time === "17:00")));
  const slot = day.slots[index]!;
  const label = slot.time + " " + slot.zone + " · " + (slot.wh === null ? "Missing reading" : kwh(slot.wh, 3) + " kWh");
  const points = day.slots.map((value, i) => ({ i, wh: value.wh }));
  const timeTicks = points.filter(point => timeTickLabels.has(day.slots[point.i]!.time)).map(point => point.i);
  const yTicks = [0, .25, .5, .75, 1].map(fraction => ceiling * fraction);

  function point(event: PointerEvent) {
    const bounds = event.currentTarget.getBoundingClientRect();
    const fraction = (event.clientX - bounds.left - 33) / (bounds.width - 47);
    select(Math.min(max, Math.max(0, Math.round(fraction * max))));
  }

  return <>
    <div className="interval-topline"><span>kWh per interval</span><output id="interval-value" htmlFor={id} aria-live="off">{label}</output></div>
    {day.recorded === 0 && <p className="empty inline-empty">No readings for this day.</p>}
    <div className="interval-graph recharts-graph" aria-hidden="true" onPointerDown={point}
      onPointerMove={event => { if (event.pointerType === "mouse") point(event); }}>
      <ResponsiveContainer width="100%" height="100%" minWidth={0}>
        <AreaChart data={points} margin={{ left: 0, right: 14, top: 9, bottom: 0 }} accessibilityLayer={false}>
          <defs>
            <pattern id={id + "-gap"} width="4" height="4" patternUnits="userSpaceOnUse" patternTransform="rotate(35)">
              <rect width="4" height="4" fill="var(--gap)" />
              <line x1="0" x2="0" y1="0" y2="4" stroke="var(--soft)" strokeOpacity={0.5} strokeWidth="1" />
            </pattern>
          </defs>
          <CartesianGrid vertical={false} stroke="var(--gridline)" />
          <XAxis type="number" dataKey="i" domain={[0, max]} ticks={timeTicks} height={21}
            tickFormatter={index => day.slots[index]?.time ?? ""} tick={{ fill: "var(--soft)", fontSize: 10 }} tickLine={false} axisLine={false} />
          <YAxis width={33} type="number" domain={[0, ceiling]} ticks={yTicks}
            tickFormatter={wh => kwh(wh, 2)} tick={{ fill: "var(--soft)", fontSize: 10 }} tickLine={false} axisLine={false} />
          {points.filter(row => row.wh === null).map(row => <ReferenceArea key={row.i}
            x1={Math.max(0, row.i - .5)} x2={Math.min(max, row.i + .5)} fill={"url(#" + id + "-gap)"} fillOpacity={1} stroke="none" />)}
          <Area type="linear" dataKey="wh" stroke={"var(--" + tone + ")"} strokeWidth={1.8}
            fill={"var(--" + tone + ")"} fillOpacity={0.15} connectNulls={false} isAnimationActive={false}
            dot={props => {
              const i = Number(props.payload.i);
              const alone = day.slots[i - 1]?.wh == null && day.slots[i + 1]?.wh == null;
              return alone && props.value != null
                ? <circle key={i} cx={props.cx} cy={props.cy} r={2.5} fill={"var(--" + tone + ")"} />
                : <g key={i} />;
            }} />
          <ReferenceLine x={index} stroke="var(--accent)" strokeDasharray="3 3" />
        </AreaChart>
      </ResponsiveContainer>
    </div>
    <label className="slot-control" htmlFor={id}><span>Explore intervals</span>
      <input id={id} data-slot="interval-picker" type="range" min={0} max={max} value={index} aria-valuetext={label}
        onChange={event => select(event.currentTarget.valueAsNumber)} />
    </label>
  </>;
}
