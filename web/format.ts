import type { Totals } from "./types.ts";

const dayFormat = new Intl.DateTimeFormat("en-US", { weekday: "short", timeZone: "UTC" });
const labelFormat = new Intl.DateTimeFormat("en-US", { month: "short", day: "numeric", timeZone: "UTC" });
const fullFormat = new Intl.DateTimeFormat("en-US", { weekday: "long", month: "short", day: "numeric", timeZone: "UTC" });
const rangeFormat = new Intl.DateTimeFormat("en-US", { month: "short", day: "numeric", timeZone: "UTC" });
const moneyFormat = new Intl.NumberFormat("en-US", { style: "currency", currency: "USD" });
const numberFormat = new Intl.NumberFormat("en-US");
const localFormat = new Intl.DateTimeFormat("en-US", {
  timeZone: "America/New_York", year: "numeric", month: "2-digit", day: "2-digit",
});

export const asDate = (iso: string) => new Date(iso + "T00:00:00Z");
export const weekday = (iso: string) => dayFormat.format(asDate(iso));
export const dateLabel = (iso: string) => labelFormat.format(asDate(iso));
export const fullDate = (iso: string) => fullFormat.format(asDate(iso));
export const range = (start: string, end: string) => rangeFormat.formatRange(asDate(start), asDate(end));
export const num = (value: number) => numberFormat.format(value);
export const kwh = (wh: number | null, digits = 1) => wh === null ? "—" : (wh / 1000).toFixed(digits);
export const cost = (wh: number | null, cents: number) => wh === null ? "—" : moneyFormat.format(wh * cents / 100000);
export const status = (data: Totals) => data.recorded === 0 ? "No readings" : data.recorded < data.expected ? "Partial" : "Complete";
export const percent = (recorded: number, expected: number) => expected ? (100 * recorded / expected).toFixed(1) + "%" : "—";
export const signed = (value: number, digits = 1) => (value < 0 ? "−" : value > 0 ? "+" : "") + Math.abs(value).toFixed(digits);

export function shiftDate(iso: string, amount: number) {
  const day = asDate(iso);
  day.setUTCDate(day.getUTCDate() + amount);
  return day.toISOString().slice(0, 10);
}

export function localViewingDate(now = new Date()) {
  const parts = Object.fromEntries(localFormat.formatToParts(now).map(part => [part.type, part.value]));
  return [parts.year, parts.month, parts.day].join("-");
}
