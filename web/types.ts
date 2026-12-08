export type Totals = { wh: number | null; recorded: number; expected: number };
export type Period = Totals & { start: string; end: string };
export type Slot = { utc: number; time: string; zone: string; fold: number; wh: number | null };
export type Day = Totals & { date: string; slots: Slot[] };
export type Comparison = {
  matched: number; eligible: number; recentWh: number | null; priorWh: number | null;
  deltaWh: number | null; percent: number | null;
};
export type Pair = { recent: Day; prior: Day; comparison: Comparison; typical: { wh: number | null; samples: number } };
export type Dashboard = {
  version: 1; source: "synthetic"; viewingDate: string; latestView: string; oldestView: string;
  timezone: "America/New_York"; recent: Period; prior: Period; comparison: Comparison; days: Pair[];
  bands: { peak: Totals; offPeak: Totals }; assumptions: { rateCents: number; peakStart: number; peakEnd: number };
};
export type Unit = "energy" | "cost";
