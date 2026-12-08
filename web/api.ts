import type { Dashboard } from "./types";
import { localViewingDate, shiftDate } from "./format";

declare global {
  interface Window { __PULSE_EMBEDDED__?: string }
}

let decoded: Promise<Record<string, Dashboard>> | undefined;

async function embeddedData(bytes: string): Promise<Record<string, Dashboard>> {
  const compressed = Uint8Array.from(atob(bytes), char => char.charCodeAt(0));
  const stream = new Blob([compressed]).stream().pipeThrough(new DecompressionStream("gzip"));
  return new Response(stream).json();
}

export async function fetchDashboard(view: string, signal: AbortSignal): Promise<Dashboard> {
  if (window.__PULSE_EMBEDDED__) {
    decoded ??= embeddedData(window.__PULSE_EMBEDDED__).catch(error => {
      decoded = undefined;
      throw error;
    });
    const dates = await decoded;
    const keys = Object.keys(dates);
    const latest = keys.at(-1)!;
    const oldest = keys[0]!;
    const current = localViewingDate();
    // The portable edition rolls with the current New York day while its bundled dates cover it.
    const available = [oldest, current, latest].sort()[1]!;
    const first = [oldest, shiftDate(available, -55)].sort()[1]!;
    const requested = dates[view || available];
    if (!requested || requested.viewingDate > available || requested.viewingDate < first) {
      throw new Error("Viewing date is outside the bundled demo.");
    }
    return { ...requested, latestView: available, oldestView: first };
  }

  const query = view ? "?view=" + encodeURIComponent(view) : "";
  const response = await fetch("/api/v1/dashboard" + query, { signal });
  if (!response.ok) throw new Error("Dashboard request failed");
  return response.json();
}
