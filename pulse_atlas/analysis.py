"""Consumption, matched coverage and explicitly scoped cost inputs."""

from collections.abc import Mapping
from datetime import date
from statistics import median

from .calendar import DAY, Slot, day_slots

RATE_CENTS = 24
PEAK_START = 17
PEAK_END = 20
Energy = int | float
Reading = tuple[Slot, Energy | None]


def readings_for_day(day: date, readings: Mapping[int, Energy]) -> list[Reading]:
    return [(slot, readings.get(slot.epoch)) for slot in day_slots(day)]


def totals(readings):
    observed = [wh for _, wh in readings if wh is not None]
    return {"wh": sum(observed) if observed else None, "recorded": len(observed), "expected": len(readings)}


def comparison(pairs):
    eligible = matched = recent_wh = prior_wh = 0
    for recent, prior in pairs:
        recent_by_key = {slot.key: wh for slot, wh in recent}
        prior_by_key = {slot.key: wh for slot, wh in prior}
        common = recent_by_key.keys() & prior_by_key.keys()
        eligible += len(common)
        for key in common:
            current, earlier = recent_by_key[key], prior_by_key[key]
            if current is None or earlier is None:
                continue
            matched += 1
            recent_wh += current
            prior_wh += earlier
    delta = recent_wh - prior_wh if matched else None
    return {
        "matched": matched, "eligible": eligible,
        "recentWh": recent_wh if matched else None, "priorWh": prior_wh if matched else None,
        "deltaWh": delta, "percent": delta * 100 / prior_wh if matched and prior_wh else None,
    }


def typical(day, recent, readings):
    candidates = [totals(readings_for_day(day - weeks * 7 * DAY, readings)) for weeks in range(2, 6)]
    samples = [value["wh"] for value in candidates if value["expected"] == value["recorded"] == 96]
    available = len(recent) == 96 and totals(recent)["recorded"] == 96 and len(samples) >= 3
    return {"wh": median(samples) if available else None, "samples": len(samples)}


def week(days, readings):
    return {"start": days[0].isoformat(), "end": days[-1].isoformat(), **totals(readings)}


def day_payload(day, readings):
    return {
        "date": day.isoformat(), **totals(readings),
        "slots": [
            {"utc": slot.epoch, "time": slot.local.strftime("%H:%M"),
             "zone": slot.local.tzname(), "fold": slot.local.fold, "wh": wh}
            for slot, wh in readings
        ],
    }


def is_peak(slot):
    return slot.local.weekday() < 5 and PEAK_START <= slot.local.hour < PEAK_END


def dashboard(view: date, readings: Mapping[int, Energy]) -> dict:
    recent_days = [view - (10 - index) * DAY for index in range(7)]
    prior_days = [day - 7 * DAY for day in recent_days]
    recent_week = [readings_for_day(day, readings) for day in recent_days]
    prior_week = [readings_for_day(day, readings) for day in prior_days]
    pairs = list(zip(recent_week, prior_week))
    recent_all = [item for day in recent_week for item in day]
    prior_all = [item for day in prior_week for item in day]
    peak, off_peak = [], []
    for item in recent_all:
        (peak if is_peak(item[0]) else off_peak).append(item)

    return {
        "version": 1, "source": "synthetic", "viewingDate": view.isoformat(),
        "timezone": "America/New_York",
        "recent": week(recent_days, recent_all), "prior": week(prior_days, prior_all),
        "comparison": comparison(pairs),
        "bands": {"peak": totals(peak), "offPeak": totals(off_peak)},
        "assumptions": {"rateCents": RATE_CENTS, "peakStart": PEAK_START, "peakEnd": PEAK_END},
        "days": [
            {
                "recent": day_payload(day, recent), "prior": day_payload(prior_day, prior),
                "comparison": comparison([(recent, prior)]), "typical": typical(day, recent, readings),
            }
            for day, prior_day, (recent, prior) in zip(recent_days, prior_days, pairs)
        ],
    }
