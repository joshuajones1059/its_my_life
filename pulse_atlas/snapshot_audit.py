"""Reconcile one dashboard comparison against the collector database with SQL."""

from argparse import ArgumentParser
from datetime import date, datetime, time, timedelta
import json
from math import isclose, isfinite
from pathlib import Path
from zoneinfo import ZoneInfo

from .analysis import dashboard
from .snapshot import HISTORICAL, PROVISIONAL, Meter, SnapshotError, _open_snapshot, _read_selected, _select_meter

EASTERN = ZoneInfo("America/New_York")
DAY = timedelta(days=1)

# Build the entire expected UTC timeline before assigning a repeated-hour occurrence.
# Ranking verified rows alone would renumber the second occurrence if the first were missing.
SLOTS = """
WITH RECURSIVE
periods(period, first_day, epoch, cutoff) AS (
    VALUES ('recent', :recent_date, :recent_start, :recent_end),
           ('prior', :prior_date, :prior_start, :recent_start)
),
expected(period, first_day, epoch, cutoff) AS (
    SELECT period, first_day, epoch, cutoff FROM periods
    UNION ALL
    SELECT period, first_day, epoch + 900, cutoff FROM expected WHERE epoch + 900 < cutoff
),
wall_time AS (
    SELECT period, first_day, epoch, eastern_clock(epoch) AS wall FROM expected
),
ranked AS (
    SELECT period, substr(wall, 1, 10) AS local_day, substr(wall, 12) AS clock,
           CAST(julianday(substr(wall, 1, 10)) - julianday(first_day) AS INTEGER) AS day_index,
           row_number() OVER (PARTITION BY period, wall ORDER BY epoch) AS occurrence, epoch
    FROM wall_time
),
collector AS MATERIALIZED (
    SELECT unixepoch(start_utc) AS epoch, kwh, data_type FROM intervals
    WHERE account_number = :account AND service_point_number = :service_point
      AND unixepoch(start_utc) >= :prior_start AND unixepoch(start_utc) < :recent_end
),
slots AS (
    SELECT ranked.*,
           CASE WHEN collector.data_type = :historical THEN collector.kwh * 1000 END AS verified_wh,
           CASE WHEN collector.data_type = :provisional THEN 1 ELSE 0 END AS provisional
    FROM ranked LEFT JOIN collector USING (epoch)
)
"""

DAILY = """
SELECT period, local_day, count(*) AS expected, count(verified_wh) AS verified,
       sum(provisional) AS provisional, sum(verified_wh) AS verified_wh
FROM slots
GROUP BY period, local_day
"""

MATCH_METRICS = """
       count(*) AS eligible,
       count(*) FILTER (WHERE recent.verified_wh IS NOT NULL AND prior.verified_wh IS NOT NULL) AS matched,
       sum(recent.verified_wh) FILTER (WHERE prior.verified_wh IS NOT NULL) AS recent_wh,
       sum(prior.verified_wh) FILTER (WHERE recent.verified_wh IS NOT NULL) AS prior_wh,
       sum(recent.verified_wh - prior.verified_wh) AS delta_wh
"""

PAIRED_SLOTS = """
FROM slots recent JOIN slots prior USING (day_index, clock, occurrence)
WHERE recent.period = 'recent' AND prior.period = 'prior'
"""


def _local_epoch(day: date) -> int:
    return int(datetime.combine(day, time.min, EASTERN).timestamp())


def _reference(db, view: date, meter: Meter | None):
    recent, prior = view - 10 * DAY, view - 17 * DAY
    account, service_point = meter or (None, None)
    params = {
        "account": account, "service_point": service_point,
        "recent_date": recent.isoformat(), "prior_date": prior.isoformat(),
        "recent_start": _local_epoch(recent), "prior_start": _local_epoch(prior),
        "recent_end": _local_epoch(view - 3 * DAY),
        "historical": HISTORICAL, "provisional": PROVISIONAL,
    }
    def eastern_clock(epoch):
        return datetime.fromtimestamp(epoch, EASTERN).isoformat(" ", timespec="minutes")[:16]

    db.create_function("eastern_clock", 1, eastern_clock, deterministic=True)
    daily = {
        (side, day): (expected, verified, provisional, energy)
        for side, day, expected, verified, provisional, energy in db.execute(SLOTS + DAILY, params)
    }
    matched = db.execute(SLOTS + "SELECT " + MATCH_METRICS + PAIRED_SLOTS, params).fetchone()
    daily_matched = {
        day: values
        for day, *values in db.execute(
            SLOTS + "SELECT recent.local_day, " + MATCH_METRICS + PAIRED_SLOTS + "GROUP BY recent.local_day",
            params,
        )
    }
    return daily, matched, daily_matched


def _same_number(a, b):
    if a is None or b is None:
        return a is None and b is None
    if not isfinite(a) or not isfinite(b):
        raise SnapshotError("A comparison value is outside the numeric range.")
    return isclose(a, b, rel_tol=1e-12, abs_tol=1e-8)


def _matching_agrees(actual, expected):
    eligible, count, recent_wh, prior_wh, delta_wh = expected
    percent = delta_wh * 100 / prior_wh if prior_wh else None
    return ((actual["eligible"], actual["matched"]) == (eligible, count)
            and _same_number(actual["recentWh"], recent_wh)
            and _same_number(actual["priorWh"], prior_wh)
            and _same_number(actual["deltaWh"], delta_wh)
            and _same_number(actual["percent"], percent))


def _compare(view, readings, expected_days, expected_match, expected_daily_matches):
    actual = dashboard(view, readings.verified_wh)
    report = {"viewing_date": view.isoformat(), "timezone": "America/New_York", "source": "collector_snapshot"}
    differences = []
    actual_days = set()
    for side in ("recent", "prior"):
        provisional = 0
        reference_energy = []
        coverage_totals = [0, 0, 0]
        reference_dates = sorted(day for period, day in expected_days if period == side)
        for pair in actual["days"]:
            day = pair[side]
            count = sum(slot["utc"] in readings.provisional for slot in day["slots"])
            provisional += count
            key = (side, day["date"])
            actual_days.add(key)
            expected = expected_days.get(key)
            if expected is None:
                continue
            if (day["expected"], day["recorded"], count) != expected[:3] or not _same_number(day["wh"], expected[3]):
                differences.append(f"{side}.{day['date']}")
            for i, value in enumerate(expected[:3]):
                coverage_totals[i] += value
            if expected[3] is not None:
                reference_energy.append(expected[3])
        period = actual[side]
        if [period["start"], period["end"]] != [reference_dates[0], reference_dates[-1]]:
            differences.append(f"{side}.date_range")
        if ((period["expected"], period["recorded"], provisional) != tuple(coverage_totals)
                or not _same_number(period["wh"], sum(reference_energy) if reference_energy else None)):
            differences.append(f"{side}.total")
        report[side] = {
            "start": period["start"], "end": period["end"], "expected": period["expected"],
            "verified": period["recorded"], "provisional": provisional,
            "absent": period["expected"] - period["recorded"] - provisional, "verified_wh": period["wh"],
        }
    if actual_days != expected_days.keys():
        differences.append("local_dates")

    for pair in actual["days"]:
        day = pair["recent"]["date"]
        expected = expected_daily_matches.get(day)
        if expected is None or not _matching_agrees(pair["comparison"], expected):
            differences.append(f"matched.{day}")
    match = actual["comparison"]
    if not _matching_agrees(match, expected_match):
        differences.append("matched")
    report["matched"] = {
        "eligible": match["eligible"], "count": match["matched"], "delta_wh": match["deltaWh"],
        "recent_wh": match["recentWh"], "prior_wh": match["priorWh"], "percent": match["percent"],
    }
    report["differences"] = differences
    report["result"] = "mismatch" if differences else "pass" if match["matched"] else "insufficient_data"
    return report


def reconcile_snapshot(path: Path, view: date, *, meter: Meter | None = None) -> dict:
    """Compare application arithmetic to independent SQLite daily and matched aggregates."""
    if view < date.min + 45 * DAY:
        raise SnapshotError("The viewing date is outside the supported calendar range.")
    with _open_snapshot(path) as db:
        selected = _select_meter(db, meter)
        readings = _read_selected(db, selected, view - 17 * DAY, view - 4 * DAY)
        return _compare(view, readings, *_reference(db, view, selected))


def main(argv=None):
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("snapshot", type=Path, help="An existing closed collector SQLite backup")
    parser.add_argument("--viewing-date", type=date.fromisoformat, required=True)
    args = parser.parse_args(argv)
    try:
        report = reconcile_snapshot(args.snapshot, args.viewing_date)
    except SnapshotError as exc:
        report = {"result": "invalid_snapshot", "error": str(exc)}
    print(json.dumps(report, indent=2, allow_nan=False))
    return {"pass": 0, "mismatch": 1, "insufficient_data": 2, "invalid_snapshot": 3}[report["result"]]


if __name__ == "__main__":
    raise SystemExit(main())
