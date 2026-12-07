"""Deterministic fictional readings held in an independent SQLite database."""

from contextlib import closing
from datetime import date
from math import exp, sin
from pathlib import Path
import sqlite3

from .calendar import DAY, day_slots, midnight


def demo_readings(day: date):
    ordinal = day.toordinal()
    weekday = day.weekday()
    morning = 7.3 if weekday < 5 else 9.4
    evening = 17.9 + (ordinal % 7 - 3) * 0.26
    scale = 0.87 + 0.22 * (1 + sin(ordinal * 1.7)) + 0.10 * sin(ordinal / 6)
    for index, slot in enumerate(day_slots(day)):
        hour = slot.local.hour + slot.local.minute / 60
        if (ordinal % 7 == 2 and 14 <= hour < 15.25) or (ordinal + index * 11) % 263 == 0:
            continue
        base = 58 + 24 * sin(index * 2.13 + ordinal)
        breakfast = 135 * exp(-((hour - morning) / 1.15) ** 2)
        evening_use = (300 + 70 * sin(ordinal)) * exp(-((hour - evening) / 1.75) ** 2)
        midday = 88 * exp(-((hour - 12.5) / 1.8) ** 2)
        cycling = 100 * exp(-((hour - 20.8) / 1.1) ** 2) * (1 + sin(index * 2.7))
        yield slot.epoch, round((base + breakfast + evening_use + midday + cycling) * scale)


class SyntheticStore:
    def __init__(self, path: Path):
        self.path = path
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("CREATE TABLE IF NOT EXISTS demo_days (day TEXT PRIMARY KEY)")
            db.execute("CREATE TABLE IF NOT EXISTS demo_intervals (utc INTEGER PRIMARY KEY, wh INTEGER NOT NULL CHECK (wh >= 0))")

    def read(self, first: date, last: date) -> dict[int, int]:
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("BEGIN IMMEDIATE")
            seeded = {row[0] for row in db.execute(
                "SELECT day FROM demo_days WHERE day BETWEEN ? AND ?", (first.isoformat(), last.isoformat()),
            )}
            for offset in range((last - first).days + 1):
                day = first + offset * DAY
                if day.isoformat() in seeded:
                    continue
                db.executemany("INSERT INTO demo_intervals VALUES (?, ?)", demo_readings(day))
                db.execute("INSERT INTO demo_days VALUES (?)", (day.isoformat(),))

            lower = int(midnight(first).timestamp())
            upper = int(midnight(last + DAY).timestamp())
            return dict(db.execute("SELECT utc, wh FROM demo_intervals WHERE utc >= ? AND utc < ?", (lower, upper)))
