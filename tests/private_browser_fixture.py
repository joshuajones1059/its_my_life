"""Loopback browser fixture with two synthetic meters and a fixed clock."""
import csv
from datetime import date, datetime, timedelta
import os
from pathlib import Path

from pulse_atlas.engine import FIELDS, Q, slots
from pulse_atlas.private_api import create_private_app

NOW = datetime.fromisoformat("2026-12-10T17:00:00+00:00")
directory = Path(os.environ["PULSE_BROWSER_TMP"])
export = directory / "export.csv"
with export.open("w", newline="") as stream:
    writer = csv.writer(stream)
    writer.writerow(FIELDS)
    for meter, day, kwh, collected in [
        ("full", date(2026, 11, 1), "0.25", NOW - timedelta(days=3)),
        ("full", date(2026, 11, 29), "0.50", NOW - timedelta(days=3)),
        ("full", date(2026, 12, 6), "0.25", NOW - timedelta(days=3)),
        ("short", date(2026, 12, 5), "0.75", NOW),
        ("short", date(2026, 12, 6), "0.75", NOW),
    ]:
        for instant in slots(day):
            writer.writerow((
                "fixture-account", meter, instant.isoformat(), (instant + Q).isoformat(),
                kwh, collected.isoformat(), "ami_historical_15min",
            ))

app = create_private_app(
    export=export,
    pin_db=directory / "pins" / "pins.sqlite",
    password="test-fixture-password-only",
    secret=b"synthetic-browser-fixture-secret-key",
    clock=lambda: NOW,
)
