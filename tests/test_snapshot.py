from contextlib import closing
from datetime import UTC, date, datetime, timedelta
import hashlib
import json
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from pulse_atlas.analysis import dashboard
from pulse_atlas.snapshot import SnapshotError, read_snapshot
from pulse_atlas.snapshot_audit import main, reconcile_snapshot


SCHEMA = """CREATE TABLE intervals (
    account_number TEXT NOT NULL, service_point_number TEXT NOT NULL,
    start_utc TEXT NOT NULL, start_time TEXT NOT NULL, end_time TEXT NOT NULL,
    kwh REAL NOT NULL, collected_at_utc TEXT NOT NULL, data_type TEXT NOT NULL,
    PRIMARY KEY(account_number, service_point_number, start_utc)
)"""
METER = ("fixture-account", "fixture-device")
HISTORICAL = "ami_historical_15min"
PROVISIONAL = "near_real_time_unverified"


def reading(stamp, kwh, source=HISTORICAL, meter=METER):
    local = datetime.fromisoformat(stamp)
    instant = local.astimezone(UTC)
    return (
        *meter, instant.isoformat(), stamp, (instant + timedelta(minutes=15)).isoformat(),
        kwh, (instant + timedelta(days=1)).isoformat(), source,
    )


class SnapshotTests(unittest.TestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name) / "collector #fixture.sqlite3"
        with closing(sqlite3.connect(self.path)) as db:
            db.execute(SCHEMA)

    def insert(self, *rows):
        with closing(sqlite3.connect(self.path)) as db, db:
            db.executemany("INSERT INTO intervals VALUES (?, ?, ?, ?, ?, ?, ?, ?)", rows)

    def test_reads_one_meter_exact_boundaries_and_separates_provenance(self):
        self.insert(
            reading("2026-11-19T23:45:00-05:00", 5),
            reading("2026-11-20T00:00:00-05:00", 0),
            reading("2026-11-20T00:15:00-05:00", .012345),
            reading("2026-11-20T00:30:00-05:00", 1, PROVISIONAL),
            reading("2026-11-21T00:00:00-05:00", 5),
        )
        original = hashlib.sha256(self.path.read_bytes()).hexdigest()
        result = read_snapshot(self.path, date(2026, 11, 20), date(2026, 11, 20))
        self.assertEqual(list(result.verified_wh.values()), [0, 12.345])
        self.assertEqual(len(result.provisional), 1)
        self.assertEqual(hashlib.sha256(self.path.read_bytes()).hexdigest(), original)
        self.assertEqual(list(self.path.parent.iterdir()), [self.path])

    def test_requires_explicit_existing_identity_for_multiple_meters(self):
        self.insert(
            reading("2026-11-20T00:00:00-05:00", 1),
            reading("2026-11-20T00:00:00-05:00", 2, meter=("second-account", "second-device")),
        )
        day = date(2026, 11, 20)
        with self.assertRaisesRegex(SnapshotError, "multiple meters"):
            read_snapshot(self.path, day, day)
        result = read_snapshot(self.path, day, day, meter=METER)
        self.assertEqual(list(result.verified_wh.values()), [1000])
        with self.assertRaisesRegex(SnapshotError, "selected meter"):
            read_snapshot(self.path, day, day, meter=("absent", "identity"))

    def test_refuses_live_sidecars_missing_input_and_incompatible_schema(self):
        day = date(2026, 11, 20)
        sidecar = Path(str(self.path) + "-wal")
        sidecar.touch()
        with self.assertRaisesRegex(SnapshotError, "sidecar"):
            read_snapshot(self.path, day, day)
        sidecar.unlink()
        missing = self.path.with_name("missing.sqlite3")
        with self.assertRaisesRegex(SnapshotError, "snapshot file"):
            read_snapshot(missing, day, day)
        self.assertFalse(missing.exists())
        with closing(sqlite3.connect(self.path)) as db:
            db.execute("DROP TABLE intervals")
        with self.assertRaisesRegex(SnapshotError, "intervals schema"):
            read_snapshot(self.path, day, day)

    def test_reads_a_closed_backup_of_a_wal_database(self):
        day = date(2026, 11, 20)
        backup_path = self.path.with_name("archived.sqlite3")
        with closing(sqlite3.connect(self.path)) as source, closing(sqlite3.connect(backup_path)) as backup:
            self.assertEqual(source.execute("PRAGMA journal_mode=WAL").fetchone(), ("wal",))
            with source:
                source.execute("INSERT INTO intervals VALUES (?, ?, ?, ?, ?, ?, ?, ?)", reading("2026-11-20T00:00:00-05:00", .2))
            source.backup(backup)
        copy = backup_path.read_bytes()
        self.assertEqual(list(read_snapshot(backup_path, day, day).verified_wh.values()), [200])
        self.assertEqual(backup_path.read_bytes(), copy)
        self.assertFalse(backup_path.with_name(backup_path.name + "-shm").exists())

    def test_rejects_invalid_and_conflicting_rows_without_disclosing_identifiers(self):
        day = date(2026, 11, 20)
        expected = reading("2026-11-20T00:00:00-05:00", .1)
        cases = (
            (2, "2026-11-20T05:01:00+00:00", "timestamp"),
            (3, "2026-11-20T05:15:00+00:00", "timestamp"),
            (4, "2026-11-20T05:30:00+00:00", "timestamp"),
            (5, -1, "energy"),
            (5, "not a reading", "energy"),
            (5, float("inf"), "energy"),
            (6, "2026-11-20T05:00:00", "timestamp"),
            (7, "unrecognized-origin", "provenance"),
        )
        for index, value, message in cases:
            with self.subTest(index=index, value=value):
                with closing(sqlite3.connect(self.path)) as db, db:
                    db.execute("DELETE FROM intervals")
                row = list(expected)
                row[index] = value
                self.insert(tuple(row))
                with self.assertRaisesRegex(SnapshotError, message) as caught:
                    read_snapshot(self.path, day, day)
                self.assertNotIn(METER[0], str(caught.exception))
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("DELETE FROM intervals")
        alternate = (*expected[:2], expected[2].replace("+00:00", "Z"), *expected[3:])
        self.insert(expected, alternate)
        with self.assertRaisesRegex(SnapshotError, "duplicate UTC"):
            read_snapshot(self.path, day, day)

    def test_independent_sql_reconciles_fall_back_and_verified_only_coverage(self):
        self.insert(
            reading("2026-10-25T00:45:00-04:00", .3),
            reading("2026-10-25T01:00:00-04:00", .7),
            reading("2026-10-25T01:15:00-04:00", .4),
            reading("2026-11-01T00:45:00-04:00", 0),
            reading("2026-11-01T01:00:00-04:00", 1, PROVISIONAL),
            reading("2026-11-01T01:00:00-05:00", .222222),
            reading("2026-11-01T01:15:00-04:00", .555555),
        )
        report = reconcile_snapshot(self.path, date(2026, 11, 5))
        self.assertEqual(report["result"], "pass")
        self.assertEqual(report["recent"], {
            "start": "2026-10-26", "end": "2026-11-01", "expected": 676,
            "verified": 3, "provisional": 1, "absent": 672, "verified_wh": 777.777,
        })
        self.assertEqual(report["prior"]["expected"], 672)
        self.assertEqual(report["matched"]["count"], 2)
        self.assertEqual(report["matched"]["eligible"], 672)
        self.assertAlmostEqual(report["matched"]["recent_wh"], 555.555)
        self.assertEqual(report["matched"]["prior_wh"], 700)
        self.assertFalse(report["differences"])
        self.assertNotIn(METER[0], json.dumps(report))

    def test_empty_or_disjoint_coverage_is_not_a_success(self):
        self.assertEqual(reconcile_snapshot(self.path, date(2026, 11, 29))["result"], "insufficient_data")
        self.insert(
            reading("2026-11-12T00:00:00-05:00", 3),
            reading("2026-11-19T00:15:00-05:00", 2),
        )
        report = reconcile_snapshot(self.path, date(2026, 11, 29))
        self.assertEqual(report["result"], "insufficient_data")
        self.assertEqual(report["matched"]["count"], 0)

    def test_a_full_ordinary_week_reconciles_and_flags_incorrect_outputs(self):
        start = datetime(2026, 11, 12, 5, tzinfo=UTC)
        rows = [
            reading((start + timedelta(minutes=15 * index)).isoformat(), .15 if index < 672 else .25)
            for index in range(1344)
        ]
        # Remove different slots from the two weeks.
        self.insert(*(row for index, row in enumerate(rows) if index not in (1, 674)))
        view = date(2026, 11, 29)
        verified = reconcile_snapshot(self.path, view)
        self.assertEqual(verified["result"], "pass")
        self.assertEqual(verified["recent"]["verified"], 671)
        self.assertEqual(verified["prior"]["verified"], 671)
        self.assertEqual(verified["matched"]["count"], 670)
        self.assertAlmostEqual(verified["recent"]["verified_wh"], 167750)
        self.assertAlmostEqual(verified["prior"]["verified_wh"], 100650)
        self.assertAlmostEqual(verified["matched"]["delta_wh"], 67000)

        def broken_dashboard(view, readings):
            model = dashboard(view, readings)
            model["recent"]["end"] = model["recent"]["start"]
            model["comparison"]["deltaWh"] += 1
            return model

        with patch("pulse_atlas.snapshot_audit.dashboard", side_effect=broken_dashboard):
            broken = reconcile_snapshot(self.path, view)
        self.assertEqual(broken["result"], "mismatch")
        self.assertEqual(broken["differences"], ["recent.date_range", "matched"])

        def broken_match_details(view, readings):
            model = dashboard(view, readings)
            model["comparison"]["percent"] += 1
            model["days"][0]["comparison"]["matched"] += 1
            return model

        with patch("pulse_atlas.snapshot_audit.dashboard", side_effect=broken_match_details):
            broken = reconcile_snapshot(self.path, view)
        self.assertEqual(broken["result"], "mismatch")
        self.assertEqual(broken["differences"], ["matched.2026-11-19", "matched"])

    def test_cli_produces_redacted_json_and_nonzero_for_insufficient_data(self):
        from contextlib import redirect_stdout
        from io import StringIO

        output = StringIO()
        with redirect_stdout(output):
            code = main([str(self.path), "--viewing-date", "2026-11-29"])
        self.assertEqual(code, 2)
        self.assertEqual(json.loads(output.getvalue())["result"], "insufficient_data")
        self.assertNotIn(str(self.path), output.getvalue())
