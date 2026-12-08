from datetime import UTC, date, datetime
from tempfile import TemporaryDirectory
from pathlib import Path
import unittest

from pulse_atlas.calendar import day_slots, viewing_date
from pulse_atlas.analysis import comparison, dashboard, readings_for_day, totals
from pulse_atlas.source import SyntheticStore


class CalendarTests(unittest.TestCase):
    def test_date_rolls_at_new_york_midnight(self):
        self.assertEqual(viewing_date(datetime(2026, 11, 27, 4, 59, tzinfo=UTC)), date(2026, 11, 26))
        self.assertEqual(viewing_date(datetime(2026, 11, 27, 5, tzinfo=UTC)), date(2026, 11, 27))

    def test_dst_lengths_and_occurrences(self):
        spring = day_slots(date(2026, 3, 8))
        fall = day_slots(date(2026, 11, 1))
        self.assertEqual(len(spring), 92)
        self.assertEqual(len(fall), 100)
        self.assertFalse(any(slot.local.hour == 2 for slot in spring))
        repeated = [slot for slot in fall if slot.local.hour == 1 and slot.local.minute == 0]
        self.assertEqual([slot.key for slot in repeated], [(1, 0, 0), (1, 0, 1)])
        self.assertNotEqual(repeated[0].epoch, repeated[1].epoch)


class CalculationTests(unittest.TestCase):
    def test_matching_excludes_asymmetric_gaps_keeps_zero(self):
        recent_slots = day_slots(date(2026, 11, 18))
        prior_slots = day_slots(date(2026, 11, 11))
        recent = readings_for_day(date(2026, 11, 18), {
            recent_slots[0].epoch: 0, recent_slots[1].epoch: 100, recent_slots[3].epoch: 900,
        })
        prior = readings_for_day(date(2026, 11, 11), {
            prior_slots[0].epoch: 0, prior_slots[1].epoch: 50, prior_slots[2].epoch: 900,
        })
        self.assertEqual(totals(recent), {"wh": 1000, "recorded": 3, "expected": 96})
        self.assertEqual(comparison([(recent, prior)]), {
            "matched": 2, "eligible": 96, "recentWh": 100, "priorWh": 50, "deltaWh": 50, "percent": 100,
        })

    def test_fall_missing_first_fold_never_pairs_with_second(self):
        fall = date(2026, 11, 1)
        prior = date(2026, 10, 25)
        second_fold = next(slot.epoch for slot in day_slots(fall) if slot.key == (1, 0, 1))
        ordinary = next(slot.epoch for slot in day_slots(prior) if slot.key == (1, 0, 0))
        recent_day = readings_for_day(fall, {second_fold: 123})
        prior_day = readings_for_day(prior, {ordinary: 100})
        self.assertEqual(totals(recent_day)["wh"], 123)
        self.assertIsNone(comparison([(recent_day, prior_day)])["deltaWh"])

    def test_zero_baseline_has_absolute_delta_only(self):
        day = date(2026, 11, 18)
        start = day_slots(day)[0].epoch
        recent = readings_for_day(day, {start: 50})
        prior = readings_for_day(day, {start: 0})
        match = comparison([(recent, prior)])
        self.assertEqual(match["deltaWh"], 50)
        self.assertIsNone(match["percent"])

    def test_rolling_windows_and_empty_data(self):
        data = dashboard(date(2026, 11, 29), {})
        self.assertEqual((data["recent"]["start"], data["recent"]["end"]), ("2026-11-19", "2026-11-25"))
        self.assertEqual((data["prior"]["start"], data["prior"]["end"]), ("2026-11-12", "2026-11-18"))
        self.assertIsNone(data["recent"]["wh"])
        self.assertEqual(data["recent"]["expected"], 672)
        self.assertEqual(data["comparison"]["matched"], 0)

    def test_peak_classification_and_typical_from_complete_days(self):
        day = date(2026, 11, 25)
        end = day_slots(day)
        historical = {
            slot.epoch: (index + 1) * 100
            for index, historical_day in enumerate((date(2026, 11, 11), date(2026, 11, 4), date(2026, 10, 28)))
            for slot in day_slots(historical_day)
        }
        result = dashboard(date(2026, 11, 29), {**historical, **{slot.epoch: 100 for slot in end}})
        last_day = result["days"][-1]
        self.assertEqual(last_day["typical"], {"wh": 19200, "samples": 3})
        self.assertEqual(result["bands"]["peak"], {"wh": 1200, "recorded": 12, "expected": 60})
        self.assertEqual(result["bands"]["offPeak"]["wh"], 8400)


class SourceTests(unittest.TestCase):
    def test_synthetic_rows_are_stable_and_have_real_gaps(self):
        with TemporaryDirectory() as directory:
            store = SyntheticStore(Path(directory) / "demo.sqlite3")
            end = date(2026, 11, 25)
            start = date(2026, 11, 19)
            first = store.read(start, end)
            self.assertEqual(first, store.read(start, end))
            self.assertLess(len(first), 672)
            self.assertGreater(len(first), 630)
            self.assertTrue(all(value >= 0 for value in first.values()))
