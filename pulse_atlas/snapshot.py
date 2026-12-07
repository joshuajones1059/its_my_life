"""Read verified intervals from a closed, self-contained collector SQLite backup."""

from collections.abc import Iterator
from contextlib import closing, contextmanager
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from math import isfinite
from pathlib import Path
import sqlite3

from .calendar import DAY, QUARTER, midnight

HISTORICAL = "ami_historical_15min"
PROVISIONAL = "near_real_time_unverified"
Meter = tuple[str, str]
COLUMNS = {
    "account_number", "service_point_number", "start_utc", "start_time", "end_time",
    "kwh", "collected_at_utc", "data_type",
}


class SnapshotError(ValueError):
    """An audit error safe to display without a database path or meter identifiers."""


@dataclass(frozen=True)
class SnapshotReadings:
    verified_wh: dict[int, float]
    provisional: frozenset[int]


@contextmanager
def _open_snapshot(path: Path) -> Iterator[sqlite3.Connection]:
    try:
        snapshot = path.resolve(strict=True)
        if not snapshot.is_file():
            raise OSError
        if any(snapshot.with_name(snapshot.name + suffix).exists() for suffix in ("-wal", "-shm", "-journal")):
            raise SnapshotError("A SQLite sidecar is present. Use a closed, self-contained backup.")
    except OSError:
        raise SnapshotError("The snapshot file is unavailable.") from None

    try:
        # The caller supplies a sealed backup. Immutable mode opens without WAL/shared-memory writes.
        with closing(sqlite3.connect(snapshot.as_uri() + "?mode=ro&immutable=1", uri=True)) as db:
            db.execute("PRAGMA query_only=ON")
            db.execute("PRAGMA trusted_schema=OFF")
            schema = db.execute("SELECT type FROM sqlite_schema WHERE name = 'intervals'").fetchone()
            columns = {field[1] for field in db.execute("PRAGMA table_info(intervals)")}
            if schema != ("table",) or not COLUMNS <= columns:
                raise SnapshotError("The collector intervals schema is incompatible.")
            yield db
    except sqlite3.Error:
        raise SnapshotError("The SQLite snapshot could not be read.") from None


def _select_meter(db: sqlite3.Connection, meter: Meter | None) -> Meter | None:
    if meter is not None:
        result = db.execute(
            "SELECT 1 FROM intervals WHERE account_number = ? AND service_point_number = ? LIMIT 1",
            meter,
        ).fetchone()
        if result is None:
            raise SnapshotError("The selected meter is absent from the snapshot.")
        chosen = meter
    else:
        meters = db.execute("SELECT DISTINCT account_number, service_point_number FROM intervals LIMIT 2").fetchall()
        if len(meters) > 1:
            raise SnapshotError("The snapshot contains multiple meters. Select one explicitly.")
        if not meters:
            return None
        chosen = meters[0]
    if any(not isinstance(value, str) or not value.strip() for value in chosen):
        raise SnapshotError("The snapshot meter identity is incomplete.")
    return chosen


def _timestamp(value: str) -> datetime:
    try:
        stamp = datetime.fromisoformat(value)
        if stamp.utcoffset() is None:
            raise ValueError
        return stamp
    except (TypeError, ValueError, OverflowError):
        raise SnapshotError("A collector interval has an invalid timestamp.") from None


def _read_selected(db: sqlite3.Connection, meter: Meter | None, first: date, last: date) -> SnapshotReadings:
    if first > last or last == date.max:
        raise SnapshotError("The snapshot date range is invalid.")
    verified: dict[int, float] = {}
    provisional: set[int] = set()
    if meter is None:
        return SnapshotReadings(verified, frozenset())
    lower, upper = midnight(first), midnight(last + DAY)
    rows = db.execute(
        """SELECT start_utc, start_time, end_time, kwh, collected_at_utc, data_type
           FROM intervals WHERE account_number = ? AND service_point_number = ?
           ORDER BY start_utc""",
        meter,
    )
    for utc_text, start_text, end_text, kwh, collected_text, provenance in rows:
        utc_stamp = _timestamp(utc_text)
        if utc_stamp.utcoffset() != timedelta(0):
            raise SnapshotError("A collector interval has a non-UTC start timestamp key.")
        if not lower <= utc_stamp < upper:
            continue
        start, end = (_timestamp(value).astimezone(UTC) for value in (start_text, end_text))
        _timestamp(collected_text)
        if (start != utc_stamp or end - start != QUARTER
                or start.minute % 15 != 0 or start.second != 0 or start.microsecond != 0):
            raise SnapshotError("A collector interval has inconsistent quarter-hour timestamps.")
        if not isinstance(kwh, (int, float)) or kwh < 0 or not isfinite(kwh * 1000):
            raise SnapshotError("A collector interval has invalid energy.")
        epoch = int(start.timestamp())
        if epoch in verified or epoch in provisional:
            raise SnapshotError("The snapshot contains a duplicate UTC interval for the selected meter.")
        if provenance == HISTORICAL:
            verified[epoch] = kwh * 1000
        elif provenance == PROVISIONAL:
            provisional.add(epoch)
        else:
            raise SnapshotError("A collector interval has unknown provenance.")
    return SnapshotReadings(verified, frozenset(provisional))


def read_snapshot(path: Path, first: date, last: date, *, meter: Meter | None = None) -> SnapshotReadings:
    """Read inclusive New York dates, with provisional epochs separate from usable Wh."""
    with _open_snapshot(path) as db:
        return _read_selected(db, _select_meter(db, meter), first, last)
