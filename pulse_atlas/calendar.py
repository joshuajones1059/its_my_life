"""Collector-compatible interval identity and New York calendar boundaries."""

from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta
from functools import lru_cache
from zoneinfo import ZoneInfo

NEW_YORK = ZoneInfo("America/New_York")
DAY = timedelta(days=1)
QUARTER = timedelta(minutes=15)


@dataclass(frozen=True)
class Slot:
    epoch: int
    local: datetime

    @property
    def key(self):
        return self.local.hour, self.local.minute, self.local.fold


def viewing_date(now: datetime) -> date:
    if now.utcoffset() is None:
        raise ValueError("The viewing clock must include a timezone.")
    return now.astimezone(NEW_YORK).date()


def midnight(day: date) -> datetime:
    return datetime.combine(day, time.min, NEW_YORK).astimezone(UTC)


@lru_cache(maxsize=180)
def day_slots(day: date) -> tuple[Slot, ...]:
    start = midnight(day)
    end = midnight(day + DAY)
    instants = (start + index * QUARTER for index in range((end - start) // QUARTER))
    return tuple(Slot(int(instant.timestamp()), instant.astimezone(NEW_YORK)) for instant in instants)
