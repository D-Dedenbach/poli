"""Download time-window logic (spec FR-026).

Downloads from ft.dk are only allowed during configured windows:
all weekend days, and on weekdays before 08:00 and from 17:00 onwards,
in Europe/Copenhagen local time. Extraction is NOT time-gated.
"""

import datetime
from zoneinfo import ZoneInfo

COPENHAGEN = ZoneInfo("Europe/Copenhagen")

WEEKDAY_MORNING_END = 8   # before 08:00 allowed
WEEKDAY_EVENING_START = 17  # from 17:00 allowed


def _now() -> datetime.datetime:
    """Current time in Europe/Copenhagen (indirection enables tests)."""
    return datetime.datetime.now(COPENHAGEN)


def is_allowed_download_window(dt: datetime.datetime | None = None) -> bool:
    """Return True if downloading from ft.dk is allowed at ``dt`` (FR-026).

    Defaults to the current time when ``dt`` is None.
    """
    if dt is None:
        dt = _now()
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=COPENHAGEN)
    local = dt.astimezone(COPENHAGEN)
    if local.weekday() >= 5:  # Saturday=5, Sunday=6
        return True
    return local.hour < WEEKDAY_MORNING_END or local.hour >= WEEKDAY_EVENING_START
