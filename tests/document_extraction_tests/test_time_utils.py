import datetime

from zoneinfo import ZoneInfo

from document_extraction.time_utils import is_allowed_download_window

CPH = ZoneInfo("Europe/Copenhagen")


def _dt(year, month, day, hour, minute=0):
    # 2026-12-14 is a Monday
    return datetime.datetime(year, month, day, hour, minute, tzinfo=CPH)


def test_weekend_allowed():
    # Saturday 2026-12-12 12:00 and Sunday 2026-12-13 23:59 are allowed
    assert is_allowed_download_window(_dt(2026, 12, 12, 12)) is True
    assert is_allowed_download_window(_dt(2026, 12, 13, 23, 59)) is True


def test_weekday_morning_allowed():
    # Monday 07:59 allowed
    assert is_allowed_download_window(_dt(2026, 12, 14, 7, 59)) is True


def test_weekday_midday_blocked():
    # Monday 09:00 and 16:59 blocked
    assert is_allowed_download_window(_dt(2026, 12, 14, 9, 0)) is False
    assert is_allowed_download_window(_dt(2026, 12, 14, 16, 59)) is False


def test_weekday_evening_allowed():
    # Monday 17:00 allowed
    assert is_allowed_download_window(_dt(2026, 12, 14, 17, 0)) is True


def test_timezone_copenhagen():
    # 2026-12-14 07:30 Copenhagen is 06:30 UTC — still before 08:00 local, allowed.
    # In UTC terms that is 06:30, which would be "before 08:00" in UTC too, so use a case
    # where UTC and local differ meaningfully: 2026-12-14 17:30 local = 16:30 UTC.
    # Local 17:30 must be allowed even though UTC hour (16) would be blocked.
    dt = datetime.datetime(2026, 12, 14, 17, 30, tzinfo=CPH)
    assert dt.astimezone(datetime.timezone.utc).hour == 16
    assert is_allowed_download_window(dt) is True
    # And the reverse: 2026-12-14 07:30 UTC = 08:30 local, must be blocked.
    dt_utc = datetime.datetime(2026, 12, 14, 7, 30, tzinfo=datetime.timezone.utc)
    assert dt_utc.astimezone(CPH).hour == 8
    assert is_allowed_download_window(dt_utc) is False
