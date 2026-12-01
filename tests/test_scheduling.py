from datetime import date, datetime
from zoneinfo import ZoneInfo

import pytest

from pipeline.run import last_completed_session, weekdays

NY = ZoneInfo("America/New_York")


@pytest.mark.parametrize("now, expected", [
    (datetime(2026, 12, 1, 21, 0, tzinfo=NY), date(2026, 12, 1)),   # Tue evening: today closed
    (datetime(2026, 12, 1, 9, 0, tzinfo=NY), date(2026, 11, 30)),   # Tue morning: use Monday
    (datetime(2026, 11, 30, 8, 0, tzinfo=NY), date(2026, 11, 27)),  # Mon morning: skip weekend
    (datetime(2026, 11, 29, 12, 0, tzinfo=NY), date(2026, 11, 27)), # Sunday
    (datetime(2026, 12, 2, 2, 0, tzinfo=ZoneInfo("UTC")), date(2026, 12, 1)),  # cron time in UTC
])
def test_last_completed_session(now, expected):
    assert last_completed_session(now) == expected


def test_weekdays_skips_weekends():
    assert weekdays(date(2026, 11, 27), date(2026, 11, 30)) == [date(2026, 11, 27), date(2026, 11, 30)]
