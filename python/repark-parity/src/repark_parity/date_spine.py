"""Check a generated Gregorian date spine independently of either SQL engine."""

from __future__ import annotations

from calendar import monthrange
from collections import Counter
from datetime import date, timedelta

import pyarrow as pa

_MONTHS = [
    "January",
    "February",
    "March",
    "April",
    "May",
    "June",
    "July",
    "August",
    "September",
    "October",
    "November",
    "December",
]
_DAYS = ["Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday", "Sunday"]


def _month_end(year: int, month: int) -> date:
    return date(year, month, monthrange(year, month)[1])


def _prior(day: date, months: int) -> date:
    year, index = divmod(day.year * 12 + day.month - 1 - months, 12)
    return date(year, index + 1, min(day.day, monthrange(year, index + 1)[1]))


def calendar_fields(day: date) -> dict[str, date | str | int | bool]:
    """Derive the expected English calendar attributes for one date."""
    year, month = day.year, day.month
    quarter = (month - 1) // 3 + 1
    last = _month_end(year, month)
    quarter_end = _month_end(year, quarter * 3)
    year_end = date(year, 12, 31)
    iso = day.isocalendar()
    return {
        "calendar_date": day,
        "date_key": year * 10000 + month * 100 + day.day,
        "year": year,
        "quarter": quarter,
        "month": month,
        "year_month": year * 100 + month,
        "year_quarter": f"{year:04d}Q{quarter}",
        "month_name": _MONTHS[month - 1],
        "month_short": _MONTHS[month - 1][:3],
        "day": day.day,
        "day_of_year": (day - date(year, 1, 1)).days + 1,
        "day_of_week_iso": iso.weekday,
        "day_name": _DAYS[day.weekday()],
        "day_short": _DAYS[day.weekday()][:3],
        "week_of_year_iso": iso.week,
        "iso_year": iso.year,
        "week_start_date": day - timedelta(days=day.weekday()),
        "month_start_date": day.replace(day=1),
        "month_end_date": last,
        "quarter_start_date": date(year, quarter * 3 - 2, 1),
        "quarter_end_date": quarter_end,
        "year_start_date": date(year, 1, 1),
        "year_end_date": year_end,
        "prior_year_date": _prior(day, 12),
        "prior_month_date": _prior(day, 1),
        "is_weekend": iso.weekday > 5,
        "is_month_end": day == last,
        "is_quarter_end": day == quarter_end,
        "is_year_end": day == year_end,
    }


def calendar_errors(table: pa.Table) -> dict[str, int]:
    """Count invalid attributes by column without exposing individual records."""
    errors: Counter[str] = Counter()
    for row in table.to_pylist():
        day = row.get("calendar_date")
        if type(day) is not date or day.year == 1:
            errors["calendar_date"] += 1
            continue
        for name, expected in calendar_fields(day).items():
            if row.get(name) != expected:
                errors[name] += 1
    return dict(errors)
