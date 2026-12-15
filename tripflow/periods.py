"""Monthly batch periods (YYYY-MM)."""

from __future__ import annotations

import argparse
import re

_MONTH = re.compile(r"^\d{4}-(0[1-9]|1[0-2])$")


def is_month(value: str) -> bool:
    return bool(_MONTH.match(value))


def month_arg(value: str) -> str:
    if not is_month(value):
        raise argparse.ArgumentTypeError(f"{value!r} is not a YYYY-MM month")
    return value


def month_range(start: str, end: str) -> list[str]:
    if not (is_month(start) and is_month(end)):
        raise ValueError(f"months must be YYYY-MM, got {start!r}..{end!r}")
    if start > end:
        raise ValueError(f"start {start} is after end {end}")
    y, m = map(int, start.split("-"))
    months = []
    while f"{y:04d}-{m:02d}" <= end:
        months.append(f"{y:04d}-{m:02d}")
        y, m = (y + 1, 1) if m == 12 else (y, m + 1)
    return months
