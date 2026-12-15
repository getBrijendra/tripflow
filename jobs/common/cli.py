"""Argument helpers shared by the job entry points."""

from __future__ import annotations

import argparse
import re

_MONTH = re.compile(r"^\d{4}-(0[1-9]|1[0-2])$")


def month_arg(value: str) -> str:
    if not _MONTH.match(value):
        raise argparse.ArgumentTypeError(f"{value!r} is not a YYYY-MM month")
    return value


def sql_in_list(values: list[str]) -> str:
    """Quote already-validated values for an IN (...) predicate."""
    return ", ".join(f"'{v}'" for v in values)
