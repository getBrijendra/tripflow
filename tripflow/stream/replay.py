"""Replay landed trip history into Kafka as a live event stream.

A slice of history (e.g. one weekday's morning rush) is read from the landing zone, put in
pickup-time order across all sources, and sent at `speed` times real time: with speed=60,
one minute of trips is sent every second. Events keep their original timestamps, so the
stream job's event-time windows and watermarks behave as they would on live data.
"""

from __future__ import annotations

import heapq
import json
import math
import time
from collections.abc import Callable, Iterable, Iterator
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from pathlib import Path

from tripflow.dataset import SourceSpec

Event = tuple[datetime, str, str, dict]  # (event time, source, key, payload)


@dataclass
class ReplayStats:
    sent: int = 0
    first_event: datetime | None = None
    last_event: datetime | None = None
    elapsed_s: float = 0.0


def pickup_column(source: SourceSpec) -> str:
    column = source.mapping.get("pickup_ts")
    if not isinstance(column, str):
        raise SystemExit(f"replay needs source {source.name!r} to map pickup_ts to a raw column, not an expression")
    return column


def time_slice(day: date, start_hour: int, hours: float) -> tuple[datetime, datetime]:
    start = datetime(day.year, day.month, day.day, start_hour)
    return start, start + timedelta(hours=hours)


def load_slice(path: str, source: SourceSpec, start: datetime, end: datetime):
    """Rows of one landed file with start <= pickup < end, sorted by pickup time."""
    import pyarrow as pa
    import pyarrow.compute as pc

    if source.format == "parquet":
        import pyarrow.parquet as pq

        table = pq.read_table(path)
    elif source.format == "csv":
        import pyarrow.csv as pcsv

        table = pcsv.read_csv(path)
    else:
        raise SystemExit(f"replay supports parquet and csv sources, not {source.format!r}")

    table = table.rename_columns([c.strip().lower() for c in table.column_names])
    table = table.select([c for c in table.column_names if c in source.schema])
    pickup = pickup_column(source)
    times = table[pickup]
    if not pa.types.is_timestamp(times.type):
        times = pc.strptime(times.cast(pa.string()), format="%Y-%m-%d %H:%M:%S", unit="us")
        table = table.set_column(table.column_names.index(pickup), pickup, times)
    in_range = pc.and_(
        pc.greater_equal(times, pa.scalar(start, type=times.type)),
        pc.less(times, pa.scalar(end, type=times.type)),
    )
    return table.filter(in_range).sort_by(pickup)


def _json_value(value):
    if isinstance(value, datetime):
        return value.isoformat(timespec="seconds")
    if isinstance(value, float) and math.isnan(value):
        return None
    return value


def to_events(table, source: SourceSpec, source_file: str, month: str) -> Iterator[Event]:
    pickup = pickup_column(source)
    key_column = source.mapping.get("pu_location_id")
    for batch in table.to_batches(max_chunksize=10_000):
        for row in batch.to_pylist():
            payload = {k: _json_value(v) for k, v in row.items()}
            payload["_source_file"] = source_file
            payload["_source_month"] = month
            key = str(row.get(key_column, "")) if isinstance(key_column, str) else ""
            yield row[pickup], source.name, key, payload


def merge_by_time(streams: Iterable[Iterator[Event]]) -> Iterator[Event]:
    """Interleave already-sorted per-source streams into one pickup-ordered stream."""
    return heapq.merge(*streams, key=lambda e: e[0])


def replay(
    events: Iterable[Event],
    send: Callable[[str, str, bytes], None],
    speed: float,
    *,
    clock: Callable[[], float] = time.monotonic,
    sleep: Callable[[float], None] = time.sleep,
    on_progress: Callable[[ReplayStats], None] | None = None,
    progress_every: int = 10_000,
) -> ReplayStats:
    """Send events paced by their event time. speed <= 0 sends as fast as possible."""
    stats = ReplayStats()
    started = clock()
    for event_time, source, key, payload in events:
        if stats.first_event is None:
            stats.first_event = event_time
        if speed > 0:
            due = started + (event_time - stats.first_event).total_seconds() / speed
            wait = due - clock()
            if wait > 0:
                sleep(wait)
        send(source, key, json.dumps(payload, separators=(",", ":")).encode())
        stats.sent += 1
        stats.last_event = event_time
        if on_progress and stats.sent % progress_every == 0:
            stats.elapsed_s = clock() - started
            on_progress(stats)
    stats.elapsed_s = clock() - started
    return stats


def landed_file(landing_dir: str, source: SourceSpec, month: str) -> str | None:
    path = Path(landing_dir) / source.file_for(month)
    return path.as_posix() if path.exists() else None
