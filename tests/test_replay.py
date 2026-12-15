import json
from datetime import date, datetime

import pyarrow as pa
import pyarrow.parquet as pq

from tripflow.stream.replay import load_slice, merge_by_time, replay, time_slice, to_events


def test_time_slice():
    assert time_slice(date(2024, 1, 17), 7, 2) == (datetime(2024, 1, 17, 7), datetime(2024, 1, 17, 9))


def test_load_slice_filters_sorts_and_normalizes(tmp_path, nyc):
    path = tmp_path / "yellow_tripdata_2024-01.parquet"
    table = pa.table(
        {
            "VendorID": [1, 2, 1],
            "tpep_pickup_datetime": [datetime(2024, 1, 17, 8, 5), datetime(2024, 1, 17, 7, 30), datetime(2024, 1, 17, 9, 0)],
            "PULocationID": [161, 237, 1],
            "not_in_schema": ["x", "y", "z"],
        }
    )
    pq.write_table(table, path)

    sliced = load_slice(str(path), nyc.sources["yellow"], datetime(2024, 1, 17, 7), datetime(2024, 1, 17, 9))

    assert sliced.column_names == ["vendorid", "tpep_pickup_datetime", "pulocationid"]
    assert sliced["pulocationid"].to_pylist() == [237, 161]  # 9:00 is outside, the rest sorted


def test_events_are_json_ready_and_keyed_by_zone(nyc):
    table = pa.table({"tpep_pickup_datetime": [datetime(2024, 1, 17, 7, 30)], "pulocationid": [237], "fare_amount": [float("nan")]})

    (event_time, source, key, payload), = to_events(table, nyc.sources["yellow"], "f.parquet", "2024-01")

    assert (event_time, source, key) == (datetime(2024, 1, 17, 7, 30), "yellow", "237")
    assert json.loads(json.dumps(payload)) == {
        "tpep_pickup_datetime": "2024-01-17T07:30:00",
        "pulocationid": 237,
        "fare_amount": None,
        "_source_file": "f.parquet",
        "_source_month": "2024-01",
    }


def _event(minute, source="yellow"):
    return datetime(2024, 1, 17, 7, minute), source, "k", {"m": minute}


def test_merge_by_time_interleaves_sources():
    merged = merge_by_time([iter([_event(0), _event(5)]), iter([_event(2, "green"), _event(9, "green")])])
    assert [(e[0].minute, e[1]) for e in merged] == [(0, "yellow"), (2, "green"), (5, "yellow"), (9, "green")]


class FakeClock:
    def __init__(self):
        self.now = 0.0
        self.sleeps = []

    def __call__(self):
        return self.now

    def sleep(self, seconds):
        self.sleeps.append(round(seconds, 3))
        self.now += seconds


def test_replay_paces_by_event_time():
    clock, sent = FakeClock(), []
    events = [_event(0), _event(1), _event(3)]

    stats = replay(events, lambda s, k, v: sent.append(json.loads(v)), speed=60, clock=clock, sleep=clock.sleep)

    assert [p["m"] for p in sent] == [0, 1, 3]
    assert clock.sleeps == [1.0, 2.0]  # 1 and 2 minutes of event time at 60x
    assert stats.sent == 3 and stats.first_event.minute == 0 and stats.last_event.minute == 3


def test_replay_speed_zero_never_sleeps():
    clock = FakeClock()
    replay([_event(0), _event(30)], lambda *a: None, speed=0, clock=clock, sleep=clock.sleep)
    assert clock.sleeps == []
