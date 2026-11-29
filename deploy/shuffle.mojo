"""The shuffle benchmark on dista: trips by zone pair and hour, as map tasks
partitioning by key and reduce tasks taking their partition from every map
task. The query, its answer and its settings are in bench/shuffle/README.md.

A map task (`MapZones`, a `TaskMany`) reads one data file, computes each
trip's features, adds them into dense arrays indexed by key, and returns the
groups it saw split into `R` partitions, each its own object, left on its
worker. Reducer `j` (`ReduceZones`, a `TaskWith`) takes its partition from
every map task, merges them, and returns its totals and its top 10. The
driver adds those up. With `TAXI_MODE=both` the same per-trip code then runs
over the whole table in this process, and the answers must agree.
In this process, `TAXI_THREADS` threads (default one per core) each read
whole files into a `Dense` of their own, added up at the end.
`deploy/shuffle_flow.mojo` is the same group-by written as a flow; the
code both share is `zone_hours.mojo`'s.

Build with `-I deploy`: the table code is `taxi_table.mojo`'s.
"""

from std.os import getenv
from std.time import perf_counter_ns

from dista import Runtime

from taxi_table import taxi_table
from zone_hours import (
    MapZones,
    ReduceZones,
    check_answer,
    distributed,
    ms_since,
    one_process,
    print_answer,
)

comptime RT = Runtime[MapZones, ReduceZones]


def main() raises:
    var mode = getenv("TAXI_MODE", "both")
    if mode != "both" and mode != "distributed" and mode != "local":
        raise Error("TAXI_MODE must be both, distributed or local, got ", mode)
    var table = taxi_table()
    if mode == "local":
        var local = one_process(table)
        print_answer(local[0])
        print(
            "zone_hours :",
            local[0].groups,
            "groups,",
            local[0].trips,
            "trips | distributed - , one process",
            local[1],
            "ms",
        )
        print("PASS shuffle: zone_hours in one process,", local[1], "ms")
        return
    var rt = RT(workers=Int(getenv("SHUFFLE_WORKERS", "4")))
    var reading = table.for_reading().to_json()
    var reducers = Int(getenv("SHUFFLE_REDUCERS", "16"))
    var passes = Int(getenv("TAXI_PASSES", "1"))
    var t0 = Int(perf_counter_ns())
    var got = distributed(rt, table, reading, reducers)
    var dist_ms = ms_since(t0)
    print("TIME zone_hours 1", dist_ms)
    var local_ms = String("-")
    if mode == "both":
        var local = one_process(table)
        check_answer("zone_hours", got, local[0])
        local_ms = String(local[1])
    print_answer(got)
    for k in range(2, passes + 1):
        var t = Int(perf_counter_ns())
        var again = distributed(rt, table, reading, reducers)
        print("TIME zone_hours", k, ms_since(t))
        check_answer(String("zone_hours pass ", k), again, got)
    print(
        "zone_hours :",
        got.groups,
        "groups,",
        got.trips,
        "trips | distributed",
        dist_ms,
        "ms, one process",
        local_ms,
        "ms",
    )
    var timeline = getenv("TAXI_TIMELINE")
    if timeline != "":
        print("timeline:", rt.timeline(timeline), "tasks in", timeline)
    print(
        "PASS shuffle: zone_hours,",
        reducers,
        "reducers;",
        "checked against one process;" if mode == "both" else "passes agree;",
        "distributed",
        dist_ms,
        "ms, one process",
        local_ms,
        "ms",
    )
