"""The shuffle benchmark's group-by as a flow: trips by zone pair and hour,
`Flow[Read[ScanGroups], Partition[SplitZones, PARTS], Reduce[MergeZones]]`.
The query, its answer and its settings are in bench/shuffle/README.md;
`deploy/shuffle.mojo` is the same shuffle written by hand, and the code both
share (the per-trip features, the key, the groups, the top 10, the check)
is `zone_hours.mojo`'s.

Each input is one planned data file. Its stream (`ScanGroups`) reads the
file a batch at a time, adds each trip into running totals per key, and
puts one item per batch: the groups of the keys that batch has, with the
file's totals so far. Once the file's items are all read, its partition
task (`SplitZones`, a `TaskMany`) keeps each key's last totals, which are
the file's, and splits them into `PARTS` pieces by `key % PARTS`, which
stay on its worker. Running totals rather than each batch's own sums keep
the additions in the hand-written map task's order, so the answer is the
same to the last bit, and an item still has only its batch's keys. Reducer
`j` (`MergeZones`, a `TaskWith`) merges piece `j` of every input, in input
order, and returns its totals and its top 10, as the hand-written reducer
does. The driver adds those up by partition.

`PARTS` is the number of reducers, fixed when the program is built:
`-D SHUFFLE_PARTS=64` (default 16). `SHUFFLE_REDUCERS`, if set, must equal
it. `TAXI_MODE` is the hand-written version's: `both` checks the flow's
first pass against one process and, here also, against the hand-written
shuffle run on the same workers with `PARTS` reducers; `distributed` runs
the flow only; `local`, one process only. The flow's `stats()` are printed
after its last pass.

Build with `-I deploy`, as `deploy/shuffle.mojo`.
"""

from std.os import getenv
from std.sys import get_defined_int
from std.time import perf_counter_ns

from arrow_mlake import RecordBatch
from iceberg import FileScanTask, TableMetadata
from iceberg.manifest import ManifestCache

from dista import Emit, Runtime, Seq, TaskMany, TaskStream, TaskWith
from dista.flow import Flow, FlowStats, Partition, Read, Reduce

from taxi_table import PlannedFile, taxi_table
from zone_hours import (
    KEYS,
    Answer,
    Dense,
    Groups,
    MapFile,
    MapZones,
    ReduceZones,
    Reducer,
    check_answer,
    distributed,
    ms_since,
    one_process,
    print_answer,
    reduce_zones,
    scan_of,
)

comptime PARTS = get_defined_int["SHUFFLE_PARTS", 16]()
"""Partitions, and so reducers: `-D SHUFFLE_PARTS=<n>` when building."""


struct RunningGroups(Movable):
    """A file's groups so far, as a stream reads it: every key's running
    totals, added trip by trip in the read's order, as the hand-written map
    task adds them."""

    var dense: Dense
    var stamps: List[Int32]
    """Per key, the last batch that put it, numbered from 1."""
    var batch: Int32

    def __init__(out self):
        self.dense = Dense()
        self.stamps = List[Int32](length=KEYS, fill=0)
        self.batch = 0

    def add(mut self, b: RecordBatch) raises -> Groups:
        """Adds batch `b`'s trips, and returns the groups of the keys it
        has, each once, with their totals so far: the file's to this batch,
        not the batch's alone."""
        var kept = self.dense.add_counted(b)
        self.batch += 1
        var out = Groups()
        for j in range(kept):
            var key = self.dense.keys[j]
            if self.stamps[key] != self.batch:
                self.stamps[key] = self.batch
                out.append(
                    key,
                    self.dense.n(key),
                    self.dense.speed(key),
                    self.dense.tip(key),
                    self.dense.fare(key),
                )
        return out^


def scan_groups(t: MapFile, mut out: Emit[Groups]) raises:
    """One data file's groups, a batch at a time: each item is the groups of
    the keys a batch has, with the file's totals up to that batch."""
    var tasks: List[FileScanTask] = [t.file.task()]
    var running = RunningGroups()
    for b in scan_of(TableMetadata.parse(t.metadata)).to_batches_for_tasks(
        tasks^
    ):
        out.put(running.add(b))


def split_zones(batches: Seq[Groups]) raises -> Seq[Groups]:
    """One file's groups, from its batches' items: each key's last totals,
    which are the file's, the numbers the hand-written map task adds up.
    Split into `PARTS` pieces by `key % PARTS`, as that task splits them.

    The items are read last first, keeping a key the first time it is seen,
    so this needs a flag per key rather than the task's dense sums. A
    piece's groups are in no particular order, which the reducer doesn't
    need: it adds each key's into a slot of its own."""
    var seen = List[Bool](length=KEYS, fill=False)
    var parts = List[Groups]()
    for _ in range(PARTS):
        parts.append(Groups())
    for b in reversed(range(len(batches))):
        ref g = batches.items[b]
        for i in range(len(g)):
            var key = g.keys[i]
            if not seen[key]:
                seen[key] = True
                parts[key % PARTS].append(
                    key, g.n[i], g.speed[i], g.tip[i], g.fare[i]
                )
    return Seq[Groups](parts^)


def merge_zones(j: Int, parts: Seq[Groups]) raises -> Answer:
    """Partition `j` of every file, merged: its totals and its top 10, by
    the hand-written reducer's code."""
    return reduce_zones(Reducer(j, PARTS), parts)


comptime ScanGroups = TaskStream[MapFile, Groups, scan_groups]
comptime SplitZones = TaskMany[Seq[Groups], Groups, split_zones]
comptime MergeZones = TaskWith[Int, Groups, Answer, merge_zones]
comptime STREAMS = 64
"""Files read at once, at most: more than the workers' slots, so the slots
decide. The read's next operator is the `Partition`, so its streams may
take every slot (`dista.flow.FlowRun._needs_free_slot`)."""
comptime SPLITS = get_defined_int["SHUFFLE_SPLITS", 64]()
"""The `Partition`'s budget: its tasks in flight and the read inputs
waiting for one, `-D SHUFFLE_SPLITS=<n>` when building. While it is full
the read opens no stream, so the operator's default of 4 left slots idle
once a wave of streams ended together (bench/shuffle/README.md, "Results");
64, like `STREAMS`, lets the slots decide."""
comptime ZoneHours = Flow[
    Read[ScanGroups, STREAMS],
    Partition[SplitZones, PARTS, SPLITS],
    Reduce[MergeZones],
]

comptime RT = Runtime[ScanGroups, SplitZones, MergeZones, MapZones, ReduceZones]
"""The flow's tasks, and the hand-written version's, which `TAXI_MODE=both`
runs too."""


def _flow(
    mut rt: RT, table: TableMetadata, reading: String
) raises -> Tuple[Answer, FlowStats]:
    """The query as a flow over every data file, and the flow's stats. The
    reducers' answers are added up by partition, as the hand-written driver
    adds them by reducer, so the sums are added in the same order."""
    var t = rt.clock()
    var manifests = ManifestCache()
    var files = scan_of(table.copy()).plan_files_with(manifests)
    rt.span("plan", t)
    var inputs = List[MapFile](capacity=len(files))
    for f in files:
        inputs.append(MapFile(PlannedFile.of(f), reading, PARTS))
    var run = ZoneHours.start(rt, inputs^)
    var answers = List[Answer](capacity=PARTS)
    var seen = List[Bool](length=PARTS, fill=False)
    for _ in range(PARTS):
        answers.append(Answer.zero())
    while True:
        var r = run.next(rt)
        if not r:
            break
        var done = r.take()
        var j = done.input
        var refs = done^.take_refs()
        if len(refs) != 1 or seen[j]:
            raise Error("partition ", j, " handed out wrongly")
        seen[j] = True
        answers[j] = rt.take(refs[0])
    var got = Answer.zero()
    for j in range(PARTS):
        if not seen[j]:
            raise Error("partition ", j, " never handed out")
        got.add(answers[j])
    return (got^, run.stats())


def _rel(a: Float64, b: Float64) -> Float64:
    return abs(a - b) / max(abs(a), abs(b), 1.0)


def _print_diff(what: String, got: Answer, want: Answer):
    """How far the flow's answer is from another run's: the largest relative
    difference of its sums and its top 10's, and whether every number is the
    same to the last bit. Counts and keys are checked by `check_answer`."""
    var worst = max(
        _rel(got.speed, want.speed),
        _rel(got.tip, want.tip),
        _rel(got.fare, want.fare),
    )
    for i in range(min(len(got.top), len(want.top))):
        worst = max(
            worst,
            _rel(got.top.speed[i], want.top.speed[i]),
            _rel(got.top.tip[i], want.top.tip[i]),
            _rel(got.top.fare[i], want.top.fare[i]),
        )
    print(
        "DIFF zone_hours against",
        what,
        ": largest relative difference",
        worst,
        "; bit-identical" if worst == 0.0 else "; not bit-identical",
    )


def main() raises:
    var mode = getenv("TAXI_MODE", "both")
    if mode != "both" and mode != "distributed" and mode != "local":
        raise Error("TAXI_MODE must be both, distributed or local, got ", mode)
    var asked = getenv("SHUFFLE_REDUCERS", String(PARTS))
    if Int(asked) != PARTS:
        raise Error(
            "SHUFFLE_REDUCERS is ",
            asked,
            ", but this program was built with ",
            PARTS,
            " partitions: build it with -D SHUFFLE_PARTS=",
            asked,
        )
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
        print("PASS shuffle flow: zone_hours in one process,", local[1], "ms")
        return
    var rt = RT(workers=Int(getenv("SHUFFLE_WORKERS", "4")))
    var reading = table.for_reading().to_json()
    var passes = Int(getenv("TAXI_PASSES", "1"))
    var t0 = Int(perf_counter_ns())
    var first = _flow(rt, table, reading)
    var dist_ms = ms_since(t0)
    print("TIME zone_hours 1", dist_ms)
    var got = first[0].copy()
    var stats = first[1].copy()
    var local_ms = String("-")
    var hand_ms = String("-")
    if mode == "both":
        var local = one_process(table)
        check_answer("zone_hours against one process", got, local[0])
        _print_diff("one process", got, local[0])
        local_ms = String(local[1])
        var t = Int(perf_counter_ns())
        var hand = distributed(rt, table, reading, PARTS)
        hand_ms = String(ms_since(t))
        print("TIME zone_hours_by_hand 1", hand_ms)
        check_answer("zone_hours against the hand-written shuffle", got, hand)
        _print_diff("the hand-written shuffle", got, hand)
    print_answer(got)
    for k in range(2, passes + 1):
        var t = Int(perf_counter_ns())
        var again = _flow(rt, table, reading)
        print("TIME zone_hours", k, ms_since(t))
        check_answer(String("zone_hours pass ", k), again[0], got)
        stats = again[1].copy()
    print("STATS zone_hours", stats)
    print(
        "zone_hours :",
        got.groups,
        "groups,",
        got.trips,
        "trips | distributed",
        dist_ms,
        "ms, one process",
        local_ms,
        "ms, by hand",
        hand_ms,
        "ms",
    )
    var timeline = getenv("TAXI_TIMELINE")
    if timeline != "":
        print("timeline:", rt.timeline(timeline), "tasks in", timeline)
    print(
        "PASS shuffle flow: zone_hours,",
        PARTS,
        "partitions;",
        (
            "checked against one process and the hand-written shuffle;" if mode
            == "both" else "passes agree;"
        ),
        "distributed",
        dist_ms,
        "ms, one process",
        local_ms,
        "ms, by hand",
        hand_ms,
        "ms",
    )
