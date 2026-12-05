"""The phase-2 PR-9 gate: a distributed Iceberg scan returns what one
process's scan returns.

The driver plans the scan with iceberg.mojo and sends one task per data file.
Each task reopens the table from its metadata file and reads just that file
with `TableScan.to_batches_for_paths`, so partition pruning, the residual
filter and the delete files attached to it all still apply. The tasks'
batches come back as Arrow, and their rows, sorted, must equal a local
`to_batches` over the whole table.

The same comparison holds for scans by splits
(examples/iceberg/dista_iceberg.mojo): the driver groups the planned file
tasks into splits of similar size, and each split runs as a stream of record
batches, which the driver takes one at a time or hands to a next task. Those
tests also scan tables they write under build/: many files with deletion
vectors, one file, and none. Each worker reads its split on one thread: a
forked worker in local mode can't run `parallelize` yet (#171).

`start_scan` places each split on its `split_owner`: the same split runs on
the same worker scan after scan, and a worker killed between scans moves only
the splits it owned.

`pixi run -e data test-iceberg`. The tables are iceberg.mojo's own fixtures,
from a checkout next to this one: partitioned by identity, bucket and day,
position deletes, equality deletes, deletion vectors and schema evolution.
"""

from std.ffi import c_int, external_call
from std.os import setenv, unsetenv
from std.testing import TestSuite, assert_equal, assert_true
from std.time import perf_counter_ns, sleep

from arrow_mlake import (
    AT_BINARY,
    AT_BOOL,
    AT_FLOAT16,
    AT_FLOAT32,
    AT_FLOAT64,
    AT_UTF8,
    ArrayData,
    RecordBatch,
    array_bool,
    array_f64,
    array_i64,
    array_str,
    bit_get,
)
from iceberg import FileIO, TableScan
from iceberg.catalog.filesystem import read_metadata_file
from iceberg.json import parse_json

from dista import ObjectRef, Runtime, Seq, Task
from dista.codec import decode, encode
from dista.task import TaskLike
from demo_table import write_demo_table
from dista_iceberg import (
    DistributedScan,
    ScanSpec,
    ScanSplit,
    ScanSplitStream,
    group_by_size,
    plan_splits,
    rendezvous_owner,
    split_owner,
    start_scan,
)

comptime FIXTURES = "../iceberg.mojo/tests/fixtures"
comptime WAREHOUSE = (
    "file:///Users/mseritan/dev/magmalake/iceberg.mojo/build/warehouse-root"
    "/warehouse/db"
)
"""Where the fixtures were generated. Their metadata names every file by
this prefix, and `_io` redirects it to the checkout."""


@fieldwise_init
struct DataFileTask(Copyable, Movable):
    """One data file of a planned scan."""

    var metadata: String
    var filter: String
    var path: String


def _io() -> FileIO:
    var io = FileIO.local()
    io.rebase(String(WAREHOUSE), String(FIXTURES))
    return io^


def _scan(metadata: String, filter: String) raises -> TableScan:
    var io = _io()
    var scan = TableScan(read_metadata_file(io, metadata), io^)
    if filter != "":
        scan = scan.filter(filter)
    return scan^


def scan_file(t: DataFileTask) raises -> Seq[RecordBatch]:
    """The rows one data file contributes to the scan."""
    var paths: List[String] = [t.path.copy()]
    return Seq[RecordBatch](
        _scan(t.metadata, t.filter).to_batches_for_paths(paths)
    )


comptime ScanFile = Task[DataFileTask, Seq[RecordBatch], scan_file]


def _cells(a: ArrayData) raises -> List[String]:
    """Every cell of column `a` as text, the column decoded once."""
    var n = a.length
    var out = List[String](capacity=n)
    var id = a.type.id
    var w = a.type.fixed_width()
    if id == AT_UTF8 or id == AT_BINARY:
        var xs = array_str(a)[0].copy()
        for i in range(n):
            out.append(xs[i])
    elif id == AT_BOOL:
        var xs = array_bool(a)[0].copy()
        for i in range(n):
            out.append(String(xs[i]))
    elif id == AT_FLOAT16 or id == AT_FLOAT32 or id == AT_FLOAT64:
        var xs = array_f64(a)[0].copy()
        for i in range(n):
            out.append(String(xs[i]))
    elif w > 0 and w <= 8:
        var xs = array_i64(a)[0].copy()
        for i in range(n):
            out.append(String(xs[i]))
    else:
        # Decimals, UUIDs and other wide fixed-width values: their bytes.
        for i in range(n):
            var c = String("0x")
            for k in range(w):
                c += hex(Int(a.values[i * w + k]), prefix="")
            out.append(c^)
    if a.null_count > 0:
        for i in range(n):
            if not bit_get(Span(a.validity), i):
                out[i] = String("null")
    return out^


def _rows_into(b: RecordBatch, mut out: List[String]) raises:
    var cols = List[List[String]]()
    for c in range(b.num_columns()):
        cols.append(_cells(b.column(c)))
    for r in range(b.num_rows):
        var line = String()
        for c in range(b.num_columns()):
            line += b.name(c) + "=" + cols[c][r] + " "
        out.append(line^)


def rows(batches: List[RecordBatch]) raises -> List[String]:
    """Every row as one string, sorted, so two scans compare as sets."""
    var out = List[String]()
    for ref b in batches:
        _rows_into(b, out)
    sort(out)
    return out^


def _current_metadata(table: String) raises -> String:
    var text: String
    with open(String(FIXTURES, "/index.json"), "r") as f:
        text = f.read()
    var idx = parse_json(text)
    var e = idx.get(idx.root, table)
    return String(
        FIXTURES,
        "/",
        table,
        "/metadata/",
        idx.req_string(e, "current_metadata"),
    )


def _check_table(
    mut rt: Runtime[ScanFile], table: String, filter: String = ""
) raises -> Int:
    """Scans `table` one task per data file, checks it against a local scan,
    and returns how many files it read."""
    var metadata = _current_metadata(table)
    var scan = _scan(metadata, filter)
    var tasks = scan.plan_files()
    var refs = List[ObjectRef[Seq[RecordBatch]]]()
    for t in tasks:
        refs.append(
            rt.remote[ScanFile](
                DataFileTask(
                    metadata.copy(), filter.copy(), t.data_file.file_path.copy()
                )
            )
        )
    var distributed = List[RecordBatch]()
    for r in refs:
        var part = rt.get(r)
        for k in range(len(part)):
            distributed.append(part[k])
    var got = rows(distributed)
    var want = rows(scan.to_batches())
    assert_equal(len(got), len(want), table + ": row counts differ")
    for k in range(len(want)):
        assert_equal(got[k], want[k], table + ": rows differ")
    print("   ", table, filter, ":", len(tasks), "files,", len(want), "rows")
    return len(tasks)


def test_a_distributed_scan_equals_a_local_one() raises:
    var rt = Runtime[ScanFile](workers=4)
    var files = 0
    for table in [
        "unpartitioned",
        "ident_part",
        "bucket_part",
        "day_part",
        "trunc_part",
        "evolved",
        "deletes_v2",
        "dv_v3",
        "eq_deletes_v2",
    ]:
        files += _check_table(rt, table)
    assert_true(files > 20, "the fixtures should span many data files")


def test_a_filtered_distributed_scan_equals_a_local_one() raises:
    """With a filter, the plan prunes files and each task applies the
    residual."""
    var rt = Runtime[ScanFile](workers=3)
    _ = _check_table(rt, "day_part", '[">=","id",3]')
    _ = _check_table(rt, "deletes_v2", '["is-null","amount"]')


comptime OUT = "build/iceberg-splits"


def count_rows(b: RecordBatch) -> Int:
    return b.num_rows


comptime CountRows = Task[RecordBatch, Int, count_rows]


def _local_rows(spec: ScanSpec) raises -> List[String]:
    var out = List[String]()
    for b in spec.scan().to_batches():
        _rows_into(b, out)
    sort(out)
    return out^


def _fixture(table: String, filter: String = "") raises -> ScanSpec:
    return ScanSpec(
        _current_metadata(table),
        filter=filter,
        rebase_from=String(WAREHOUSE),
        rebase_to=String(FIXTURES),
    )


def _distributed_rows[
    *Ts: TaskLike
](mut rt: Runtime[*Ts], var splits: List[ScanSplit]) raises -> List[String]:
    """Every row the splits return, through the driver, sorted."""
    var scan = start_scan(rt, splits^)
    var out = List[String]()
    while True:
        var r = scan.next(rt)
        if not r:
            break
        _rows_into(rt.take(r.value()), out)
    sort(out)
    return out^


def _check_splits(
    mut rt: Runtime[ScanSplitStream, CountRows],
    spec: ScanSpec,
    target_bytes: Int,
    max_splits: Int,
    label: String,
) raises -> Int:
    """Scans `spec` by splits, checks it against a local scan, and returns
    how many splits it ran."""
    var splits = plan_splits(spec, target_bytes, max_splits)
    var n = len(splits)
    var files = 0
    for s in splits:
        files += len(s.tasks)
    var got = _distributed_rows(rt, splits^)
    var want = _local_rows(spec)
    assert_equal(len(got), len(want), label + ": row counts differ")
    for k in range(len(want)):
        assert_equal(got[k], want[k], label + ": rows differ")
    print("   ", label, ":", files, "files in", n, "splits,", len(want), "rows")
    return n


def test_group_by_size() raises:
    assert_equal(len(group_by_size(List[Int](), 10, 4)), 0)
    var eight: List[Int] = [10, 10, 10, 10, 10, 10, 10, 10]
    var g = group_by_size(eight, 20, 100)
    assert_equal(len(g), 4)
    for s in g:
        assert_equal(len(s), 2)
    assert_equal(len(group_by_size(eight, 20, 3)), 3)  # the cap
    assert_equal(len(group_by_size(eight, 1, 100)), 8)  # one item each
    assert_equal(len(group_by_size(eight, 1 << 30, 100)), 1)
    # Skewed: the big item alone, the small ones spread over the rest, and
    # every item in exactly one split.
    var skew: List[Int] = [100, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 50]
    var gs = group_by_size(skew, 50, 4)
    assert_equal(len(gs), 4)
    var seen = List[Int](length=len(skew), fill=0)
    var loads = List[Int]()
    for s in gs:
        var load = 0
        for k in s:
            seen[k] += 1
            load += skew[k]
        loads.append(load)
    for c in seen:
        assert_equal(c, 1)
    sort(loads)
    assert_equal(loads[len(loads) - 1], 100)
    assert_true(loads[0] >= 15, "the small items spread over the splits")


def test_rendezvous_owner() raises:
    var four: List[String] = ["10.0.0.1:7001", "10.0.0.2:7001", "10.0.0.3:7001"]
    four.append("10.0.0.4:7001")
    assert_equal(rendezvous_owner("x", List[String]()), -1)
    var counts = List[Int](length=4, fill=0)
    var owners = List[Int]()
    for k in range(2000):
        var key = String("s3://bucket/t/data/part-", k, ".parquet")
        var o = rendezvous_owner(key, four)
        assert_equal(o, rendezvous_owner(key, four), "deterministic")
        counts[o] += 1
        owners.append(o)
    for c in counts:
        assert_true(c > 400 and c < 600, String("unbalanced: ", c))
    # Order doesn't matter: the same worker wins in any order.
    var rev: List[String] = [four[3], four[2], four[1], four[0]]
    for k in range(200):
        var key = String("s3://bucket/t/data/part-", k, ".parquet")
        assert_equal(rev[rendezvous_owner(key, rev)], four[owners[k]])
    # Losing worker 2 moves only its keys; adding a fifth moves keys only
    # to it.
    var three: List[String] = [four[0], four[1], four[3]]
    var five = four.copy()
    five.append("10.0.0.5:7001")
    var moved = 0
    for k in range(2000):
        var key = String("s3://bucket/t/data/part-", k, ".parquet")
        var was = four[owners[k]]
        var now = three[rendezvous_owner(key, three)]
        if owners[k] != 2:
            assert_equal(now, was, "a key of a remaining worker moved")
        var grown = five[rendezvous_owner(key, five)]
        if grown != was:
            assert_equal(grown, five[4], "a key moved between old workers")
            moved += 1
    assert_true(moved > 250 and moved < 550, String("moved ", moved))


def test_a_split_survives_encoding() raises:
    """A split, deletes and residual included, decodes to the same tasks,
    and they read the same rows."""
    var spec = _fixture("deletes_v2", '["is-null","amount"]')
    var splits = plan_splits(spec, 1 << 40, 1)
    assert_equal(len(splits), 1)
    var bytes = List[UInt8]()
    encode(splits[0], bytes)
    var pos = 0
    var back = decode[ScanSplit](Span(bytes), pos)
    assert_equal(pos, len(bytes))
    assert_equal(back.spec.metadata, spec.metadata)
    assert_equal(back.spec.filter, spec.filter)
    assert_equal(len(back.tasks), len(splits[0].tasks))
    var deletes = 0
    for k in range(len(back.tasks)):
        ref a = splits[0].tasks[k]
        ref b = back.tasks[k]
        assert_equal(a.data_file.file_path, b.data_file.file_path)
        assert_equal(len(a.delete_files), len(b.delete_files))
        assert_equal(a.residual, b.residual)
        assert_equal(a.data_sequence_number, b.data_sequence_number)
        deletes += len(b.delete_files)
    assert_true(deletes > 0, "the fixture has position deletes")
    var workers: List[String] = ["a:1", "b:1", "c:1"]
    var owner = split_owner(back, workers)
    assert_true(owner >= 0 and owner < 3)
    assert_equal(owner, split_owner(splits[0], workers))
    var got = List[String]()
    for b in back.spec.scan().to_batches_for_tasks(back.tasks.copy()):
        _rows_into(b, got)
    sort(got)
    var want = _local_rows(spec)
    assert_equal(len(got), len(want))
    for k in range(len(want)):
        assert_equal(got[k], want[k])


def test_split_scans_of_the_fixtures_equal_local_ones() raises:
    var rt = Runtime[ScanSplitStream, CountRows](workers=3)
    var splits = 0
    for table in [
        "unpartitioned",
        "ident_part",
        "bucket_part",
        "day_part",
        "trunc_part",
        "evolved",
        "deletes_v2",
        "dv_v3",
        "eq_deletes_v2",
    ]:
        var spec = _fixture(table)
        # One split per file, then two splits, then one for the table.
        splits += _check_splits(rt, spec, 1, 64, table + " by file")
        _ = _check_splits(rt, spec, 1, 2, table + " in two")
        _ = _check_splits(rt, spec, 1 << 40, 64, table + " in one")
    assert_true(splits > 20, "the fixtures should span many data files")
    # A filter that prunes files, and one that every task applies.
    _ = _check_splits(
        rt, _fixture("day_part", '[">=","id",3]'), 1, 64, "day_part"
    )
    _ = _check_splits(
        rt, _fixture("deletes_v2", '["is-null","amount"]'), 1, 64, "deletes"
    )
    # Projection.
    var cols: List[String] = ["id"]
    var spec = _fixture("dv_v3")
    spec.columns = cols^
    _ = _check_splits(rt, spec, 1, 64, "dv_v3 id only")


def test_written_tables() raises:
    """Many files with deletion vectors, a filter that prunes files, one
    file, and an empty table; and the batches handed to a next task without
    the driver fetching them."""
    var rt = Runtime[ScanSplitStream, CountRows](workers=4)
    var many = ScanSpec(
        write_demo_table(
            OUT, "many", files=12, rows=20_000, delete_grp=5, format_version=3
        )
    )
    var whole = plan_splits(many, 1 << 40, 64)
    assert_equal(len(whole), 1)
    for t in whole[0].tasks:
        assert_equal(len(t.delete_files), 1, "each file has a deletion vector")
    var third = whole[0].bytes() // 3 + 1
    assert_equal(_check_splits(rt, many, third, 64, "12 files in 3 splits"), 3)
    _ = _check_splits(rt, many, 1, 64, "12 files, one split each")
    # The id ranges are one file each, so the filter keeps 3 files.
    var pruned = ScanSpec(many.metadata.copy(), filter='["<","id",60000]')
    var kept = 0
    for s in plan_splits(pruned, 1, 64):
        kept += len(s.tasks)
    assert_equal(kept, 3, "the filter should prune all but 3 files")
    _ = _check_splits(rt, pruned, 1, 64, "12 files, filtered to 3")
    var none = ScanSpec(many.metadata.copy(), filter='["<","id",0]')
    assert_equal(len(plan_splits(none, 1, 64)), 0)
    _ = _check_splits(rt, none, 1, 64, "12 files, filtered to none")

    var one = ScanSpec(write_demo_table(OUT, "one", files=1, rows=5_000))
    assert_equal(_check_splits(rt, one, 1, 64, "one file"), 1)
    var empty = ScanSpec(write_demo_table(OUT, "empty", files=0, rows=0))
    assert_equal(_check_splits(rt, empty, 1, 64, "no snapshot"), 0)

    # The batches go to CountRows tasks; the driver reads only the counts.
    var scan = start_scan(rt, plan_splits(many, 1, 64))
    var counts = List[ObjectRef[Int]]()
    var stored = 0
    while True:
        var r = scan.next(rt)
        if not r:
            break
        if rt.location(r.value()) != "":
            stored += 1  # over 64 KiB: it stayed on its worker
        counts.append(rt.remote[CountRows](r.value()))
        rt.release(r.value())
    var total = 0
    for c in counts:
        total += rt.take(c)
    assert_equal(total, len(_local_rows(many)))
    assert_true(stored > 0, "large batches should stay on their workers")
    print(
        "    handed on:", len(counts), "batches,", stored, "stored on workers"
    )


def worker_pid(x: Int) -> Int:
    """The process ID of the worker that runs it."""
    return Int(external_call["getpid", c_int]())


comptime WorkerPid = Task[Int, Int, worker_pid]
comptime Placed = Runtime[ScanSplitStream, CountRows, WorkerPid]


def _joined(mut rt: Placed, n: Int) raises -> List[String]:
    """The workers, once `n` have said hello to the head."""
    var t0 = perf_counter_ns()
    while True:
        var w = rt.workers()
        if len(w) == n:
            return w^
        assert_true(
            Float64(perf_counter_ns() - t0) / 1e9 < 20.0,
            String("never ", n, " workers: ", len(w)),
        )
        sleep(0.05)


@fieldwise_init
struct _Placement(Movable):
    var owners: List[String]
    """Each split's preferred worker."""
    var ran: List[String]
    """The worker each split ran on, from the timeline."""


def _placed_scan(
    mut rt: Placed, spec: ScanSpec, want: List[String]
) raises -> _Placement:
    """Scans `spec` one split per file, checks its rows against `want`, and
    returns where each split was meant to go and where it ran."""
    var scan = start_scan(rt, plan_splits(spec, 1, 64))
    var out = List[String]()
    while True:
        var r = scan.next(rt)
        if not r:
            break
        _rows_into(rt.take(r.value()), out)
    sort(out)
    assert_equal(len(out), len(want), "row counts differ")
    for k in range(len(want)):
        assert_equal(out[k], want[k], "rows differ")
    var by_id = Dict[UInt64, String]()
    for sp in rt.spans():
        by_id[sp.object_id] = sp.worker
    var ran = List[String]()
    for id in scan.ids:
        ran.append(by_id.get(id, String()))
    return _Placement(scan.owners.copy(), ran^)


def test_splits_land_on_their_owners_and_a_lost_worker_moves_only_its_own() raises:
    """12 splits on 4 workers of 12 slots each, so every owner has room for
    all of its splits: each runs on its `split_owner`, the same worker on
    every scan. Then the owner of split 0 is killed: on the next scan the
    splits it owned run elsewhere, on their new owners among the 3 left, and
    every other split stays on the worker it ran on before."""
    _ = setenv("DISTA_WORKER_SLOTS", "12")
    var rt = Placed(workers=4)
    _ = unsetenv("DISTA_WORKER_SLOTS")
    var workers = _joined(rt, 4)
    var spec = ScanSpec(write_demo_table(OUT, "placed", files=12, rows=5_000))
    var want = _local_rows(spec)
    var first = _placed_scan(rt, spec, want)
    assert_equal(len(first.ran), 12)
    var owners_seen = Dict[String, Int]()
    for k in range(12):
        assert_true(first.owners[k] != "", String("split ", k, " unowned"))
        assert_equal(first.ran[k], first.owners[k], String("split ", k))
        owners_seen[first.owners[k]] = owners_seen.get(first.owners[k], 0) + 1
    assert_true(len(owners_seen) >= 2, "every split had one owner")
    for _ in range(2):
        var again = _placed_scan(rt, spec, want)
        for k in range(12):
            assert_equal(again.ran[k], first.ran[k], String("split ", k))

    var victim = first.owners[0]
    var probe = rt.remote[WorkerPid](0, prefer=victim)
    var pid = rt.get(probe)
    var on = String()
    for sp in rt.spans():
        if sp.object_id == probe.id:
            on = sp.worker
    assert_equal(on, victim, "the probe ran elsewhere")
    _ = external_call["kill", c_int](c_int(pid), c_int(9))
    var left = _joined(rt, 3)
    for w in left:
        assert_true(w != victim, "the killed worker is still listed")
    var after = _placed_scan(rt, spec, want)
    var moved = 0
    for k in range(12):
        if first.owners[k] == victim:
            assert_true(after.ran[k] != victim, String("split ", k))
            assert_equal(after.ran[k], after.owners[k], String("split ", k))
            moved += 1
        else:
            assert_equal(after.ran[k], first.ran[k], String("split ", k))
    assert_equal(moved, owners_seen[victim])
    print(
        "    12 splits on",
        len(workers),
        "workers, the same each scan; killing one moved its",
        moved,
        "and no other",
    )
    var status = Array[c_int, 1](fill=0)
    _ = external_call["waitpid", c_int](
        c_int(pid), status.unsafe_ptr(), c_int(0)
    )


def main() raises:
    TestSuite.discover_tests[__functions_in_module()]().run()
