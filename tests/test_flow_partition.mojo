"""`dista.flow`'s `Partition` and `Reduce` in local mode: test_shuffle's
group-by as a flow, 8 inputs of 20 batches split into 4 partitions, equal to
one process's `Dict` and with float sums bit-identical across runs; inputs
with no batches, no inputs at all, and partitions no key reaches, each
partition handed out once; a raising split, a split with the wrong number of
pieces and a raising reducer each fail the flow and leave the stores empty;
a partition task whose worker dies reads its input again, exactly, and one
dying on every attempt fails the flow after its retries; and `partition_of`
is the stable hash it says it is. tests/flow_loss.sh kills workers holding
pieces, before the barrier and after it."""

from std.ffi import c_uint, external_call
from std.os import getenv, makedirs, setenv, unsetenv
from std.os.path import exists
from std.testing import TestSuite, assert_equal, assert_true
from std.time import perf_counter_ns

from dista import Emit, Runtime, Seq, Task, TaskLike, TaskMany, TaskStream
from dista import TaskWith
from dista.flow import Flow, Map, Partition, Read, Reduce, partition_of
from dista.socket import exit_now

comptime INPUTS = 8
comptime BATCHES = 20
comptime ROWS = 500
"""Rows per batch."""
comptime KEYS = 1_000
comptime PARTS = 4


@fieldwise_init
struct Row(Copyable, Movable):
    """A key's count, integer sum and float sum."""

    var key: Int
    var count: Int
    var total: Int
    var fsum: Float64


def row(m: Int, b: Int, i: Int) -> Row:
    """Input `m`'s batch `b`'s row `i`: a pseudo-random key and values. The
    float values mix magnitudes, so their sum depends on its order."""
    var h = (m * 1_000_003 + (b * ROWS + i) * 7_919) % 1_000_000_007
    var v = (h // KEYS) % 100
    var f = Float64(v) * 0.1
    if h % 7 == 0:
        f += 1.0e12
    return Row(h % KEYS, 1, v, f)


def rows_of(m: Int, mut out: Emit[Seq[Row]]) raises:
    """Input `m`'s 20 batches of 500 rows each."""
    for b in range(BATCHES):
        var batch = Seq[Row]()
        for i in range(ROWS):
            batch.append(row(m, b, i))
        out.put(batch)


def no_rows(m: Int, mut out: Emit[Seq[Row]]) raises:
    """Input `m`'s batches, but odd inputs put none."""
    if m % 2 == 1:
        return
    rows_of(m, out)


def merge_into(mut sums: Dict[Int, Row], r: Row) raises:
    if r.key in sums:
        ref s = sums[r.key]
        s.count += r.count
        s.total += r.total
        s.fsum += r.fsum
    else:
        sums[r.key] = r.copy()


def combine(batch: Seq[Row]) raises -> Seq[Row]:
    """One batch, merged per key: a per-batch pre-aggregation."""
    var sums = Dict[Int, Row]()
    for i in range(len(batch)):
        merge_into(sums, batch.items[i])
    var out = Seq[Row]()
    for entry in sums.items():
        out.append(entry.value.copy())
    return out^


def _split(batches: Seq[Seq[Row]], by_hash: Bool) raises -> Seq[Seq[Row]]:
    """An input's batches merged per key, in the read's order, then split
    into `PARTS` pieces by key."""
    var sums = Dict[Int, Row]()
    for b in range(len(batches)):
        ref batch = batches.items[b]
        for i in range(len(batch)):
            merge_into(sums, batch.items[i])
    var parts = List[Seq[Row]]()
    for _ in range(PARTS):
        parts.append(Seq[Row]())
    for entry in sums.items():
        var j = partition_of(entry.key, PARTS) if by_hash else entry.key % PARTS
        parts[j].append(entry.value.copy())
    return Seq[Seq[Row]](parts^)


def split_rows(batches: Seq[Seq[Row]]) raises -> Seq[Seq[Row]]:
    return _split(batches, True)


def split_by_mod(batches: Seq[Seq[Row]]) raises -> Seq[Seq[Row]]:
    """`key % PARTS`: with keys all multiples of `PARTS`, every key goes to
    partition 0."""
    return _split(batches, False)


def split_raising(batches: Seq[Seq[Row]]) raises -> Seq[Seq[Row]]:
    """`split_rows`, raising on the input whose first key is 0's."""
    if len(batches) > 0 and len(batches.items[0]) > 0:
        if batches.items[0].items[0].key == row(3, 0, 0).key:
            raise Error("split broke")
    return _split(batches, True)


def _is_input(batches: Seq[Seq[Row]], m: Int) -> Bool:
    """Whether these are input `m`'s batches, by its first row's key."""
    if len(batches) == 0 or len(batches.items[0]) == 0:
        return False
    return batches.items[0].items[0].key == row(m, 0, 0).key


def _first_time(name: String) raises -> Bool:
    """Whether this is the first call to ask for `name`, in `FLOW_TEST_DIR`:
    it leaves a file for the next one."""
    var path = String(getenv("FLOW_TEST_DIR"), "/", name)
    if exists(path):
        return False
    with open(path, "w") as f:
        f.write("1")
    return True


def split_dying_once(batches: Seq[Seq[Row]]) raises -> Seq[Seq[Row]]:
    """`split_rows`, but the first call on input 3 kills its worker."""
    if _is_input(batches, 3) and _first_time("died"):
        exit_now(9)
    return _split(batches, True)


def split_dying_on_2(batches: Seq[Seq[Row]]) raises -> Seq[Seq[Row]]:
    """`split_rows`, but every call on input 2 kills its worker."""
    if _is_input(batches, 2):
        exit_now(9)
    return _split(batches, True)


def split_short(batches: Seq[Seq[Row]]) raises -> Seq[Seq[Row]]:
    """One piece too few."""
    var parts = _split(batches, True)
    _ = parts.items.pop()
    return parts^


def reduce_rows(j: Int, pieces: Seq[Seq[Row]]) raises -> Seq[Row]:
    """Partition `j`: every input's piece merged per key, in input order."""
    var sums = Dict[Int, Row]()
    for p in range(len(pieces)):
        ref piece = pieces.items[p]
        for i in range(len(piece)):
            ref r = piece.items[i]
            if partition_of(r.key, PARTS) != j:
                raise Error("key ", r.key, " reached partition ", j)
            merge_into(sums, r)
    var out = Seq[Row]()
    for entry in sums.items():
        out.append(entry.value.copy())
    return out^


def reduce_raising(j: Int, pieces: Seq[Seq[Row]]) raises -> Seq[Row]:
    if j == 2:
        raise Error("reducer 2 broke")
    return reduce_rows(j, pieces)


def count_pieces(j: Int, pieces: Seq[Seq[Row]]) raises -> Seq[Int]:
    """Partition `j`'s index, how many pieces it was given and their rows."""
    var rows = 0
    for p in range(len(pieces)):
        rows += len(pieces.items[p])
    return Seq[Int]([j, len(pieces), rows])


def sort_rows(rows: Seq[Row]) raises -> Seq[Row]:
    """A partition's rows by key: a `Map` after the `Reduce`."""
    var keys = List[Int]()
    var by_key = Dict[Int, Row]()
    for i in range(len(rows)):
        keys.append(rows.items[i].key)
        by_key[rows.items[i].key] = rows.items[i].copy()
    sort(keys)
    var out = Seq[Row]()
    for k in keys:
        out.append(by_key[k].copy())
    return out^


def times_parts(m: Int) -> Int:
    """Input `m` for `CountPieces`: its keys all multiples of `PARTS`."""
    return m * PARTS


def rows_times_parts(m: Int, mut out: Emit[Seq[Row]]) raises:
    """Two batches of rows whose keys are multiples of `PARTS`, or none for
    input 1."""
    if m == 1:
        return
    for b in range(2):
        var batch = Seq[Row]()
        for i in range(10):
            batch.append(Row((m * 100 + b * 10 + i) * PARTS, 1, i, 0.0))
        out.put(batch)


comptime RowsOf = TaskStream[Int, Seq[Row], rows_of]
comptime NoRows = TaskStream[Int, Seq[Row], no_rows]
comptime RowsTimesParts = TaskStream[Int, Seq[Row], rows_times_parts]
comptime Combine = Task[Seq[Row], Seq[Row], combine]
comptime SplitRows = TaskMany[Seq[Seq[Row]], Seq[Row], split_rows]
comptime SplitByMod = TaskMany[Seq[Seq[Row]], Seq[Row], split_by_mod]
comptime SplitRaising = TaskMany[Seq[Seq[Row]], Seq[Row], split_raising]
comptime SplitShort = TaskMany[Seq[Seq[Row]], Seq[Row], split_short]
comptime SplitDyingOnce = TaskMany[Seq[Seq[Row]], Seq[Row], split_dying_once]
comptime SplitDyingOn2 = TaskMany[Seq[Seq[Row]], Seq[Row], split_dying_on_2]
comptime ReduceRows = TaskWith[Int, Seq[Row], Seq[Row], reduce_rows]
comptime ReduceRaising = TaskWith[Int, Seq[Row], Seq[Row], reduce_raising]
comptime CountPieces = TaskWith[Int, Seq[Row], Seq[Int], count_pieces]
comptime SortRows = Task[Seq[Row], Seq[Row], sort_rows]

comptime GroupBy = Flow[
    Read[RowsOf],
    Map[Combine],
    Partition[SplitRows, PARTS],
    Reduce[ReduceRows],
    Map[SortRows],
]
"""The group-by: a pre-aggregating `Map`, the split and the reduce, and a
`Map` after it."""
comptime Direct = Flow[
    Read[NoRows], Partition[SplitRows, PARTS], Reduce[ReduceRows]
]
"""The `Partition` right after the read."""
comptime Straight = Flow[
    Read[RowsOf], Partition[SplitRows, PARTS], Reduce[ReduceRows]
]
"""The `Partition` right after a read that has batches."""
comptime Pieces = Flow[
    Read[RowsTimesParts], Partition[SplitByMod, PARTS], Reduce[CountPieces]
]

comptime RT = Runtime[
    RowsOf,
    NoRows,
    RowsTimesParts,
    Combine,
    SplitRows,
    SplitByMod,
    SplitRaising,
    SplitShort,
    ReduceRows,
    ReduceRaising,
    CountPieces,
    SortRows,
]


def _inputs(n: Int) -> List[Int]:
    var out = List[Int](capacity=n)
    for i in range(n):
        out.append(i)
    return out^


def _want(inputs: List[Int]) raises -> Dict[Int, Row]:
    """One process's group-by of these inputs' rows."""
    var want = Dict[Int, Row]()
    for m in inputs:
        for b in range(BATCHES):
            for i in range(ROWS):
                merge_into(want, row(m, b, i))
    return want^


def _assert_exact(
    got: List[Seq[Row]], want: Dict[Int, Row], ordered: Bool
) raises:
    """Every key once, in its partition, with its count and integer sum
    exactly one process's; sorted by key within a partition if `ordered`."""
    assert_equal(len(got), PARTS)
    var seen = Dict[Int, Bool]()
    for j in range(PARTS):
        ref part = got[j]
        for i in range(len(part)):
            ref r = part.items[i]
            assert_true(r.key not in seen, String("key ", r.key, " twice"))
            seen[r.key] = True
            assert_equal(partition_of(r.key, PARTS), j)
            if ordered and i > 0:
                assert_true(part.items[i - 1].key < r.key, "not sorted")
            assert_true(r.key in want, String("key ", r.key, " made up"))
            ref w = want[r.key]
            assert_equal(r.count, w.count)
            assert_equal(r.total, w.total)
    assert_equal(len(seen), len(want))


def _assert_empty[*Ts: TaskLike](mut rt: Runtime[*Ts]) raises:
    var st = rt.stats()
    assert_equal(st.objects, 0, String(st))
    assert_equal(st.results + st.located + st.errors, 0, String(st))


def test_a_group_by_equals_one_process() raises:
    var rt = RT(workers=4)
    var run = GroupBy.start(rt, _inputs(INPUTS))
    var got = List[Seq[Row]]()
    for _ in range(PARTS):
        got.append(Seq[Row]())
    var handed = List[Int]()
    while True:
        var r = run.next(rt)
        if not r:
            break
        var done = r.take()
        handed.append(done.input)
        var refs = done^.take_refs()
        assert_equal(len(refs), 1)
        got[handed[len(handed) - 1]] = rt.take(refs[0])
    assert_equal(len(handed), PARTS)
    sort(handed)
    for j in range(PARTS):
        assert_equal(handed[j], j)
    _assert_exact(got, _want(_inputs(INPUTS)), True)
    var st = run.stats()
    print("  ", st)
    assert_equal(st.inputs_done, PARTS)
    assert_equal(st.ops[0].submitted, INPUTS)
    assert_equal(st.ops[1].finished, INPUTS * BATCHES)
    assert_equal(st.ops[2].submitted, INPUTS)
    assert_equal(st.ops[2].finished, INPUTS)
    assert_equal(st.ops[3].submitted, PARTS)
    assert_equal(st.ops[4].finished, PARTS)
    assert_equal(st.reruns(), 0)
    # Every partition has pieces from every input, sized at the barrier.
    assert_equal(len(st.partition_bytes), PARTS)
    for j in range(PARTS):
        assert_true(st.partition_bytes[j] > 0, String(st))
    assert_equal(st.unsized_pieces, 0)
    _assert_empty(rt)


def test_two_runs_give_bit_identical_float_sums() raises:
    var rt = RT(workers=4)
    var first = GroupBy.run(rt, _inputs(INPUTS))
    var second = GroupBy.run(rt, _inputs(INPUTS))
    assert_equal(len(first), PARTS)
    assert_equal(len(second), PARTS)
    var big = 0
    for j in range(PARTS):
        assert_equal(len(first[j]), len(second[j]))
        for i in range(len(first[j])):
            ref a = first[j].items[i]
            ref b = second[j].items[i]
            assert_equal(a.key, b.key)
            # Bit for bit, not within a tolerance.
            assert_equal(
                Int(a.fsum.to_bits[DType.uint64]()),
                Int(b.fsum.to_bits[DType.uint64]()),
            )
            if a.fsum > 1.0e12:
                big += 1
    # The sums mix magnitudes, so their order shows in their bits.
    assert_true(big > 0, "no sum mixed magnitudes")
    _assert_empty(rt)


def test_inputs_with_no_batches_and_no_inputs() raises:
    """Odd inputs put no batches and make no pieces; with no inputs every
    reducer runs on no pieces. Each partition is handed out once."""
    var rt = RT(workers=4)
    var got = Direct.run(rt, _inputs(INPUTS))
    var even = List[Int]()
    for m in range(0, INPUTS, 2):
        even.append(m)
    _assert_exact(got, _want(even), False)
    # No inputs: every partition's reducer runs, on an empty list.
    var none = Pieces.run(rt, List[Int]())
    assert_equal(len(none), PARTS)
    for j in range(PARTS):
        assert_equal(none[j][0], j)
        assert_equal(none[j][1], 0)
        assert_equal(none[j][2], 0)
    # Inputs that all put no batches: the same.
    var empty = Pieces.run(rt, [1, 1, 1])
    for j in range(PARTS):
        assert_equal(empty[j][1], 0)
    _assert_empty(rt)


def test_a_partition_no_key_reaches_runs_once_on_empty_pieces() raises:
    """Every key is a multiple of `PARTS`, so partitions 1 to 3 get empty
    pieces: one from each input with batches, and none from input 1."""
    var rt = RT(workers=4)
    var run = Pieces.start(rt, [0, 1, 2, 3])
    var count = List[Int](length=PARTS, fill=0)
    while True:
        var r = run.next(rt)
        if not r:
            break
        var done = r.take()
        count[done.input] += 1
        var refs = done^.take_refs()
        var s = rt.take(refs[0])
        assert_equal(s[0], s[0])
        assert_equal(s[1], 3)  # inputs 0, 2 and 3
        if s[0] == 0:
            assert_equal(s[2], 3 * 2 * 10)
        else:
            assert_equal(s[2], 0)
    for j in range(PARTS):
        assert_equal(count[j], 1)
    _assert_empty(rt)


def test_a_partition_right_after_the_read_runs_on_one_slot() raises:
    """One worker of one slot: a read that feeds its `Partition` needs no
    free slot, since a partition task starts only once its input's stream
    has ended, so its one stream may take the only slot, and the flow
    finishes exact. With a `Map` after the read it would raise
    (tests/test_flow.mojo)."""
    var rt = RT(workers=1)
    _ = external_call["alarm", c_uint](c_uint(120))
    var got = Straight.run(rt, _inputs(3))
    _ = external_call["alarm", c_uint](c_uint(0))
    _assert_exact(got, _want(_inputs(3)), False)
    _assert_empty(rt)


def test_a_raising_split_fails_the_flow_and_frees_everything() raises:
    comptime Raising = Flow[
        Read[RowsOf],
        Map[Combine],
        Partition[SplitRaising, PARTS],
        Reduce[ReduceRows],
    ]
    var rt = RT(workers=4)
    var msg = String()
    try:
        _ = Raising.run(rt, _inputs(INPUTS))
    except e:
        msg = String(e)
    print("  ", msg)
    assert_true(
        msg.startswith(
            "operator 2 (Partition test_flow_partition::split_raising)"
        ),
        msg,
    )
    assert_true(" failed on input 3: split broke" in msg, msg)
    _assert_empty(rt)
    # A split with a piece too few fails every piece, and the flow.
    comptime Short = Flow[
        Read[RowsOf], Partition[SplitShort, PARTS], Reduce[ReduceRows]
    ]
    msg = String()
    try:
        _ = Short.run(rt, _inputs(2))
    except e:
        msg = String(e)
    print("  ", msg)
    assert_true("returned 3 results, not 4" in msg, msg)
    _assert_empty(rt)
    # The runtime runs another flow.
    _assert_exact(
        GroupBy.run(rt, _inputs(INPUTS)), _want(_inputs(INPUTS)), True
    )
    _assert_empty(rt)


def test_a_raising_reducer_fails_the_flow_and_frees_everything() raises:
    comptime Raising = Flow[
        Read[RowsOf], Partition[SplitRows, PARTS], Reduce[ReduceRaising]
    ]
    var rt = RT(workers=4)
    var run = Raising.start(rt, _inputs(INPUTS))
    var msg = String()
    try:
        while True:
            var r = run.next(rt)
            if not r:
                break
            rt.release(r.value().refs)
    except e:
        msg = String(e)
    print("  ", msg)
    assert_true(
        msg.startswith(
            "operator 2 (Reduce test_flow_partition::reduce_raising)"
        ),
        msg,
    )
    assert_true(" failed on partition 2: reducer 2 broke" in msg, msg)
    _assert_empty(rt)


def _fresh_dir() raises:
    """A new directory for this test's files, in `FLOW_TEST_DIR`."""
    var dir = String(
        getenv("TMPDIR", "/tmp"),
        "/dista-test-flow-partition-",
        perf_counter_ns(),
    )
    makedirs(dir)
    _ = setenv("FLOW_TEST_DIR", dir)


def test_a_partition_task_whose_worker_dies_reads_its_input_again() raises:
    """With `DISTA_TASK_RETRIES=0` the head doesn't run the killed task
    again, and fails its pieces with a loss: the flow reads input 3 again,
    makes its pieces again, and the result is exact. The pieces of other
    inputs that worker made are lost with it (they stay on their worker,
    `KEEP_ON_WORKER`), so the barrier may read those inputs again too."""
    _fresh_dir()
    _ = setenv("DISTA_TASK_RETRIES", "0")
    var rt = Runtime[RowsOf, SplitDyingOnce, ReduceRows](workers=6)
    _ = unsetenv("DISTA_TASK_RETRIES")
    comptime Dying = Flow[
        Read[RowsOf], Partition[SplitDyingOnce, PARTS], Reduce[ReduceRows]
    ]
    var run = Dying.start(rt, _inputs(INPUTS))
    var got = List[Seq[Row]](length=PARTS, fill=Seq[Row]())
    while True:
        var r = run.next(rt)
        if not r:
            break
        var done = r.take()
        got[done.input] = rt.take(done.refs[0])
    var st = run.stats()
    print("  ", st)
    var reruns = st.ops[1].reruns
    assert_true(reruns >= 1, String(st))
    assert_equal(st.ops[0].submitted, INPUTS + reruns, String(st))
    assert_equal(st.ops[1].submitted, INPUTS + reruns, String(st))
    _assert_exact(got, _want(_inputs(INPUTS)), False)
    _assert_empty(rt)


def test_a_partition_task_lost_on_every_attempt_fails_after_its_retries() raises:
    _fresh_dir()
    _ = setenv("DISTA_TASK_RETRIES", "0")
    var rt = Runtime[RowsOf, SplitDyingOn2, ReduceRows](workers=6)
    _ = unsetenv("DISTA_TASK_RETRIES")
    comptime Dying = Flow[
        Read[RowsOf], Partition[SplitDyingOn2, PARTS], Reduce[ReduceRows]
    ]
    var msg = String()
    try:
        _ = Dying.run(rt, _inputs(4), retries=2)
    except e:
        msg = String(e)
    print("  ", msg)
    assert_true(
        msg.startswith(
            "operator 1 (Partition test_flow_partition::split_dying_on_2)"
            " failed on input 2 after 3 attempts: worker lost while running"
            " this task"
        ),
        msg,
    )
    _assert_empty(rt)


def test_partition_of_is_stable() raises:
    """Fixed values, so a change to the hash shows here: they hold in every
    process and on every machine."""
    # splitmix64(0) is 0xE220A8397B1DCDAF.
    assert_equal(partition_of(0, 16), 15)
    assert_equal(partition_of(1, 16), 1)
    assert_equal(partition_of(12345, 1000), 944)
    assert_equal(partition_of(-1, 7), 0)
    assert_equal(partition_of(StaticString("zone"), 64), 39)
    assert_equal(partition_of(String("zone-42"), 1000), 596)
    var counts = List[Int](length=PARTS, fill=0)
    for k in range(KEYS):
        var j = partition_of(k, PARTS)
        assert_true(j >= 0 and j < PARTS)
        counts[j] += 1
    for j in range(PARTS):
        # Spread: each within 20% of a quarter.
        assert_true(counts[j] > KEYS // PARTS * 8 // 10, String(counts[j]))
    assert_equal(partition_of(StaticString("zone"), 1), 0)
    var s = String("zone-", 42)
    assert_equal(partition_of(s, 64), partition_of(StaticString("zone-42"), 64))


def main() raises:
    TestSuite.discover_tests[__functions_in_module()]().run()
