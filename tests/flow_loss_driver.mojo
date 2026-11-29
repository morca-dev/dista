"""The driver tests/flow_loss.sh runs: a flow whose worker holding finished
results is killed. `FLOW_LOSS_CASE` picks the flow; every process the
script starts has it.

`map` (the default): every batch is 100 KB, more than a worker sends back
inline, so each stays on the worker that made it. `widen`, the first `Map`,
appends a line to `FLOW_LOSS_DIR/made-<pid>` for each batch it makes.
`seal`, the last, waits for `FLOW_LOSS_DIR/go`, so the first `Map`'s results
pile up on the workers, finished and not yet taken. The script kills the
worker that made the most of them, by its pid, and then makes `go`. The
batches it held are lost, and the flow reads their inputs again: the
results must be exact, with at least one rerun counted.

`partition`: a group-by, `Read[Rows]`, `Partition[Split, PARTS]` and
`Reduce[Merge]`. Each piece is a partition's dense counts and sums, 160 KB,
so it stays on the worker that made it; `split` appends a line to
`FLOW_LOSS_DIR/pieces-<pid>` for each. The last input's split writes
`blocking-<pid>` and waits for `go`, so the barrier can't pass. The script
kills the worker that made the most pieces, not the one blocking, then
makes `go`: the barrier finds the lost pieces, their inputs are read
again, and the result must be exact, with a rerun at the `Partition`.

`reduce`: the same flow, one reducer at a time; `merge` writes
`reducing-<pid>` and waits for `go`. The script kills the worker that made
the most pieces while the first reducer waits: a later reducer's pieces
are gone, and the flow must fail with a message naming the `Reduce` and the
partition, leaving nothing held at the head.
"""

from std.ffi import c_int, external_call
from std.os import getenv
from std.os.path import exists
from std.time import sleep

from dista import Emit, Runtime, Seq, Task, TaskMany, TaskStream, TaskWith
from dista.flow import Flow, Map, Partition, Read, Reduce

comptime INPUTS = 6
comptime ITEMS = 20
comptime SIZE = 100_000

comptime P_INPUTS = 8
comptime P_ITEMS = 5
comptime ROWS = 1_000
comptime KEYS = 40_000
comptime PARTS = 4
comptime PER_PART = KEYS // PARTS
"""Keys per partition: a piece holds a count and a sum for each, 160 KB."""


def _dir() -> String:
    return getenv("FLOW_LOSS_DIR")


def _mark(name: String, lines: Int = 1) raises:
    """Appends `lines` lines to `FLOW_LOSS_DIR/<name>-<pid>`."""
    var pid = external_call["getpid", c_int]()
    with open(String(_dir(), "/", name, "-", pid), "a") as f:
        for _ in range(lines):
            f.write("1\n")


def _wait_for_go() raises:
    var go = String(_dir(), "/go")
    for _ in range(600):
        if exists(go):
            return
        sleep(0.1)
    raise Error("no ", go, " after a minute")


# ── map ──────────────────────────────────────────────────────────────────


def batches(i: Int, mut out: Emit[String]) raises:
    """Input `i`'s batches: each names its input and item, padded to 100 KB."""
    for k in range(ITEMS):
        var head = String(i, ":", k, ":")
        out.put(head + String("x") * (SIZE - head.byte_length()))


def widen(b: String) raises -> String:
    """The batch with one more character, which leaves it on this worker."""
    _mark("made")
    return b + "y"


def seal(b: String) raises -> String:
    """The batch's input and item and its length, once `go` exists."""
    _wait_for_go()
    var parts = b.split(":")
    return String(parts[0], ":", parts[1], ":", b.byte_length())


# ── partition and reduce ─────────────────────────────────────────────────


def value(i: Int, b: Int, r: Int) -> Int:
    """Input `i`'s batch `b`'s row `r`: its key is `% KEYS`."""
    return (i * 1_000_003 + (b * ROWS + r) * 7_919) % 1_000_000_007


def rows(i: Int, mut out: Emit[Seq[Int]]) raises:
    """Input `i`'s batches of rows. The first batch starts with `i`, so
    `split` knows which input it has."""
    for b in range(P_ITEMS):
        var batch = Seq[Int]()
        if b == 0:
            batch.append(i)
        for r in range(ROWS):
            batch.append(value(i, b, r))
        out.put(batch)


def split(batches: Seq[Seq[Int]]) raises -> Seq[Seq[Int]]:
    """An input's rows counted and summed per key, dense, and split by
    `key % PARTS`: in piece `j`, key `j + PARTS * x`'s count is at `2x` and
    its sum at `2x + 1`. In `partition`, the last input waits for `go`."""
    var parts = List[Seq[Int]]()
    for _ in range(PARTS):
        parts.append(Seq[Int](List[Int](length=2 * PER_PART, fill=0)))
    var input = -1
    for b in range(len(batches)):
        ref batch = batches.items[b]
        var start = 0
        if b == 0:
            input = batch.items[0]
            start = 1
        for r in range(start, len(batch)):
            var v = batch.items[r]
            var key = v % KEYS
            var at = 2 * (key // PARTS)
            parts[key % PARTS].items[at] += 1
            parts[key % PARTS].items[at + 1] += (v // KEYS) % 100
    if getenv("FLOW_LOSS_CASE") == "partition" and input == P_INPUTS - 1:
        _mark("blocking")
        _wait_for_go()
    _mark("pieces", PARTS)
    return Seq[Seq[Int]](parts^)


def merge(j: Int, pieces: Seq[Seq[Int]]) raises -> Seq[Int]:
    """Partition `j`: every input's piece added up. In `reduce`, it waits
    for `go` first."""
    if getenv("FLOW_LOSS_CASE") == "reduce":
        _mark("reducing")
        _wait_for_go()
    var out = List[Int](length=2 * PER_PART, fill=0)
    for p in range(len(pieces)):
        ref piece = pieces.items[p]
        for x in range(len(piece)):
            out[x] += piece.items[x]
    return Seq[Int](out^)


comptime Batches = TaskStream[Int, String, batches]
comptime Widen = Task[String, String, widen]
comptime Seal = Task[String, String, seal]
comptime Rows = TaskStream[Int, Seq[Int], rows]
comptime Split = TaskMany[Seq[Seq[Int]], Seq[Int], split]
comptime Merge = TaskWith[Int, Seq[Int], Seq[Int], merge]

comptime Sealed = Flow[
    Read[Batches, streams=2, window=4],
    Map[Widen, budget=8],
    Map[Seal, budget=2],
]
comptime GroupBy = Flow[
    Read[Rows, streams=4], Partition[Split, PARTS, budget=8], Reduce[Merge]
]
comptime OneReducer = Flow[
    Read[Rows, streams=4],
    Partition[Split, PARTS, budget=8],
    Reduce[Merge, budget=1],
]

comptime RT = Runtime[Batches, Widen, Seal, Rows, Split, Merge]


def _inputs(n: Int) -> List[Int]:
    var inputs = List[Int]()
    for i in range(n):
        inputs.append(i)
    return inputs^


def map_case(mut rt: RT) raises:
    var run = Sealed.start(rt, _inputs(INPUTS))
    var by_input = List[List[String]](length=INPUTS, fill=List[String]())
    while True:
        var r = run.next(rt)
        if not r:
            break
        var done = r.take()
        for k in range(len(done.refs)):
            by_input[done.input].append(rt.take(done.refs[k]))
    var st = run.stats()
    print("stats:", st)
    for i in range(INPUTS):
        if len(by_input[i]) != ITEMS:
            raise Error("input ", i, " gave ", len(by_input[i]), " results")
        for k in range(ITEMS):
            var want = String(i, ":", k, ":", SIZE + 1)
            if by_input[i][k] != want:
                raise Error(
                    "result ", k, " of input ", i, " was ", by_input[i][k]
                )
    if st.reruns() < 1:
        raise Error("no input was read again")
    print(
        "PASS flow loss:",
        INPUTS * ITEMS,
        "results exact,",
        st.reruns(),
        "inputs read again",
    )


def _want() -> List[List[Int]]:
    """One process's dense counts and sums, per partition."""
    var want = List[List[Int]]()
    for _ in range(PARTS):
        want.append(List[Int](length=2 * PER_PART, fill=0))
    for i in range(P_INPUTS):
        for b in range(P_ITEMS):
            for r in range(ROWS):
                var v = value(i, b, r)
                var key = v % KEYS
                var at = 2 * (key // PARTS)
                want[key % PARTS][at] += 1
                want[key % PARTS][at + 1] += (v // KEYS) % 100
    return want^


def partition_case(mut rt: RT) raises:
    var run = GroupBy.start(rt, _inputs(P_INPUTS))
    var got = List[Seq[Int]](length=PARTS, fill=Seq[Int]())
    var handed = 0
    while True:
        var r = run.next(rt)
        if not r:
            break
        var done = r.take()
        got[done.input] = rt.take(done.refs[0])
        handed += 1
    var st = run.stats()
    print("stats:", st)
    if handed != PARTS:
        raise Error(handed, " partitions handed out, not ", PARTS)
    var want = _want()
    var counted = 0
    for j in range(PARTS):
        if len(got[j]) != len(want[j]):
            raise Error("partition ", j, " has ", len(got[j]), " values")
        for x in range(len(want[j])):
            if got[j].items[x] != want[j][x]:
                raise Error(
                    "partition ",
                    j,
                    " value ",
                    x,
                    " was ",
                    got[j].items[x],
                    ", not ",
                    want[j][x],
                )
            if x % 2 == 0:
                counted += want[j][x]
    if counted != P_INPUTS * P_ITEMS * ROWS:
        raise Error(counted, " rows counted")
    if st.ops[1].reruns < 1:
        raise Error("no input was read again at the Partition")
    # Every piece is 2 * PER_PART Ints, so each partition has at least
    # that many bytes from every input.
    for j in range(PARTS):
        if st.partition_bytes[j] < P_INPUTS * 16 * PER_PART:
            raise Error("partition ", j, " bytes ", st.partition_bytes[j])
    print(
        "PASS flow loss partition:",
        PARTS,
        "partitions exact,",
        st.ops[1].reruns,
        "inputs read again at the Partition",
    )


def reduce_case(mut rt: RT) raises:
    var run = OneReducer.start(rt, _inputs(P_INPUTS))
    var msg = String()
    var handed = 0
    try:
        while True:
            var r = run.next(rt)
            if not r:
                break
            var done = r.take()
            _ = rt.take(done.refs[0])
            handed += 1
    except e:
        msg = String(e)
    print("error:", msg)
    print("stats:", run.stats())
    if msg == "":
        raise Error("the flow didn't fail")
    if not msg.startswith("operator 2 (Reduce flow_loss_driver::merge)"):
        raise Error("the error doesn't name the Reduce: ", msg)
    if " failed on partition " not in msg:
        raise Error("the error doesn't name the partition: ", msg)
    if "lost after the reducers started" not in msg:
        raise Error("the error doesn't say when it was lost: ", msg)
    var held = rt.stats()
    print("head:", held)
    if held.objects != 0 or held.results + held.located + held.errors != 0:
        raise Error("the head still holds objects: ", held)
    print(
        "PASS flow loss reduce: failed cleanly after",
        handed,
        "partitions, nothing held",
    )


def main() raises:
    var rt = RT(workers=4)
    var which = getenv("FLOW_LOSS_CASE", "map")
    if which == "map":
        map_case(rt)
    elif which == "partition":
        partition_case(rt)
    elif which == "reduce":
        reduce_case(rt)
    else:
        raise Error("FLOW_LOSS_CASE is map, partition or reduce, not ", which)
