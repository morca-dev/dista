"""A `TaskMany`'s results kept on their worker whatever their size: the
`KEEP_ON_WORKER` bit of the result count, which a flow's `Partition` sets.

The frames first, with no processes: a program that doesn't set the flag
sends the bytes it sent before, and the head passes the flag on to the
worker in each frame that runs a `TaskMany`, again when it retries one on
another worker. Then in local mode: 2,000 pieces of 10 KB made with the flag
leave the head holding none of them, where without it the head holds all
2,000 (the head's resident memory is printed for both, at 496 and 2,000
pieces, as evidence: it isn't asserted, since Mojo's stays at its peak and
thresholds on it are flaky); a flow's `Partition` of 125 inputs into 16
pieces each keeps its pieces on the workers and its result is exact; and
with the store's room a quarter of the pieces, the rest spill, the result
is exact, and the store and the spill directory are empty once the run
ends."""

from std.ffi import c_int, external_call
from std.os import listdir, makedirs, remove, setenv, unsetenv
from std.os.path import exists
from std.sys import CompilationTarget
from std.testing import TestSuite, assert_equal, assert_false, assert_true
from std.time import sleep

from dista import Emit, ObjectRef, Runtime, Seq, TaskLike, TaskMany
from dista import TaskStream
from dista import TaskWith
from dista.client import Client, HeadStats
from dista.codec import get_scalar, put_scalar
from dista.conn import Conn
from dista.flow import Flow, Partition, Read, Reduce, partition_of
from dista.frame import (
    GATHER,
    KEEP_ON_WORKER,
    KIND_FREE,
    KIND_HELLO,
    KIND_RESULT,
    KIND_STORED,
    KIND_TASK,
    KIND_TASK_AFTER,
    KIND_TASK_INPUTS,
    KIND_TASK_MANY,
    KIND_WELCOME,
    MANY,
    MAX_MANY,
    ROLE_DRIVER,
    ROLE_WORKER,
    Frame,
    encode_addr,
    many_word,
    parse_many,
    read_frame,
    write_frame,
)
from dista.head import DRIVER_SHIFT, Head
from dista.socket import Listener, Stream, poll_readable, stream_pair
from dista.store import Location
from dista.worker import parse_task_inputs

comptime HASH: UInt64 = 0x5EED
comptime PARTS = 16
comptime PIECE = 10_000
"""Bytes of each piece's string in the hand-written runs."""
comptime INPUTS = 125
"""Inputs of the flows: 125 × 16 = 2,000 pieces."""
comptime KEYS = 6_800
"""Keys of every input: 425 a piece, about 10 KB of rows."""
comptime STORE = "build/test-partition-keep-store"
comptime SPILL = "build/test-partition-keep-spill"


# ---- The tasks ----


def make_pieces(m: Int) raises -> Seq[String]:
    """Task `m`'s 16 pieces of 10 KB, each its own letter."""
    var out = Seq[String]()
    for j in range(PARTS):
        out.append(String(chr(65 + (m + j) % 26)) * PIECE)
    return out^


@fieldwise_init
struct Row(Copyable, Movable):
    """A key's count and integer sum."""

    var key: Int
    var count: Int
    var total: Int


def value(m: Int, k: Int) -> Int:
    return (m * 31 + k * 7) % 100


def _rows(m: Int, batches: Int, mut out: Emit[Seq[Row]]) raises:
    """Input `m`'s row for every key, in `batches` batches."""
    var per = KEYS // batches
    for b in range(batches):
        var batch = Seq[Row]()
        for k in range(b * per, (b + 1) * per):
            batch.append(Row(k, 1, value(m, k)))
        out.put(batch)


def small_batches(m: Int, mut out: Emit[Seq[Row]]) raises:
    """4 batches of 1,700 rows, small enough to go through the head."""
    _rows(m, 4, out)


def large_batches(m: Int, mut out: Emit[Seq[Row]]) raises:
    """2 batches of 3,400 rows, over 64 KiB: they stay on their workers, so
    the partition task runs from a task-inputs frame."""
    _rows(m, 2, out)


def split_rows(batches: Seq[Seq[Row]]) raises -> Seq[Seq[Row]]:
    """An input's rows into `PARTS` pieces by `partition_of` of the key."""
    var parts = List[Seq[Row]]()
    for _ in range(PARTS):
        parts.append(Seq[Row]())
    for b in range(len(batches)):
        ref batch = batches.items[b]
        for i in range(len(batch)):
            ref r = batch.items[i]
            parts[partition_of(r.key, PARTS)].append(r.copy())
    return Seq[Seq[Row]](parts^)


def reduce_rows(j: Int, pieces: Seq[Seq[Row]]) raises -> Seq[Row]:
    """Partition `j`'s pieces, merged per key."""
    var sums = Dict[Int, Row]()
    for p in range(len(pieces)):
        ref piece = pieces.items[p]
        for i in range(len(piece)):
            ref r = piece.items[i]
            if r.key in sums:
                ref s = sums[r.key]
                s.count += r.count
                s.total += r.total
            else:
                sums[r.key] = r.copy()
    var out = Seq[Row]()
    for entry in sums.items():
        out.append(entry.value.copy())
    return out^


def piece_of(k: Int, pieces: Seq[String]) raises -> Int:
    """Piece `k`'s length, read by a task."""
    return pieces.items[k].byte_length()


comptime MakePieces = TaskMany[Int, String, make_pieces]
comptime PieceOf = TaskWith[Int, String, Int, piece_of]
comptime SmallBatches = TaskStream[Int, Seq[Row], small_batches]
comptime LargeBatches = TaskStream[Int, Seq[Row], large_batches]
comptime SplitRows = TaskMany[Seq[Seq[Row]], Seq[Row], split_rows]
comptime ReduceRows = TaskWith[Int, Seq[Row], Seq[Row], reduce_rows]


comptime Small = Flow[
    Read[SmallBatches], Partition[SplitRows, PARTS], Reduce[ReduceRows, 1]
]
"""One reducer at a time, so the pieces wait at the barrier."""
comptime Large = Flow[
    Read[LargeBatches], Partition[SplitRows, PARTS], Reduce[ReduceRows, 1]
]


# ---- Helpers ----


def _rss_of(pid: Int) -> Int:
    """Process `pid`'s resident bytes now, which for Mojo stay near their
    peak; 0 if they can't be read. A forked head starts with the driver's
    pages counted (on Linux), so the tests print its growth."""
    comptime if CompilationTarget.is_macos():
        # PROC_PIDTASKINFO (4): struct proc_taskinfo, whose second field is
        # pti_resident_size.
        var info = List[UInt8](length=96, fill=0)
        var n = external_call["proc_pidinfo", c_int](
            c_int(pid), c_int(4), UInt64(0), info.unsafe_ptr(), c_int(96)
        )
        if n < 16:
            return 0
        var rss = 0
        for k in range(8):
            rss |= Int(info[8 + k]) << (8 * k)
        return rss
    else:
        try:
            var text: String
            with open(String("/proc/", pid, "/status"), "r") as f:
                text = f.read()
            for line in text.splitlines():
                if line.startswith("VmRSS:"):
                    var fields = line.split()
                    return Int(fields[1]) * 1024
        except:
            pass
        return 0


def _mb(n: Int) -> String:
    return String(Float64(n // 10_000) / 100.0, " MB")


def _assert_empty[*Ts: TaskLike](mut rt: Runtime[*Ts]) raises:
    var st = rt.stats()
    assert_equal(st.objects, 0, String(st))
    assert_equal(st.results + st.located + st.errors, 0, String(st))


def _fresh(dir: String) raises:
    if not exists(dir):
        makedirs(dir)
    for name in listdir(dir):
        remove(String(dir, "/", name))


def _files(dir: String) raises -> Int:
    """Results in `dir`, written whole."""
    var n = 0
    for name in listdir(dir):
        if name.startswith("dista-") and not name.endswith(".tmp"):
            n += 1
    return n


def _inputs() -> List[Int]:
    var out = List[Int](capacity=INPUTS)
    for m in range(INPUTS):
        out.append(m)
    return out^


def _assert_exact(got: List[Seq[Row]]) raises:
    """Every key once, in its partition, with every input's count and sum."""
    assert_equal(len(got), PARTS)
    var seen = 0
    for j in range(PARTS):
        ref part = got[j]
        for i in range(len(part)):
            ref r = part.items[i]
            assert_equal(partition_of(r.key, PARTS), j)
            assert_equal(r.count, INPUTS)
            var want = 0
            for m in range(INPUTS):
                want += value(m, r.key)
            assert_equal(r.total, want)
            seen += 1
    assert_equal(seen, KEYS)


# ---- The frames ----


def test_the_count_carries_the_flag_in_its_top_bit() raises:
    assert_equal(many_word(16, False), UInt64(16))
    assert_equal(many_word(16, True), UInt64(16) | KEEP_ON_WORKER)
    assert_equal(KEEP_ON_WORKER, UInt64(1) << 63)
    var a = parse_many(many_word(16, True))
    assert_equal(a[0], 16)
    assert_true(a[1])
    var b = parse_many(16)
    assert_equal(b[0], 16)
    assert_false(b[1])
    assert_equal(parse_many(many_word(MAX_MANY, True))[0], MAX_MANY)
    for bad in [UInt64(0), KEEP_ON_WORKER, UInt64(MAX_MANY + 1)]:
        var refused = False
        try:
            _ = parse_many(bad)
        except e:
            refused = String(e).startswith("bad result count")
        assert_true(refused, String("took ", bad))


def _driver(var mine: Stream, peer: Stream) raises -> Client:
    """A client on `mine`, whose other end, `peer`, plays the head: a
    welcome is waiting for it, and its hello is read off."""
    var welcome = List[UInt8]()
    put_scalar[DType.uint64](welcome, 3)
    put_scalar[DType.uint64](welcome, 99)
    write_frame(peer, KIND_WELCOME, 0, 0, welcome)
    var c = Client(mine^, "", HASH)
    var hello = read_frame(peer)
    assert_equal(hello.value().kind, KIND_HELLO)
    return c^


def _sent(peer: Stream) raises -> Frame:
    var f = read_frame(peer)
    if not f:
        raise Error("the client hung up")
    return f.take()


def test_a_program_without_the_flag_sends_the_bytes_it_sent_before() raises:
    """Each `remote_many` form's frame, byte for byte as main wrote it before
    the flag; with the flag, only the count's top bit differs, and the copy
    the driver keeps to send again after a head restart has it too."""
    var pair = stream_pair()
    var peer = pair.pop()
    var c = _driver(pair.pop(), peer)
    for keep in [False, True]:
        # On a value: task-many, the count and then the encoded argument.
        var refs = c.remote_many[MakePieces](7, 4, keep_on_worker=keep)
        var f = _sent(peer)
        assert_equal(f.kind, KIND_TASK_MANY)
        assert_equal(f.object_id, refs[0].id)
        assert_equal(f.task_id, MakePieces.id())
        var want = List[UInt8]()
        put_scalar[DType.uint64](want, UInt64(4))
        if keep:
            want[7] |= 0x80
        put_scalar[DType.int64](want, 7)
        assert_true(f.payload == want, "task-many bytes changed")
        assert_true(c._subs[refs[0].id].payload == want, "resend differs")
        # On results, gathered: task-after, flags, count, inputs, IDs.
        var deps: List[ObjectRef[Int]] = [
            ObjectRef[Int](11),
            ObjectRef[Int](12),
        ]
        var more = c.remote_many[SplitRows](deps, 16, keep_on_worker=keep)
        f = _sent(peer)
        assert_equal(f.kind, KIND_TASK_AFTER)
        assert_equal(f.object_id, more[0].id)
        want = [MANY | GATHER]
        put_scalar[DType.uint64](want, UInt64(16))
        if keep:
            want[8] |= 0x80
        put_scalar[DType.uint64](want, UInt64(2))
        put_scalar[DType.uint64](want, UInt64(11))
        put_scalar[DType.uint64](want, UInt64(12))
        assert_true(f.payload == want, "task-after bytes changed")
        assert_true(c._subs[more[0].id].payload == want, "resend differs")
        # On one result: task-after without gather.
        var one = c.remote_many[MakePieces](
            ObjectRef[Int](13), 2, keep_on_worker=keep
        )
        f = _sent(peer)
        want = [MANY]
        put_scalar[DType.uint64](want, UInt64(2))
        if keep:
            want[8] |= 0x80
        put_scalar[DType.uint64](want, UInt64(1))
        put_scalar[DType.uint64](want, UInt64(13))
        assert_true(f.payload == want, "task-after bytes changed")
        _ = one[0].id
    _ = peer.fd
    _ = c._counter


def _connect(mut head: Head, mut peers: List[Stream]) raises -> Int:
    var pair = stream_pair()
    peers.append(pair.pop())
    return head._add_conn(Conn(pair.pop()))


def _hello(mut head: Head, i: Int, role: UInt8) raises:
    var hello: List[UInt8] = [role]
    put_scalar[DType.uint64](hello, HASH)
    if role == ROLE_WORKER:
        hello.extend(encode_addr([127, 0, 0, 1], 7000 + i))
    head._handle(i, Frame(KIND_HELLO, 0, 0, hello^))


def _number(head: Head, driver: Int) -> UInt64:
    for entry in head._driver_conn.items():
        if entry.value == driver:
            return entry.key
    return 0


def _task_frame(mut head: Head, w: Int, peer: Stream) raises -> Frame:
    """The next `TaskMany` the head sent worker `w`, past its other frames:
    task-many or task-inputs."""
    head._conns[w].flush()
    while True:
        var f = read_frame(peer)
        if not f:
            raise Error("the head hung up")
        var frame = f.take()
        if frame.kind == KIND_TASK_MANY or frame.kind == KIND_TASK_INPUTS:
            return frame^


def _after_many(n: Int, keep: Bool, deps: List[UInt64]) -> List[UInt8]:
    """A gathering task-after for a `TaskMany` of `n` results."""
    var body: List[UInt8] = [MANY | GATHER]
    put_scalar[DType.uint64](body, many_word(n, keep))
    put_scalar[DType.uint64](body, UInt64(len(deps)))
    for d in deps:
        put_scalar[DType.uint64](body, d)
    return body^


def test_the_head_passes_the_flag_on_and_keeps_it_for_a_retry() raises:
    """A task-many frame goes to the worker as it came; a task-after on a
    result the head holds goes as task-many with the flag in its count, and
    without the flag as before; both, retried on another worker once theirs
    is lost, keep it."""
    for keep in [False, True]:
        var head = Head(Listener(0), HASH, 2, False)
        var peers = List[Stream]()
        var driver = _connect(head, peers)
        _hello(head, driver, ROLE_DRIVER)
        var w1 = _connect(head, peers)
        _hello(head, w1, ROLE_WORKER)
        var d = _number(head, driver) << DRIVER_SHIFT
        var many = List[UInt8]()
        put_scalar[DType.uint64](many, many_word(4, keep))
        many.append(9)
        head._handle(driver, Frame(KIND_TASK_MANY, d | 1, 5, many.copy()))
        head._handle(driver, Frame(KIND_RESULT, d | 10, 0, [UInt8(42)]))
        head._handle(
            driver,
            Frame(KIND_TASK_AFTER, d | 20, 6, _after_many(3, keep, [d | 10])),
        )
        head._release_waiting()
        head._dispatch()
        var want = List[UInt8]()
        put_scalar[DType.uint64](want, UInt64(3))
        if keep:
            want[7] |= 0x80
        put_scalar[DType.int64](want, 1)
        want.append(42)
        for _ in range(2):
            var f = _task_frame(head, w1, peers[1])
            assert_equal(f.kind, KIND_TASK_MANY)
            if f.object_id == d | 1:
                assert_true(f.payload == many, "task-many changed")
            else:
                assert_equal(f.object_id, d | 20)
                assert_true(f.payload == want, "task-many from task-after")
        # The worker goes: both run again on the next, flag and all.
        var w2 = _connect(head, peers)
        _hello(head, w2, ROLE_WORKER)
        head._drop(w1)
        head._dispatch()
        for _ in range(2):
            var f = _task_frame(head, w2, peers[2])
            assert_equal(f.kind, KIND_TASK_MANY)
            if f.object_id == d | 1:
                assert_true(f.payload == many, "retried task-many changed")
            else:
                assert_true(f.payload == want, "retried task-after changed")
        _ = len(head._conns)
        _ = len(peers)


def test_task_inputs_carry_the_flag() raises:
    """A task-after on a result that lives on a worker goes as task-inputs,
    whose count has the flag, and again after a retry on another worker."""
    for keep in [False, True]:
        var head = Head(Listener(0), HASH, 1, False)
        var peers = List[Stream]()
        var driver = _connect(head, peers)
        _hello(head, driver, ROLE_DRIVER)
        var conns: List[Int] = [driver]
        for _ in range(2):
            var w = _connect(head, peers)
            _hello(head, w, ROLE_WORKER)
            conns.append(w)
        var d = _number(head, driver) << DRIVER_SHIFT
        # A result stored on one worker, `h`, the input of a `TaskMany`.
        head._handle(driver, Frame(KIND_TASK, d | 1, 5, [UInt8(1)]))
        head._dispatch()
        var h = 1 if len(head._inflight[conns[1]]) == 1 else 2
        var o = 3 - h
        var loc = Location([127, 0, 0, 1], 7000 + conns[h], "n", "", 100_000)
        head._handle(conns[h], Frame(KIND_STORED, d | 1, 0, loc.encode()))
        # Busy `h` with other tasks, so the `TaskMany` runs on the other
        # worker, `o`, which can then be lost without its input.
        var next = UInt64(2)
        while len(head._inflight[conns[h]]) == 0:
            head._handle(driver, Frame(KIND_TASK, d | next, 5, [UInt8(1)]))
            next += 1
            head._dispatch()
        for obj in head._inflight[conns[o]].copy():
            head._handle(conns[o], Frame(KIND_RESULT, obj, 0, List[UInt8]()))
        head._handle(
            driver,
            Frame(KIND_TASK_AFTER, d | 20, 6, _after_many(5, keep, [d | 1])),
        )
        head._release_waiting()
        head._dispatch()
        var f = _task_frame(head, conns[o], peers[o])
        assert_equal(f.kind, KIND_TASK_INPUTS)
        assert_equal(f.object_id, d | 20)
        var spec = parse_task_inputs(f.payload)
        assert_equal(spec.many, 5)
        assert_equal(spec.keep, keep)
        var pos = 1
        var word = get_scalar[DType.uint64](f.payload, pos)
        # The count as before the flag, the u64 after the flags byte, and
        # with it only the top bit more.
        assert_equal(word, many_word(5, keep))
        # `o` goes; once `h` is free, the task runs there, flag and all.
        head._drop(conns[o])
        for obj in head._inflight[conns[h]].copy():
            head._handle(conns[h], Frame(KIND_RESULT, obj, 0, List[UInt8]()))
        head._dispatch()
        var g = _task_frame(head, conns[h], peers[h])
        assert_equal(g.kind, KIND_TASK_INPUTS)
        assert_equal(g.object_id, d | 20)
        assert_true(g.payload == f.payload, "the retry's frame differs")
        _ = len(head._conns)
        _ = len(peers)


# ---- In local mode ----


def _hold_pieces(tasks: Int, keep: Bool) raises -> Tuple[HeadStats, Int]:
    """`tasks` × 16 pieces of 10 KB, all made and none released: the head's
    stats and resident memory then. A few are read back, by the driver and
    by a task, and then all released."""
    var rt = Runtime[MakePieces, PieceOf](workers=2)
    _ = rt.stats()
    var base = _rss_of(rt._pids[0])
    var refs = List[ObjectRef[String]]()
    for m in range(tasks):
        refs.extend(rt.remote_many[MakePieces](m, PARTS, keep_on_worker=keep))
    _ = rt.wait(refs, count=len(refs))
    var st = rt.stats()
    var rss = _rss_of(rt._pids[0]) - base
    for k in [0, 17, len(refs) - 1]:
        var m = k // PARTS
        var j = k % PARTS
        var s = rt.get(refs[k])
        assert_equal(s.byte_length(), PIECE)
        assert_equal(s.as_bytes()[0], UInt8(65 + (m + j) % 26))
        var mine = List[ObjectRef[String]]()
        for i in range(PARTS):
            mine.append(refs[m * PARTS + i])
        assert_equal(rt.take(rt.remote[PieceOf](j, mine)), PIECE)
        if keep:
            assert_true(rt.location(refs[k]) != "", "a kept piece came inline")
        else:
            assert_equal(rt.location(refs[k]), "")
    rt.release(refs)
    _assert_empty(rt)
    return (st^, rss)


def test_kept_pieces_stay_off_the_head() raises:
    """2,000 pieces of 10 KB: without the flag the head holds every one,
    with it none, and each is read the same."""
    var rows = List[String]()
    for tasks in [INPUTS // 4, INPUTS]:
        for keep in [False, True]:
            var got = _hold_pieces(tasks, keep)
            ref st = got[0]
            var n = tasks * PARTS
            if keep:
                assert_equal(st.results, 0, String(st))
                assert_equal(st.located, n, String(st))
            else:
                assert_equal(st.results, n, String(st))
                assert_equal(st.located, 0, String(st))
            rows.append(
                String(
                    "  ",
                    n,
                    " pieces, keep_on_worker=",
                    keep,
                    ": head RSS grew ",
                    _mb(got[1]),
                    "; ",
                    st,
                )
            )
    for r in rows:
        print(r)


def test_a_partitions_pieces_stay_on_their_workers() raises:
    """125 inputs, 16 pieces each of about 10 KB: once the first partition's
    result is out, the head holds none of the other pieces' bytes, only
    their locations; the result is exact."""
    var rt = Runtime[SmallBatches, SplitRows, ReduceRows](workers=4)
    _ = rt.stats()
    var base = _rss_of(rt._pids[0])
    var run = Small.start(rt, _inputs())
    var got = List[Seq[Row]](length=PARTS, fill=Seq[Row]())
    var first = True
    var peak = 0
    while True:
        var r = run.next(rt)
        if not r:
            break
        var done = r.take()
        if first:
            first = False
            var st = rt.stats()
            peak = _rss_of(rt._pids[0])
            print("   at the first partition's result:", st)
            # Partition 0's result, maybe 1's reducer's: no piece.
            assert_true(st.results <= 2, String(st))
            # Every other partition's pieces, but one's being reduced.
            assert_true(st.located >= (PARTS - 2) * INPUTS, String(st))
        got[done.input] = rt.take(done.refs[0])
    var st = run.stats()
    print("  ", st)
    print(
        "   head RSS at the start", _mb(base), "and the first result", _mb(peak)
    )
    assert_equal(st.unsized_pieces, 0)
    var bytes = 0
    for j in range(PARTS):
        bytes += st.partition_bytes[j]
    # 6,800 rows of three Ints from each input, and a count per piece.
    assert_equal(bytes, INPUTS * (KEYS * 24 + PARTS * 8))
    _assert_exact(got)
    _assert_empty(rt)


def test_pieces_past_the_store_spill_and_are_removed() raises:
    """With room in the store for a quarter of the pieces, the rest spill;
    the result is exact, and the store and the spill directory are empty
    once the run ends. The batches are large, so the partition tasks run
    from task-inputs frames."""
    _fresh(STORE)
    _fresh(SPILL)
    comptime WORKERS = 4
    var pieces = INPUTS * (KEYS * 24 + PARTS * 8)
    # The batches go into the store first, and are freed as their input's
    # partition task settles; a quarter of the pieces' bytes, across the
    # workers.
    _ = setenv("DISTA_STORE_DIR", STORE)
    _ = setenv("DISTA_SPILL_DIR", SPILL)
    _ = setenv("DISTA_STORE_BYTES", String(pieces // 4 // WORKERS))
    var rt = Runtime[LargeBatches, SplitRows, ReduceRows](workers=WORKERS)
    _ = unsetenv("DISTA_STORE_DIR")
    _ = unsetenv("DISTA_SPILL_DIR")
    _ = unsetenv("DISTA_STORE_BYTES")
    var run = Large.start(rt, _inputs())
    var got = List[Seq[Row]](length=PARTS, fill=Seq[Row]())
    var first = True
    var spilled = 0
    var stored = 0
    while True:
        var r = run.next(rt)
        if not r:
            break
        var done = r.take()
        if first:
            first = False
            spilled = _files(SPILL)
            stored = _files(STORE)
        got[done.input] = rt.take(done.refs[0])
    print(
        "   at the first partition's result:",
        stored,
        "results in the store,",
        spilled,
        "spilled",
    )
    # About three quarters of 2,000, less partition 0's and the batches'.
    assert_true(spilled >= INPUTS * PARTS // 2, String(spilled, " spilled"))
    assert_true(stored > 0, "nothing in the store")
    _assert_exact(got)
    _assert_empty(rt)
    # The head has freed everything; its frees reach the workers soon after.
    for _ in range(100):
        if _files(SPILL) + _files(STORE) == 0:
            break
        sleep(0.05)
    assert_equal(_files(SPILL), 0, "spill files left")
    assert_equal(_files(STORE), 0, "store files left")


def main() raises:
    TestSuite.discover_tests[__functions_in_module()]().run()
