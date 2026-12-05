"""A preferred worker or node when submitting a task (`prefer=` on
`rt.remote` and `rt.stream`).

The frames first, with no processes: a task without a preference sends the
bytes it sent before; one with a preference sends a prefer frame just before
its task frame, but only to a head whose welcome says it reads them, so an
older head never sees the new kind. Then the scheduler, driving a `Head`
directly as tests/test_head_queue.mojo does: a task goes to the worker it
prefers while that worker has a slot free, and to another worker when it is
busy, unknown or gone; a node preference works the same way; and tasks
without a preference are placed exactly as before. Last, in local mode: a
task runs on the worker it asked for, and still runs, at once, when that
worker is busy, unknown or killed.
"""

from std.ffi import c_int, external_call
from std.testing import TestSuite, assert_equal, assert_true
from std.time import perf_counter_ns, sleep

from dista import ObjectRef, Runtime, Task
from dista.client import Client
from dista.codec import get_scalar, put_scalar
from dista.conn import Conn
from dista.frame import (
    HEAD_READS_PREFER,
    KIND_HELLO,
    KIND_PREFER,
    KIND_RESULT,
    KIND_TASK,
    KIND_TASK_AFTER,
    KIND_TASK_STREAM,
    KIND_WELCOME,
    ROLE_DRIVER,
    ROLE_WORKER,
    Frame,
    encode_addr,
    read_frame,
    write_frame,
)
from dista.head import DRIVER_SHIFT, Head, _Task
from dista.socket import Listener, Stream, stream_pair
from dista.stream import Emit, TaskStream

comptime HASH: UInt64 = 0x5EED


def nap(ms: Int) -> Int:
    sleep(Float64(ms) / 1000.0)
    return ms


def pid(x: Int) -> Int:
    """The worker's process ID."""
    return Int(external_call["getpid", c_int]())


def count_to(n: Int, mut out: Emit[Int]) raises:
    for k in range(n):
        out.put(k)


comptime Nap = Task[Int, Int, nap]
comptime Pid = Task[Int, Int, pid]
comptime CountTo = TaskStream[Int, Int, count_to]


def _seconds_since(t0: Int) -> Float64:
    return Float64(perf_counter_ns() - t0) / 1e9


# The frames a driver sends.


def _driver(var mine: Stream, peer: Stream, features: Bool) raises -> Client:
    """A client on `mine`, whose other end, `peer`, plays the head: its
    welcome has the features word if `features`, as a head of this version
    sends, or ends at the epoch, as an older head's does."""
    var welcome = List[UInt8]()
    put_scalar[DType.uint64](welcome, 3)
    put_scalar[DType.uint64](welcome, 99)
    if features:
        put_scalar[DType.uint64](welcome, HEAD_READS_PREFER)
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


def _int_bytes(x: Int) -> List[UInt8]:
    var out = List[UInt8]()
    put_scalar[DType.int64](out, Int64(x))
    return out^


def test_a_task_without_a_preference_sends_the_bytes_it_sent_before() raises:
    """With no `prefer`, each form sends only its task frame, as before."""
    for features in [False, True]:
        var pair = stream_pair()
        var peer = pair.pop()
        var c = _driver(pair.pop(), peer, features)
        var r = c.remote[Nap](7)
        var f = _sent(peer)
        assert_equal(f.kind, KIND_TASK)
        assert_equal(f.object_id, r.id)
        assert_true(f.payload == _int_bytes(7), "task bytes changed")
        var after = c.remote[Nap](ObjectRef[Int](11))
        f = _sent(peer)
        assert_equal(f.kind, KIND_TASK_AFTER)
        assert_equal(f.object_id, after.id)
        var s = c.stream[CountTo](3, 4)
        f = _sent(peer)
        assert_equal(f.kind, KIND_TASK_STREAM)
        assert_equal(f.object_id, s.id)
        var want = List[UInt8]()
        put_scalar[DType.uint64](want, UInt64(4))
        want.extend(_int_bytes(3))
        assert_true(f.payload == want, "task-stream bytes changed")


def test_a_preference_goes_just_before_its_task() raises:
    """A head that reads preferences gets a prefer frame naming the task's
    object, then the task frame as it would be without one."""
    var pair = stream_pair()
    var peer = pair.pop()
    var c = _driver(pair.pop(), peer, True)
    var r = c.remote[Nap](7, prefer="10.0.0.2:7001")
    var f = _sent(peer)
    assert_equal(f.kind, KIND_PREFER)
    assert_equal(f.object_id, r.id)
    assert_equal(String(from_utf8_lossy=Span(f.payload)), "10.0.0.2:7001")
    f = _sent(peer)
    assert_equal(f.kind, KIND_TASK)
    assert_equal(f.object_id, r.id)
    assert_true(f.payload == _int_bytes(7), "task bytes changed")
    var s = c.stream[CountTo](3, prefer="node-b")
    f = _sent(peer)
    assert_equal(f.kind, KIND_PREFER)
    assert_equal(f.object_id, s.id)
    assert_equal(String(from_utf8_lossy=Span(f.payload)), "node-b")
    f = _sent(peer)
    assert_equal(f.kind, KIND_TASK_STREAM)
    var after = c.remote[Nap](ObjectRef[Int](11), prefer="node-b")
    f = _sent(peer)
    assert_equal(f.kind, KIND_PREFER)
    assert_equal(f.object_id, after.id)
    f = _sent(peer)
    assert_equal(f.kind, KIND_TASK_AFTER)
    # Kept to send again after a head restart, until the task settles.
    assert_equal(c._prefers[r.id], "10.0.0.2:7001")
    var refused = False
    try:
        _ = c.remote[Nap](1, prefer=String("x") * 256)
    except e:
        refused = String(e).startswith("a task's preference is at most")
    assert_true(refused, "a 256-byte preference was taken")


def test_an_older_head_gets_no_preference() raises:
    """An older head drops a driver for a frame kind it doesn't know, so a
    welcome without the features word means no prefer frame, ever: the
    task goes as if it had none."""
    var pair = stream_pair()
    var peer = pair.pop()
    var c = _driver(pair.pop(), peer, False)
    var r = c.remote[Nap](7, prefer="10.0.0.2:7001")
    var f = _sent(peer)
    assert_equal(f.kind, KIND_TASK)
    assert_equal(f.object_id, r.id)
    assert_true(f.payload == _int_bytes(7), "task bytes changed")
    var s = c.stream[CountTo](3, prefer="node-b")
    f = _sent(peer)
    assert_equal(f.kind, KIND_TASK_STREAM)
    assert_equal(f.object_id, s.id)


# The head's placement, driven by hand.


def _connect(mut head: Head, mut peers: List[Stream]) raises -> Int:
    var pair = stream_pair()
    peers.append(pair.pop())
    return head._add_conn(Conn(pair.pop()))


def _worker(mut head: Head, mut peers: List[Stream], port: Int) raises -> Int:
    """A worker of one slot whose object server is 10.0.0.1:`port`."""
    var i = _connect(head, peers)
    var hello: List[UInt8] = [ROLE_WORKER]
    put_scalar[DType.uint64](hello, HASH)
    hello.extend(encode_addr([10, 0, 0, 1], port))
    head._handle(i, Frame(KIND_HELLO, 0, 0, hello^))
    return i


def _addr(port: Int) -> String:
    return String("10.0.0.1:", port)


struct _Cluster(Movable):
    """A head, one driver and `workers` workers of one slot each, on ports
    7001 and up."""

    var head: Head
    var peers: List[Stream]
    var driver: Int
    var workers: List[Int]
    var number: UInt64
    var next: UInt64

    def __init__(out self, workers: Int, pipeline: Int = 2) raises:
        self.head = Head(Listener(0), HASH, pipeline, False)
        self.peers = List[Stream]()
        self.driver = _connect(self.head, self.peers)
        var hello: List[UInt8] = [ROLE_DRIVER]
        put_scalar[DType.uint64](hello, HASH)
        self.head._handle(self.driver, Frame(KIND_HELLO, 0, 0, hello^))
        self.number = 0
        for entry in self.head._driver_conn.items():
            if entry.value == self.driver:
                self.number = entry.key
        self.workers = List[Int]()
        for k in range(workers):
            self.workers.append(_worker(self.head, self.peers, 7001 + k))
        self.next = 0

    def submit(mut self, prefer: String = "") raises -> UInt64:
        """The driver's next task, preferring `prefer` if it isn't ""."""
        self.next += 1
        var obj = (self.number << DRIVER_SHIFT) | self.next
        if prefer:
            self.head._handle(
                self.driver,
                Frame(KIND_PREFER, obj, 0, List[UInt8](prefer.as_bytes())),
            )
        self.head._handle(
            self.driver, Frame(KIND_TASK, obj, 7, List[UInt8](length=8, fill=1))
        )
        return obj

    def on(self, obj: UInt64) -> Int:
        """Which worker (its position in `workers`) runs `obj`; -1 if none."""
        for w in range(len(self.workers)):
            for o in self.head._inflight[self.workers[w]]:
                if o == obj:
                    return w
        return -1

    def finish(mut self, obj: UInt64) raises:
        var w = self.on(obj)
        self.head._handle(
            self.workers[w], Frame(KIND_RESULT, obj, 0, _int_bytes(1))
        )


def test_the_welcome_says_the_head_reads_preferences() raises:
    var head = Head(Listener(0), HASH, 2, False)
    var peers = List[Stream]()
    var d = _connect(head, peers)
    var hello: List[UInt8] = [ROLE_DRIVER]
    put_scalar[DType.uint64](hello, HASH)
    head._handle(d, Frame(KIND_HELLO, 0, 0, hello^))
    head._conns[d].flush()
    var f = _sent(peers[0])
    assert_equal(f.kind, KIND_WELCOME)
    assert_equal(len(f.payload), 24)
    var pos = 16
    assert_equal(get_scalar[DType.uint64](f.payload, pos), HEAD_READS_PREFER)


def test_a_task_goes_to_the_worker_it_prefers() raises:
    """Each worker, idle, takes the task preferring it, whatever their order
    in the queue; the preference is kept no longer than its task frame."""
    var c = _Cluster(3)
    var a = c.submit(_addr(7003))
    var b = c.submit(_addr(7002))
    var d = c.submit(_addr(7001))
    assert_equal(len(c.head._prefer), 0)
    c.head._dispatch()
    assert_equal(c.on(a), 2)
    assert_equal(c.on(b), 1)
    assert_equal(c.on(d), 0)
    # Repeated: the same task lands on the same worker each time.
    for _ in range(5):
        c.finish(a)
        c.finish(b)
        c.finish(d)
        a = c.submit(_addr(7003))
        b = c.submit(_addr(7002))
        d = c.submit(_addr(7001))
        c.head._dispatch()
        assert_equal(c.on(a), 2)
        assert_equal(c.on(b), 1)
        assert_equal(c.on(d), 0)


def test_a_busy_preferred_worker_falls_back() raises:
    """A worker of one slot takes one task preferring it; the next goes to a
    free worker at once, rather than waiting in its pipeline."""
    var c = _Cluster(3)
    var first = c.submit(_addr(7002))
    var second = c.submit(_addr(7002))
    var third = c.submit(_addr(7002))
    c.head._dispatch()
    assert_equal(c.on(first), 1)
    assert_true(c.on(second) >= 0 and c.on(second) != 1, "second waited")
    assert_true(c.on(third) >= 0 and c.on(third) != 1, "third waited")
    assert_equal(len(c.head._inflight[c.workers[1]]), 1)
    # Busy because it took a task with no preference, too.
    var c2 = _Cluster(2)
    var plain = c2.submit()
    c2.head._dispatch()
    var w = c2.on(plain)
    var wants = c2.submit(_addr(7001 + w))
    c2.head._dispatch()
    assert_equal(c2.on(wants), 1 - w)


def test_an_unknown_or_gone_preferred_worker_falls_back() raises:
    """A preference naming no worker, or one that has left, places the task
    as if it had none."""
    var c = _Cluster(2)
    var unknown = c.submit("10.9.9.9:1")
    var garbage = c.submit("not a worker or a node")
    c.head._dispatch()
    assert_true(c.on(unknown) >= 0, "a task preferring nobody waited")
    assert_true(c.on(garbage) >= 0, "a task preferring nonsense waited")
    c.finish(unknown)
    c.finish(garbage)
    c.head._drop(c.workers[1])
    var gone = c.submit(_addr(7002))
    c.head._dispatch()
    assert_equal(c.on(gone), 0)
    # A worker of another program isn't one this task can prefer.
    var other = _connect(c.head, c.peers)
    var hello: List[UInt8] = [ROLE_WORKER]
    put_scalar[DType.uint64](hello, 0xBAD)
    hello.extend(encode_addr([10, 0, 0, 1], 7100))
    c.head._registry_hash = 0  # a head serving several programs
    c.head._handle(other, Frame(KIND_HELLO, 0, 0, hello^))
    c.finish(gone)
    var elsewhere = c.submit(_addr(7100))
    c.head._dispatch()
    assert_equal(c.on(elsewhere), 0)


def test_a_preferred_node() raises:
    """A node preference sends the task to a worker on that node while one
    there is free, and anywhere once none is."""
    var c = _Cluster(3)
    c.head._node[c.workers[2]] = "node-b"
    var a = c.submit("node-b")
    c.head._dispatch()
    assert_equal(c.on(a), 2)
    # Its only worker is busy now: the next goes elsewhere.
    var b = c.submit("node-b")
    c.head._dispatch()
    assert_true(c.on(b) >= 0 and c.on(b) != 2, "waited for a busy node")


def test_a_preferred_worker_ranks_above_the_inputs_node() raises:
    """A task whose input bytes are on node-a, preferring a worker on
    node-b, goes to that worker while it has a slot free; with it busy, the
    input's node wins again."""
    var c = _Cluster(3)
    c.head._node[c.workers[0]] = "node-a"
    c.head._node[c.workers[1]] = "node-b"
    c.head._node[c.workers[2]] = "node-b"
    var ids = List[UInt64]()
    for k in range(3):
        c.next += 1
        var obj = (c.number << DRIVER_SHIFT) | c.next
        ids.append(obj)
        c.head._enqueue(
            _Task(
                obj,
                7,
                _int_bytes(k),
                node=String("node-a"),
                prefer=_addr(7002) if k < 2 else String(),
            )
        )
    c.head._dispatch()
    assert_equal(c.on(ids[0]), 1, "the preferred worker didn't take it")
    assert_equal(c.on(ids[1]), 0, "a busy preferred worker: the input's node")
    assert_true(c.on(ids[2]) >= 0, "the third waited")


def _placement() raises -> List[Int]:
    """Where 9 tasks without a preference go on 3 workers of one slot with
    pipeline 2: 5 at first, then 4 more once 2 have finished. -1 for one
    still queued."""
    var c = _Cluster(3)
    var plain = List[UInt64]()
    for _ in range(5):
        plain.append(c.submit())
    c.head._dispatch()
    var out = List[Int]()
    for obj in plain:
        out.append(c.on(obj))
    c.finish(plain[0])
    c.finish(plain[1])
    var more = List[UInt64]()
    for _ in range(4):
        more.append(c.submit())
    c.head._dispatch()
    for obj in more:
        out.append(c.on(obj))
    return out^


def test_tasks_without_a_preference_place_as_before() raises:
    """The placement main made before preferences existed (3 workers, one
    slot each, pipeline 2): the most room first, in connection order. The
    list was taken by running this on main at f232379."""
    var got = _placement()
    var want: List[Int] = [0, 1, 2, 0, 1, 0, 1, 2, -1]
    for k in range(len(want)):
        assert_equal(got[k], want[k], String("task ", k))


# Local mode.


def _span_worker(
    mut rt: Runtime[Nap, Pid, CountTo], id: UInt64
) raises -> String:
    """The worker that ran `id`, from the timeline."""
    for sp in rt.spans():
        if sp.object_id == id:
            return sp.worker
    raise Error("no span for ", id)


def _joined(mut rt: Runtime[Nap, Pid, CountTo], n: Int) raises -> List[String]:
    """The workers, once `n` have said hello to the head."""
    var t0 = perf_counter_ns()
    while True:
        var w = rt.workers()
        if len(w) == n:
            return w^
        assert_true(_seconds_since(t0) < 20.0, "the workers never joined")
        sleep(0.05)


def test_in_local_mode_a_task_runs_where_asked_and_never_waits() raises:
    """Two workers: each task runs on the one it prefers; one preferring a
    worker busy with a 3 s nap runs on the other at once; one preferring an
    unknown worker or node runs; and once a worker is killed, one preferring
    it runs on the other."""
    var rt = Runtime[Nap, Pid, CountTo](workers=2)
    var workers = _joined(rt, 2)
    var pids = List[Int]()
    for _ in range(3):
        for w in workers:
            var r = rt.remote[Pid](0, prefer=w)
            pids.append(rt.get(r))
            assert_equal(_span_worker(rt, r.id), w)
    assert_true(pids[0] != pids[1], "two workers, one process")
    var s = rt.stream[CountTo](3, prefer=workers[1])
    var items = 0
    while rt.next(s):
        items += 1
    assert_equal(items, 3)
    assert_equal(_span_worker(rt, s.id), workers[1])

    var t0 = perf_counter_ns()
    var long = rt.remote[Nap](3000, prefer=workers[0])
    sleep(0.3)  # running on workers[0] by now
    var quick = rt.remote[Pid](0, prefer=workers[0])
    assert_equal(rt.get(quick), pids[1])
    assert_true(_seconds_since(t0) < 2.0, "waited for the busy worker")
    for name in [String("203.0.113.9:1"), String("no-such-node")]:
        assert_true(rt.get(rt.remote[Pid](0, prefer=name)) > 0)
    assert_equal(rt.get(long), 3000)
    assert_equal(_span_worker(rt, long.id), workers[0])

    _ = external_call["kill", c_int](c_int(pids[1]), c_int(9))
    var t1 = perf_counter_ns()
    while len(rt.workers()) != 1:
        assert_true(_seconds_since(t1) < 10.0, "the head never saw it go")
        sleep(0.05)
    assert_equal(rt.workers()[0], workers[0])
    var moved = rt.remote[Pid](0, prefer=workers[1])
    assert_equal(rt.get(moved), pids[0])
    var status = Array[c_int, 1](fill=0)
    _ = external_call["waitpid", c_int](
        c_int(pids[1]), status.unsafe_ptr(), c_int(0)
    )


def main() raises:
    TestSuite.discover_tests[__functions_in_module()]().run()
