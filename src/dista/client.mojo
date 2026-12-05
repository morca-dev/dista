"""The driver's side of the protocol: submitting tasks, calling actors and
getting results back from the head.

`Runtime` is the program's entry point: it starts the process in its role
and checks that what it's given is registered. `Client` is the part that
talks to the head, without the registry, so it can also run inside a
worker: a `CtxTask` gets one, and can call actors or submit tasks from
there. A worker's client connects with `ROLE_CLIENT`, which the head treats
as a driver, except that it doesn't keep a local-mode head alive.

A client checks only what it can know: that it didn't kill an actor it
calls. Whether the task, actor or method exists is the binary's: every
process runs the same registry, and the head refuses a peer that doesn't.
"""

from std.os import getenv
from std.reflection import reflect_fn
from std.time import perf_counter_ns, sleep

from dista.auth import send_auth
from dista.codec import decode, encode, get_scalar, put_scalar
from dista.frame import (
    message,
    KIND_ACTOR_CALL,
    KIND_ACTOR_CREATE,
    KIND_ACTOR_KILL,
    KIND_CANCEL,
    KIND_CREDIT,
    KIND_CHECKPOINT,
    KIND_CLAIM,
    KIND_COVERED,
    KIND_ERROR,
    KIND_FETCH,
    KIND_GROUPS,
    KIND_HELLO,
    KIND_LOCATED,
    KIND_RELEASE,
    KIND_RESULT,
    KIND_RESUMED,
    KIND_STATS,
    KIND_DRAIN,
    KIND_STATUS,
    KIND_STOP,
    KIND_TASK,
    KIND_TASK_AFTER,
    KIND_TASK_MANY,
    KIND_TASK_STREAM,
    KIND_PREFER,
    HEAD_READS_PREFER,
    MAX_PREFER,
    ADDR_SIZE,
    GATHER,
    WITH_VALUE,
    MANY,
    STREAM,
    KIND_TIMELINE,
    KIND_WELCOME,
    ROLE_CLIENT,
    ROLE_DRIVER,
    ROLE_OBSERVER,
    KIND_PART,
    Frame,
    Parts,
    check_payload,
    decode_addr,
    fetch_payload,
    many_word,
    read_frame,
    write_frame,
    append_frame,
)
from dista.head import DRIVER_SHIFT
from dista.loss import STREAM_INTERRUPTED
from dista.socket import (
    POLLERR,
    POLLHUP,
    POLLIN,
    POLLOUT,
    Stream,
    addr_key,
    poll,
    poll_readable,
    send_some,
    wall_ns,
)
from dista.task import (
    ActorLike,
    ManyLike,
    MethodLike,
    Task2Like,
    Task3Like,
    StatePtr,
    StatesPtr,
    TaskLike,
    fnv1a64,
)
from dista.store import Location
from dista.stream import ITEMS_PER_STREAM, StreamLike, StreamRef, StreamSink
from memory_region import SharedMapping


struct ObjectRef[T: AnyType](ImplicitlyCopyable, Movable, Writable):
    """A handle to a task's result, which may not exist yet."""

    var id: UInt64

    def __init__(out self, id: UInt64):
        self.id = id

    def write_to(self, mut writer: Some[Writer]):
        writer.write("ObjectRef(", self.id, ")")


struct ActorHandle[T: ActorLike](ImplicitlyCopyable, Movable, Writable):
    """A handle to an actor of type `T`, from `Runtime.create`."""

    var id: UInt64

    def __init__(out self, id: UInt64):
        self.id = id

    def write_to(self, mut writer: Some[Writer]):
        writer.write("ActorHandle(", self.id, ")")


@fieldwise_init
struct _Submission(Copyable, Movable):
    """A task this driver sent, kept until it settles so it can be resent."""

    var kind: UInt8
    var task_id: UInt64
    var payload: List[UInt8]
    var deps: List[UInt64]


@fieldwise_init
struct TaskSpan(Copyable, Movable, Writable):
    """One finished task, from `Runtime.spans`: wall-clock nanoseconds.

    The first four are the head's, the last three the worker's. On a
    cluster the two clocks agree only as well as NTP keeps them.
    """

    var object_id: UInt64
    var task: String
    """The task's registered name."""
    var worker: String
    """The worker's `ip:port`, or "" if it never ran (an input failed)."""
    var submitted: UInt64
    var queued: UInt64
    """When its inputs existed and it joined the queue."""
    var dispatched: UInt64
    var settled: UInt64
    var arrived: UInt64
    """On the worker: when the task reached it, before any input fetches."""
    var started: UInt64
    var ended: UInt64
    """When it finished, its result stored."""
    var task_id: UInt64
    """The task's wire ID."""


@fieldwise_init
struct HeadStats(Copyable, Movable, Writable):
    """What the head holds, from `Runtime.stats`."""

    var objects: Int
    """Objects with a live reference: unreleased, or an input still pending."""
    var results: Int
    """Small results kept at the head."""
    var errors: Int
    var located: Int
    """Results the head knows live on a worker."""
    var pending: Int
    """Tasks queued or waiting on inputs."""


@fieldwise_init
struct GroupSlots(Copyable, Movable, Writable):
    """A worker group's slots, from `Client.group_slots`."""

    var slots: Int
    """The slots its workers have room to fill now, those draining left
    out."""
    var fixed: Bool
    """Whether no more of its workers can join: in local mode, once every
    one forked in it has said hello or gone away; never in a cluster."""


comptime MAX_DRIVER_SPANS = 1_000_000
"""Driver spans kept until `timeline` writes them; later ones are dropped."""


@fieldwise_init
struct _DriverSpan(Copyable, Movable):
    var name: String
    var start: UInt64
    var end: UInt64


def _us(ns: UInt64) -> String:
    return String(Float64(ns) / 1000.0)


def _json_string(s: String) -> String:
    var out = String('"')
    for cp in s.codepoint_slices():
        if cp == '"' or cp == "\\":
            out += "\\"
        out += cp
    return out + '"'


def _meta(pid: Int, what: String, name: String, tid: Int = 0) -> String:
    return String(
        '{"name":"',
        what,
        '","ph":"M","pid":',
        pid,
        ',"tid":',
        tid,
        ',"args":{"name":',
        _json_string(name),
        "}},\n",
    )


def _event(
    name: String, pid: Int, tid: Int, ts: UInt64, dur: UInt64, args: String
) -> String:
    return String(
        '{"name":',
        _json_string(name),
        ',"ph":"X","pid":',
        pid,
        ',"tid":',
        tid,
        ',"ts":',
        _us(ts),
        ',"dur":',
        _us(dur),
        ',"args":',
        args,
        "},\n",
    )


def parse_timeline(payload: Span[UInt8, _]) raises -> List[TaskSpan]:
    """A timeline frame's spans, unnamed."""
    var out = List[TaskSpan]()
    var pos = 0
    var n = Int(get_scalar[DType.uint64](payload, pos))
    for _ in range(n):
        var obj = get_scalar[DType.uint64](payload, pos)
        var task = get_scalar[DType.uint64](payload, pos)
        var t = List[UInt64]()
        for _ in range(7):
            t.append(get_scalar[DType.uint64](payload, pos))
        var addr = decode_addr(payload, pos)
        var worker = String()
        if addr[1] != 0:
            worker = addr_key(addr[0], addr[1])
        out.append(
            TaskSpan(
                obj,
                String(),
                worker^,
                t[0],
                t[1],
                t[2],
                t[3],
                t[4],
                t[5],
                t[6],
                task,
            )
        )
    return out^


struct Observer(Movable):
    """A connection to the head that only looks, and can stop it: what
    `dista status`, `timeline` and `stop` use. It owns no objects and needs
    no registry."""

    var _head: Stream

    def __init__(out self, addr: String) raises:
        """Connects to the head at `addr`, `host:port`, once: an observer
        reports a head that isn't there rather than wait for one."""
        var hp = parse_host_port(addr)
        self._head = Stream.connect(
            hp[0], hp[1], timeout_ms=_connect_timeout_s() * 1000
        )
        send_auth(self._head)
        _ = _hello(self._head, ROLE_OBSERVER, 0)

    def _ask(
        mut self,
        kind: UInt8,
        object_id: UInt64 = 0,
        payload: List[UInt8] = List[UInt8](),
    ) raises -> Frame:
        write_frame(self._head, kind, object_id, 0, payload)
        var f = read_frame(self._head)
        if not f:
            raise Error("the head closed the connection")
        if f.value().kind != kind:
            raise Error(
                "expected frame kind ", Int(kind), ", got ", Int(f.value().kind)
            )
        return f.take()

    def status(mut self) raises -> String:
        """The head's workers, drivers and actors, as text."""
        return message(self._ask(KIND_STATUS).payload)

    def status_json(mut self) raises -> String:
        """The head's demand and its workers, as one JSON object: tasks
        ready, waiting for inputs and running, actors waiting for a worker,
        and each worker's address, node, tasks in flight, seconds idle,
        bytes held, actor and whether it's draining."""
        return message(self._ask(KIND_STATUS, 1).payload)

    def drain(mut self, worker: String) raises:
        """Drains the worker whose object server is at `worker`, `ip:port`,
        as SIGTERM would: it takes no new work, what it holds moves, and it
        exits once it's done. Raises if the head won't."""
        var why = message(
            self._ask(KIND_DRAIN, 0, List[UInt8](worker.as_bytes())).payload
        )
        if why:
            raise Error(why)

    def spans(mut self) raises -> List[TaskSpan]:
        """Every driver's finished tasks the head still holds."""
        return parse_timeline(self._ask(KIND_TIMELINE).payload)

    def stop(mut self) raises:
        """Shuts the head down, and its workers with it."""
        _ = self._ask(KIND_STOP)


def write_trace(
    path: String,
    spans: List[TaskSpan],
    mine: List[_DriverSpan] = List[_DriverSpan](),
) raises -> Int:
    """Writes finished tasks, and a driver's own spans, to `path` in Chrome's
    trace format, for Perfetto (ui.perfetto.dev) or chrome://tracing, and
    returns how many tasks it holds.

    Each worker is a process with two tracks: its tasks running, and its
    tasks waiting for their inputs. The driver's spans are a process above
    them. Times are microseconds from the first submission or driver span;
    each run's arguments carry the head's waits too. A task without a name
    is named by its wire ID.
    """
    var t0 = UInt64(0)
    for ref sp in spans:
        if t0 == 0 or sp.submitted < t0:
            t0 = sp.submitted
    for ref d in mine:
        if t0 == 0 or d.start < t0:
            t0 = d.start
    var pids = Dict[String, Int]()
    var out = String("[\n")
    if len(mine) > 0:
        out += _meta(0, "process_name", "driver")
        out += _meta(0, "thread_name", "driver", 1)
    for ref d in mine:
        out += _event(
            d.name,
            0,
            1,
            d.start - t0,
            d.end - d.start if d.end > d.start else 0,
            String("{}"),
        )
    for ref sp in spans:
        if sp.worker == "" or sp.started == 0:
            continue
        if sp.worker not in pids:
            var p = len(pids) + 1
            pids[sp.worker] = p
            out += _meta(p, "process_name", "worker " + sp.worker)
            out += _meta(p, "thread_name", "running", 1)
            out += _meta(p, "thread_name", "waiting for inputs", 2)
        var pid = pids.get(sp.worker, 0)
        if sp.started > sp.arrived:
            out += _event(
                "inputs",
                pid,
                2,
                sp.arrived - t0,
                sp.started - sp.arrived,
                String('{"object":', sp.object_id, "}"),
            )
        var name = sp.task if sp.task != "" else String(
            "task ", hex(sp.task_id)
        )
        out += _event(
            name,
            pid,
            1,
            sp.started - t0,
            sp.ended - sp.started,
            String(
                '{"object":',
                sp.object_id,
                ',"queued_after_submit_us":',
                _us(sp.queued - sp.submitted) if sp.queued else String(0),
                ',"dispatch_wait_us":',
                _us(sp.dispatched - sp.queued) if sp.queued else String(0),
                ',"settle_after_end_us":',
                _us(sp.settled - sp.ended) if sp.settled
                > sp.ended else String(0),
                "}",
            ),
        )
    out += '{"name":"end","ph":"i","ts":0,"pid":0,"tid":0,"s":"g"}\n]\n'
    with open(path, "w") as f:
        f.write(out)
    return len(spans)


def parse_host_port(addr: String) raises -> Tuple[String, Int]:
    """Splits `host:port`."""
    var parts = addr.split(":")
    if len(parts) != 2:
        raise Error("expected host:port, got ", addr)
    return (String(parts[0]), Int(parts[1]))


def _connect_timeout_s() -> Int:
    """`DISTA_CONNECT_TIMEOUT`, in seconds: default 60."""
    try:
        return max(Int(getenv("DISTA_CONNECT_TIMEOUT", "60")), 0)
    except:
        return 60


def peer_connect_timeout_ms() -> Int:
    """`DISTA_PEER_CONNECT_TIMEOUT`, in milliseconds: how long a worker or a
    driver waits for a connect to the worker holding a result. Seconds, a
    fraction allowed; default 5. A closed port fails at once; this bounds an
    address that never answers (a vanished node, a firewall dropping SYNs),
    which the kernel would otherwise retry for about two minutes."""
    try:
        var secs = Float64(getenv("DISTA_PEER_CONNECT_TIMEOUT", "5"))
        return max(Int(secs * 1000.0), 1)
    except:
        return 5000


def connect_head(addr: String) raises -> Stream:
    """Connects to the head at `host:port`, retrying while it isn't up yet.

    In a cluster, processes start in any order: a worker's pod can come up
    before the head's, or before its name resolves. This keeps trying for
    `DISTA_CONNECT_TIMEOUT` seconds (default 60), then raises the last error.

    The wait between tries starts at 10 ms and doubles to 250 ms: a head that
    restarts is usually back within a fraction of a second, and a flat 250 ms
    added that much to every recovery.
    """
    var hp = parse_host_port(addr)
    var limit = _connect_timeout_s()
    var deadline = Int(perf_counter_ns()) + limit * 1_000_000_000
    var wait = 0.01
    while True:
        # Each try waits only as long as is left: a head address that drops
        # SYNs would otherwise hold one try for the kernel's two minutes.
        var left = max((deadline - Int(perf_counter_ns())) // 1_000_000, 100)
        try:
            var s = Stream.connect(hp[0], hp[1], timeout_ms=left)
            send_auth(s)
            return s^
        except e:
            if Int(perf_counter_ns()) >= deadline:
                raise e^
        sleep(wait)
        wait = min(wait * 2.0, 0.25)


def _hello_payload(role: UInt8, registry_hash: UInt64) -> List[UInt8]:
    var body: List[UInt8] = [role]
    put_scalar[DType.uint64](body, registry_hash)
    return body^


def _hello(s: Stream, role: UInt8, registry_hash: UInt64) raises -> UInt64:
    """Introduces a driver to the head and returns its driver number."""
    return _welcome(s, role, registry_hash)[0]


def _welcome(
    s: Stream, role: UInt8, registry_hash: UInt64
) raises -> Tuple[UInt64, UInt64, UInt64]:
    """Introduces a driver to the head and returns its driver number, the
    head's epoch (0 from a head that sends none) and its features (0 from a
    head that sends none)."""
    write_frame(s, KIND_HELLO, 0, 0, _hello_payload(role, registry_hash))
    var f = read_frame(s)
    if not f:
        raise Error("the head closed the connection")
    ref frame = f.value()
    if frame.kind == KIND_ERROR:
        raise Error(
            "the head refused this driver: ",
            message(frame.payload),
        )
    if frame.kind != KIND_WELCOME:
        raise Error("expected welcome, got frame kind ", Int(frame.kind))
    var pos = 0
    var n = get_scalar[DType.uint64](frame.payload, pos)
    var epoch = UInt64(0)
    if len(frame.payload) >= 16:
        epoch = get_scalar[DType.uint64](frame.payload, pos)
    return (n, epoch, _features_of(frame.payload))


def _features_of(welcome: List[UInt8]) raises -> UInt64:
    """The features word in a welcome's payload (`HEAD_READS_PREFER`), after
    the driver's number and the epoch; 0 from an older head, which sends
    none."""
    if len(welcome) < 24:
        return 0
    var pos = 16
    return get_scalar[DType.uint64](welcome, pos)


struct Client(Movable):
    """A connection to the head, as a driver: see the module docstring."""

    var _head: Stream
    var _driver: UInt64
    var _epoch: UInt64
    """The epoch of the head that numbered this driver, which a restarted
    head checks the number against."""
    var _refusal: String
    """Why a restarted head refused this driver back, once one has."""
    var _counter: UInt64
    var _hash: UInt64
    var _role: UInt8
    var _results: Dict[UInt64, List[UInt8]]
    var _errors: Dict[UInt64, String]
    var _located: Dict[UInt64, List[UInt8]]
    """Results that stayed on a worker: object ID to that worker's address."""
    var _fetchers: List[Stream]
    var _socket_bytes: Int
    var _fetcher_index: Dict[String, Int]
    var _released: Dict[UInt64, Bool]
    var _stats: Optional[HeadStats]
    var _group_slots: Optional[GroupSlots]
    """The group's slots of the last stats reply; None from an older head."""
    var _head_addr: String
    """The head's `host:port`, to resume with after a restart, or "" in local
    mode, where the head doesn't come back."""
    var _subs: Dict[UInt64, _Submission]
    """Tasks not settled yet, resent if the head restarts."""
    var _dependents: Dict[UInt64, Int]
    """For an object, how many unsettled submissions take it as input."""
    var _live: Dict[UInt64, Bool]
    """Objects this driver would restore after a head restart."""
    var _resumes: Int
    """How many times this driver has resumed with a restarted head."""
    var _claimed: Dict[UInt64, Bool]
    """Results claimed from a restarted head that hasn't said where yet."""
    var _spans: List[TaskSpan]
    var _timeline_answered: Bool
    var _actors: Dict[UInt64, Bool]
    """Actors this client created and hasn't killed."""
    var _killed: Dict[UInt64, Bool]
    """Actors this client killed: calls on them fail here."""
    var _creates: Dict[UInt64, _Submission]
    """How each actor this client created and hasn't killed was created: a
    restarted head is told again."""
    var _kept_calls: Dict[UInt64, _Submission]
    """Calls to actors that no checkpoint includes yet: a restarted head
    restores the actor from its checkpoint and these run again."""
    var _driver_spans: List[_DriverSpan]
    var _streams: Dict[UInt64, Bool]
    """Every stream this client submitted, by its own ID: a resume skips the
    IDs set aside for its items, and fails it if it hadn't ended."""
    var _release_due: Dict[UInt64, Bool]
    """Objects released while tasks submitted here still take them: the head
    is told once those tasks have settled here (`_settle`), not before. Told
    sooner, it frees one once its tasks run; if it then restarts before
    their answers come, the tasks run again on an input nobody has."""
    var _releases: List[UInt64]
    """Releases due, to send with the next frame (`_flush_releases`)."""
    var _groups: List[UInt8]
    """The registry's groups frame, sent after each welcome; empty, and not
    sent, for a registry with no group."""
    var _features: UInt64
    """The features the head's welcome named (`HEAD_READS_PREFER`); 0 for an
    older head. Read again from a restarted head's welcome."""
    var _prefers: Dict[UInt64, String]
    """Each unsettled submission's placement preference, if it has one: sent
    again with it to a restarted head."""
    var _workers: Optional[List[String]]
    """The workers of the last workers reply; None from an older head."""

    def __init__(
        out self,
        var head: Stream,
        head_addr: String,
        registry_hash: UInt64,
        role: UInt8 = ROLE_DRIVER,
        var groups: List[UInt8] = List[UInt8](),
    ) raises:
        """Says hello to the head on `head` and becomes a driver.

        Args:
            head: A connection to the head.
            head_addr: Where to reconnect if the head restarts, or "".
            registry_hash: The registry every peer must share.
            role: `ROLE_DRIVER`, or `ROLE_CLIENT` for one inside a worker.
            groups: The registry's groups frame (`encode_groups`), or empty.
        """
        var w = _welcome(head, role, registry_hash)
        if len(groups) > 0:
            write_frame(head, KIND_GROUPS, 0, 0, groups)
        self._groups = groups^
        self._driver = w[0]
        self._epoch = w[1]
        self._features = w[2]
        self._prefers = Dict[UInt64, String]()
        self._workers = None
        self._refusal = String()
        self._head = head^
        self._hash = registry_hash
        self._role = role
        self._counter = 0
        self._results = Dict[UInt64, List[UInt8]]()
        self._errors = Dict[UInt64, String]()
        self._located = Dict[UInt64, List[UInt8]]()
        self._fetchers = List[Stream]()
        self._socket_bytes = 0
        self._fetcher_index = Dict[String, Int]()
        self._released = Dict[UInt64, Bool]()
        self._stats = None
        self._group_slots = None
        self._head_addr = head_addr
        self._subs = Dict[UInt64, _Submission]()
        self._dependents = Dict[UInt64, Int]()
        self._live = Dict[UInt64, Bool]()
        self._resumes = 0
        self._claimed = Dict[UInt64, Bool]()
        self._spans = List[TaskSpan]()
        self._timeline_answered = False
        self._actors = Dict[UInt64, Bool]()
        self._killed = Dict[UInt64, Bool]()
        self._creates = Dict[UInt64, _Submission]()
        self._kept_calls = Dict[UInt64, _Submission]()
        self._driver_spans = List[_DriverSpan]()
        self._streams = Dict[UInt64, Bool]()
        self._release_due = Dict[UInt64, Bool]()
        self._releases = List[UInt64]()

    def close(mut self):
        """Hangs up on the head: everything this client held is released."""
        self._head.close()

    def take_driver_spans(mut self) -> List[_DriverSpan]:
        """The driver's own spans recorded with `span`, handed over once."""
        var out = self._driver_spans^
        self._driver_spans = List[_DriverSpan]()
        return out^

    def _new_id(mut self) -> UInt64:
        self._counter += 1
        return (self._driver << DRIVER_SHIFT) | self._counter

    def remote[
        T: TaskLike
    ](mut self, arg: T.A, *, prefer: String = "") raises -> ObjectRef[T.R]:
        """Submits task `T` on `arg` and returns a handle to its result.

        `prefer` names a worker, by its `ip:port` (as `workers` gives), or a
        node, where the head runs the task when it has room there; it's
        placed as usual otherwise, so it never waits or fails for it. An
        older head, which can't read it, ignores it.
        """
        if T.is_many():
            raise Error(T.name(), " has several results: use remote_many")
        if T.is_stream():
            raise Error(T.name(), " is a stream: use stream")
        _one_argument[T]()
        var args = List[UInt8]()
        encode(arg, args)
        var id = self._new_id()
        self._submit(id, KIND_TASK, T.id(), args^, List[UInt64](), prefer)
        return ObjectRef[T.R](id)

    def remote[
        T: Task2Like
    ](mut self, a: T.A, b: T.B, *, prefer: String = "") raises -> ObjectRef[
        T.R
    ]:
        """Submits task `T`, a `Task2`, on `a` and `b`; `prefer` as for the
        first form."""
        if T.arity() != 2:
            raise Error(T.name(), " takes ", T.arity(), " arguments, not 2")
        var args = List[UInt8]()
        encode(a, args)
        encode(b, args)
        var id = self._new_id()
        self._submit(id, KIND_TASK, T.id(), args^, List[UInt64](), prefer)
        return ObjectRef[T.R](id)

    def remote[
        T: Task3Like
    ](
        mut self, a: T.A, b: T.B, c: T.C, *, prefer: String = ""
    ) raises -> ObjectRef[T.R]:
        """Submits task `T`, a `Task3`, on `a`, `b` and `c`; `prefer` as for
        the first form."""
        var args = List[UInt8]()
        encode(a, args)
        encode(b, args)
        encode(c, args)
        var id = self._new_id()
        self._submit(id, KIND_TASK, T.id(), args^, List[UInt64](), prefer)
        return ObjectRef[T.R](id)

    def remote[
        T: TaskLike
    ](
        mut self, arg: ObjectRef[T.A], *, prefer: String = ""
    ) raises -> ObjectRef[T.R]:
        """Submits task `T` to run on another task's result, once it exists;
        `prefer` as for the first form, and above the node holding the
        input."""
        if T.is_stream():
            raise Error(T.name(), " is a stream: use stream")
        _one_argument[T]()
        return self._submit_after[T.R](T.id(), [arg.id], False, prefer=prefer)

    def remote[
        X: AnyType, //, T: TaskLike
    ](
        mut self, args: List[ObjectRef[X]], *, prefer: String = ""
    ) raises -> ObjectRef[T.R]:
        """Submits task `T`, which takes a `Seq[X]`, to run on these results.

        The task runs once every result exists, and receives them in order.
        `prefer` as for the first form.
        """
        comptime assert (
            reflect[T.A].base_name() == "Seq"
        ), "a task given a list of ObjectRefs must take a Seq"
        var deps = List[UInt64](capacity=len(args))
        for r in args:
            deps.append(r.id)
        return self._submit_after[T.R](T.id(), deps, True, prefer=prefer)

    def remote[
        X: AnyType, //, T: TaskLike
    ](
        mut self, arg: T.A, args: List[ObjectRef[X]], *, prefer: String = ""
    ) raises -> ObjectRef[T.R]:
        """Submits task `T`, a `TaskWith`, on `arg` and these results: it runs
        once every result exists, and receives them in order as a `Seq`.
        `prefer` as for the first form."""
        comptime assert (
            reflect[T].base_name() == "TaskWith"
        ), "a task given a value and a list of ObjectRefs must be a TaskWith"
        var value = List[UInt8]()
        encode(arg, value)
        var deps = List[UInt64](capacity=len(args))
        for r in args:
            deps.append(r.id)
        return self._submit_after[T.R](T.id(), deps, True, value, prefer)

    def remote_many[
        T: ManyLike
    ](
        mut self, arg: T.A, n: Int, *, keep_on_worker: Bool = False
    ) raises -> List[ObjectRef[T.Part]]:
        """Submits task `T`, a `TaskMany`, on `arg`, for `n` results: each is
        an object of its own, the `n` values of the `Seq` it returns.

        With `keep_on_worker`, every result stays on the worker that made it,
        however small, rather than going to the head and this driver
        (`KEEP_ON_WORKER`): a shuffle's many small pieces then live in the
        workers' stores, which spill, not in the head's memory."""
        if n < 1:
            raise Error("remote_many needs at least one result")
        var body = List[UInt8]()
        put_scalar[DType.uint64](body, many_word(n, keep_on_worker))
        encode(arg, body)
        var refs = List[ObjectRef[T.Part]](capacity=n)
        for _ in range(n):
            refs.append(ObjectRef[T.Part](self._new_id()))
        for k in range(1, n):
            self._live[refs[k].id] = True
        self._submit(refs[0].id, KIND_TASK_MANY, T.id(), body^, List[UInt64]())
        return refs^

    def remote_many[
        T: ManyLike
    ](
        mut self,
        arg: ObjectRef[T.A],
        n: Int,
        *,
        keep_on_worker: Bool = False,
    ) raises -> List[ObjectRef[T.Part]]:
        """Submits task `T`, a `TaskMany`, to run on another task's result
        once it exists, for `n` results; `keep_on_worker` as for the first
        form."""
        return self._submit_many_after[T.Part](
            T.id(), [arg.id], False, n, keep_on_worker
        )

    def remote_many[
        X: AnyType, //, T: ManyLike
    ](
        mut self,
        args: List[ObjectRef[X]],
        n: Int,
        *,
        keep_on_worker: Bool = False,
    ) raises -> List[ObjectRef[T.Part]]:
        """Submits task `T`, a `TaskMany` taking a `Seq[X]`, to run on these
        results once they all exist, for `n` results: a shuffle's second
        stage, partitioning what the first made. `keep_on_worker` as for the
        first form; a flow's `Partition` sets it."""
        comptime assert (
            reflect[T.A].base_name() == "Seq"
        ), "a task given a list of ObjectRefs must take a Seq"
        var deps = List[UInt64](capacity=len(args))
        for r in args:
            deps.append(r.id)
        return self._submit_many_after[T.Part](
            T.id(), deps, True, n, keep_on_worker
        )

    def _submit_many_after[
        X: AnyType
    ](
        mut self,
        task_id: UInt64,
        deps: List[UInt64],
        gather: Bool,
        n: Int,
        keep_on_worker: Bool = False,
    ) raises -> List[ObjectRef[X]]:
        if n < 1:
            raise Error("remote_many needs at least one result")
        var flags = MANY | (GATHER if gather else UInt8(0))
        var body: List[UInt8] = [flags]
        put_scalar[DType.uint64](body, many_word(n, keep_on_worker))
        put_scalar[DType.uint64](body, UInt64(len(deps)))
        for d in deps:
            put_scalar[DType.uint64](body, d)
        var refs = List[ObjectRef[X]](capacity=n)
        for _ in range(n):
            refs.append(ObjectRef[X](self._new_id()))
        for k in range(1, n):
            self._live[refs[k].id] = True
        self._submit(refs[0].id, KIND_TASK_AFTER, task_id, body^, deps.copy())
        return refs^

    def stream[
        T: StreamLike
    ](
        mut self, arg: T.A, window: Int = 16, *, prefer: String = ""
    ) raises -> StreamRef[T.Item]:
        """Submits task `T`, a `TaskStream`, on `arg`, and returns a handle
        to read its items with `next`, each an object of its own.

        `window` is how many items the task may put that `next` hasn't
        returned (0, any): its `put` waits while that many are unread. The
        stream's ID and the `ITEMS_PER_STREAM` after it are its own.
        `prefer` names a worker or a node to run it on, as for `remote`.

        A stream that hasn't ended when the head restarts fails with
        "stream interrupted: the head restarted", after the items that had
        come: it isn't sent again, since the items taken would come twice.
        """
        if window < 0:
            raise Error("a stream's window can't be negative, got ", window)
        var body = List[UInt8]()
        put_scalar[DType.uint64](body, UInt64(window))
        encode(arg, body)
        var id = self._new_id()
        # Item `k` is `id + 1 + k`: no other object takes those IDs.
        self._counter += UInt64(ITEMS_PER_STREAM)
        self._streams[id] = True
        self._submit(
            id, KIND_TASK_STREAM, T.id(), body^, List[UInt64](), prefer
        )
        return StreamRef[T.Item](id, window)

    def stream[
        T: StreamLike
    ](
        mut self,
        arg: ObjectRef[T.A],
        window: Int = 16,
        *,
        prefer: String = "",
    ) raises -> StreamRef[T.Item]:
        """Submits task `T`, a `TaskStream`, to run on another task's result
        once it exists: a task-after with the `STREAM` flag. `prefer` as for
        the first form."""
        if window < 0:
            raise Error("a stream's window can't be negative, got ", window)
        var body: List[UInt8] = [STREAM]
        put_scalar[DType.uint64](body, UInt64(window))
        put_scalar[DType.uint64](body, 1)
        put_scalar[DType.uint64](body, arg.id)
        var id = self._new_id()
        self._counter += UInt64(ITEMS_PER_STREAM)
        self._streams[id] = True
        self._submit(id, KIND_TASK_AFTER, T.id(), body^, [arg.id], prefer)
        return StreamRef[T.Item](id, window)

    def next[
        X: AnyType
    ](
        mut self, mut s: StreamRef[X], timeout: Float64 = -1.0
    ) raises -> Optional[ObjectRef[X]]:
        """Waits for stream `s`'s next item and returns its ref, or None once
        the task has ended and every item has been returned.

        If the task raised, the items it put before are all returned first,
        and then this raises its error. Reading the end releases the
        stream's own object, so `s.id` can't be waited on after that, and
        `next` returns None from then on. With `timeout` seconds (negative:
        no limit), it raises an error starting "timed out" if neither the
        item nor the end has come by then; `s` stays valid.

        It tells the head how many items it has taken (a credit), so the
        task may put more: once that has grown by a quarter of the window,
        and before it waits for an item. After `cancel(s)` it returns the
        items already answered and then raises "cancelled".
        """
        if s._ended:
            return None
        if s.id in self._released:
            raise Error(s, " was released")
        var deadline = Int(perf_counter_ns()) + Int(max(timeout, 0.0) * 1e9)
        while True:
            var item = s.next_id()
            if self._settled(item):
                s._taken += 1
                if s._credit_due(waiting=False):
                    self._credit(s)
                return ObjectRef[X](item)
            if self._settled(s.id):
                # Its items come before its end, so none is still on the way.
                s._ended = True
                var end = ObjectRef[Int](s.id)
                var n: Int
                try:
                    n = self.get(end)
                except e:
                    self.release(end)
                    raise e^
                self.release(end)
                if s._taken < n:
                    raise Error(
                        s,
                        " ended after ",
                        n,
                        " items, but item ",
                        s._taken,
                        " never came",
                    )
                return None
            if s._credit_due(waiting=True):
                self._credit(s)
            if timeout < 0.0:
                self._read_one()
                continue
            var left = deadline - Int(perf_counter_ns())
            if left <= 0:
                raise Error("timed out after ", timeout, " s waiting for ", s)
            if poll_readable([self._head.fd], left // 1_000_000 + 1)[0]:
                self._read_one()

    def _credit[X: AnyType](mut self, mut s: StreamRef[X]) raises:
        """Tells the head how many of `s`'s items `next` has returned."""
        var body = List[UInt8]()
        put_scalar[DType.uint64](body, UInt64(s._taken))
        self._send(KIND_CREDIT, s.id, body)
        s._credited = s._taken

    def create[
        T: ActorLike
    ](mut self, arg: T.A, checkpoint_every: Int = 0) raises -> ActorHandle[T]:
        """Starts actor `T` on a worker of its own, built from `arg`.

        It returns at once; calls made before the actor is up wait for it.
        If the constructor raises, every call fails with its error. With
        `checkpoint_every` set, its state is checkpointed after every that
        many calls.
        """
        if checkpoint_every < 0:
            raise Error("checkpoint_every can't be negative")
        var args = List[UInt8]()
        put_scalar[DType.uint64](args, UInt64(checkpoint_every))
        encode(arg, args)
        var id = self._new_id()
        self._actors[id] = True
        self._creates[id] = _Submission(
            KIND_ACTOR_CREATE, T.id(), args.copy(), List[UInt64]()
        )
        self._submit(id, KIND_ACTOR_CREATE, T.id(), args^, List[UInt64]())
        return ActorHandle[T](id)

    def call[
        M: MethodLike
    ](mut self, actor: ActorHandle[M.Act], arg: M.A) raises -> ObjectRef[M.R]:
        """Calls method `M` on `actor` with `arg`, after every earlier call."""
        if actor.id in self._killed:
            raise Error(actor, " was killed")
        var body = List[UInt8]()
        put_scalar[DType.uint64](body, actor.id)
        encode(arg, body)
        var id = self._new_id()
        self._kept_calls[id] = _Submission(
            KIND_ACTOR_CALL, M.id(), body.copy(), List[UInt64]()
        )
        self._submit(id, KIND_ACTOR_CALL, M.id(), body^, List[UInt64]())
        return ObjectRef[M.R](id)

    def checkpoint[
        T: ActorLike
    ](mut self, actor: ActorHandle[T]) raises -> ObjectRef[Int]:
        """Checkpoints `actor` after the calls made to it so far. The result
        is the number of calls the checkpoint covers, once it's written."""
        if actor.id in self._killed:
            raise Error(actor, " was killed")
        var body = List[UInt8]()
        put_scalar[DType.uint64](body, actor.id)
        var id = self._new_id()
        self._submit(id, KIND_CHECKPOINT, 0, body^, List[UInt64]())
        return ObjectRef[Int](id)

    def kill[T: ActorLike](mut self, actor: ActorHandle[T]) raises:
        """Destroys `actor` once its earlier calls have run, and frees its
        worker. Their results stay until released."""
        if actor.id in self._killed:
            return
        self._killed[actor.id] = True
        _ = self._actors.pop(actor.id, False)
        _ = self._creates.pop(actor.id, _Submission(0, 0, [], []))
        self._forget_calls(actor.id, UInt64.MAX)
        self._released[actor.id] = True
        self._drop_local(actor.id)
        self._send(KIND_ACTOR_KILL, actor.id, List[UInt8]())

    def _submit_after[
        R: AnyType
    ](
        mut self,
        task_id: UInt64,
        deps: List[UInt64],
        gather: Bool,
        value: List[UInt8] = List[UInt8](),
        prefer: String = String(),
    ) raises -> ObjectRef[R]:
        var flags = GATHER if gather else UInt8(0)
        if len(value) > 0:
            flags |= WITH_VALUE
        var body: List[UInt8] = [flags]
        put_scalar[DType.uint64](body, UInt64(len(deps)))
        for d in deps:
            put_scalar[DType.uint64](body, d)
        if len(value) > 0:
            put_scalar[DType.uint64](body, UInt64(len(value)))
            body.extend(value.copy())
        var id = self._new_id()
        self._submit(id, KIND_TASK_AFTER, task_id, body^, deps.copy(), prefer)
        return ObjectRef[R](id)

    def _submit(
        mut self,
        id: UInt64,
        kind: UInt8,
        task_id: UInt64,
        var payload: List[UInt8],
        var deps: List[UInt64],
        prefer: String = String(),
    ) raises:
        # Refused here, before it's recorded: no frame carries it.
        check_payload(len(payload))
        if prefer.byte_length() > MAX_PREFER:
            raise Error(
                "a task's preference is at most ",
                MAX_PREFER,
                " bytes, got ",
                prefer.byte_length(),
            )
        self._flush_releases()
        for d in deps:
            self._dependents[d] = self._dependents.get(d, 0) + 1
        self._live[id] = True
        self._subs[id] = _Submission(kind, task_id, payload^, deps^)
        if prefer:
            self._prefers[id] = prefer
        var sent = True
        var out = List[UInt8]()
        self._append_prefer(out, id)
        append_frame(out, kind, id, task_id, self._subs[id].payload)
        try:
            self._write(out)
        except:
            sent = False
        if not sent:
            # Resuming resends this submission with the rest.
            self._resume(Error("lost the head while submitting"))

    def _append_prefer(mut self, mut out: List[UInt8], id: UInt64) raises:
        """Appends submission `id`'s preference frame, if it has one and the
        head reads it; an older head would drop this driver for the kind,
        so it gets none, and places the task as it would any other."""
        if id not in self._prefers or not (self._features & HEAD_READS_PREFER):
            return
        append_frame(
            out,
            KIND_PREFER,
            id,
            0,
            List[UInt8](self._prefers[id].as_bytes()),
        )

    def _send(mut self, kind: UInt8, id: UInt64, payload: List[UInt8]) raises:
        """Sends a frame to the head, resuming with a new head if it's gone."""
        self._flush_releases()
        var out = List[UInt8]()
        append_frame(out, kind, id, 0, payload)
        try:
            self._write(out)
        except e:
            self._resume(e)
            write_frame(self._head, kind, id, 0, payload)

    def _write(mut self, frames: List[UInt8]) raises:
        """Writes whole frames to the head, reading what it sends meanwhile.
        A head whose queue is full stops reading this driver, which then
        waits here; reading meanwhile lets the head send results, so its
        output buffer doesn't grow while the driver waits, and the results
        come here instead."""
        var sent = 0
        while sent < len(frames):
            var n = send_some(
                self._head.fd,
                frames.unsafe_ptr().unsafe_offset(sent),
                len(frames) - sent,
            )
            sent += n
            if sent == len(frames):
                return
            var rev = poll([self._head.fd], [POLLOUT | POLLIN], -1)
            if rev[0] & (POLLIN | POLLHUP | POLLERR):
                var f = read_frame(self._head)
                if not f:
                    raise Error("the head closed the connection")
                self._take(f.take())

    def _settle(mut self, id: UInt64):
        """`id`'s task is done: it no longer needs its inputs kept."""
        var sub = self._subs.pop(id, _Submission(0, 0, [], []))
        _ = self._prefers.pop(id, String())
        for d in sub.deps:
            var n = self._dependents.get(d, 0) - 1
            if n > 0:
                self._dependents[d] = n
                continue
            _ = self._dependents.pop(d, 0)
            if d in self._released:
                self._drop_local(d)
                if self._release_due.pop(d, False):
                    self._releases.append(d)

    def _flush_releases(mut self) raises:
        """Sends the releases `_settle` found due. Those objects are gone
        here already, so a resume needn't send them again."""
        if len(self._releases) == 0:
            return
        var out = List[UInt8]()
        for id in self._releases:
            append_frame(out, KIND_RELEASE, id, 0, List[UInt8]())
        self._releases.clear()
        try:
            self._write(out)
        except e:
            self._resume(e)

    def _forget_calls(mut self, actor: UInt64, upto: UInt64):
        """Stops keeping the calls to `actor` up to object `upto`: a
        checkpoint has them."""
        var done = List[UInt64]()
        for entry in self._kept_calls.items():
            if entry.key > upto:
                continue
            var pos = 0
            try:
                if get_scalar[DType.uint64](entry.value.payload, pos) == actor:
                    done.append(entry.key)
            except:
                pass
        for id in done:
            _ = self._kept_calls.pop(id, _Submission(0, 0, [], []))

    def _drop_local(mut self, id: UInt64):
        _ = self._results.pop(id, List[UInt8]())
        _ = self._errors.pop(id, String())
        _ = self._located.pop(id, List[UInt8]())
        _ = self._claimed.pop(id, False)
        _ = self._live.pop(id, False)

    def _resume(mut self, cause: Error) raises:
        """Reconnects to a restarted head and gives it back this driver's state.

        In local mode the head is this process's child and doesn't come back,
        so the error stands.
        """
        if self._head_addr == "":
            raise cause.copy()
        print("dista driver: lost the head (", cause, "), resuming")
        self._resumes += 1
        # What the old head sent before it went is still readable here, as
        # when a send fails first: take it, or the answers in it are lost.
        try:
            while poll_readable([self._head.fd], 0)[0]:
                var f = read_frame(self._head)
                if not f:
                    break
                self._take(f.take())
        except:
            pass
        while True:
            # Raises once the head has been unreachable for
            # DISTA_CONNECT_TIMEOUT seconds.
            self._head.close()
            self._head = connect_head(self._head_addr)
            try:
                self._replay()
                return
            except e:
                if self._refusal:
                    # Trying again gets the same answer.
                    raise Error(
                        "the restarted head refused this driver: ",
                        self._refusal,
                    )
                print("dista driver: lost the head again resuming (", e, ")")

    def _replay(mut self) raises:
        """Says hello under this driver's number and sends back its state."""
        var hello = _hello_payload(self._role, self._hash)
        put_scalar[DType.uint64](hello, self._driver)
        if self._epoch != 0:
            put_scalar[DType.uint64](hello, self._epoch)
        write_frame(self._head, KIND_HELLO, 0, 0, hello)
        var f = read_frame(self._head)
        if f and f.value().kind == KIND_ERROR:
            self._refusal = message(f.value().payload)
            raise Error(self._refusal)
        if not f or f.value().kind != KIND_WELCOME:
            raise Error("the restarted head didn't welcome this driver back")
        # The restarted head may be another version.
        self._features = _features_of(f.value().payload)
        if len(self._groups) > 0:
            write_frame(self._head, KIND_GROUPS, 0, 0, self._groups)
        # Oldest first, so every task's inputs are back before it is, and
        # every actor before its calls.
        var n = 0
        while n < Int(self._counter):
            n += 1
            var id = (self._driver << DRIVER_SHIFT) | UInt64(n)
            if id in self._streams:
                self._replay_stream(id)
                n += ITEMS_PER_STREAM
                continue
            if id in self._creates:
                # Its checkpoint, if it has one, is in object storage: the
                # new head restores it from there.
                ref c = self._creates[id]
                write_frame(self._head, c.kind, id, c.task_id, c.payload)
                continue
            if id not in self._live:
                if id in self._kept_calls:
                    # Released, but the actor's state needs it: run it
                    # again, and let go of its answer.
                    ref c = self._kept_calls[id]
                    write_frame(self._head, c.kind, id, c.task_id, c.payload)
                    write_frame(self._head, KIND_RELEASE, id, 0, List[UInt8]())
                continue
            if self._replay_held(id):
                pass
            elif id in self._subs:
                var out = List[UInt8]()
                self._append_prefer(out, id)
                ref sub = self._subs[id]
                append_frame(out, sub.kind, id, sub.task_id, sub.payload)
                self._head.write_all(out)
                continue
            if id in self._kept_calls:
                # Answered, but no checkpoint includes it: the restored actor
                # runs it again, and the head keeps the answer it has.
                ref c = self._kept_calls[id]
                write_frame(self._head, c.kind, id, c.task_id, c.payload)
        write_frame(
            self._head,
            KIND_RESUMED,
            self._driver << DRIVER_SHIFT,
            0,
            List[UInt8](),
        )
        # Released objects came back only for the tasks that need them, and
        # are released once those settle here (`_release_due`).

    def _replay_held(mut self, id: UInt64) raises -> Bool:
        """Gives a restarted head `id` back if it has settled: a small result
        or error as it is, a result on a worker as a claim. False if it
        hasn't."""
        if id in self._results:
            write_frame(self._head, KIND_RESULT, id, 0, self._results[id])
        elif id in self._errors:
            write_frame(
                self._head, KIND_ERROR, id, 0, self._errors[id].as_bytes()
            )
        elif id in self._located or id in self._claimed:
            write_frame(self._head, KIND_CLAIM, id, 0, List[UInt8]())
            # Where it was may be stale: a task run twice across restarts
            # leaves copies, and the new head may keep the other one. It
            # says where it has the result in reply; until then the claim
            # stands, through further restarts.
            _ = self._located.pop(id, List[UInt8]())
            self._claimed[id] = True
        else:
            return False
        return True

    def _replay_stream(mut self, id: UInt64) raises:
        """Gives a restarted head stream `id` back: the items held here, and
        its end. A stream that hadn't ended fails, and isn't sent again:
        the items its driver took would come twice. Only the items held
        here are looked at, not the `ITEMS_PER_STREAM` IDs."""
        if id in self._live and not self._settled(id):
            self._errors[id] = String(STREAM_INTERRUPTED)
            self._settle(id)
        var items = List[UInt64]()
        var last = id + UInt64(ITEMS_PER_STREAM)
        for entry in self._results.items():
            if entry.key > id and entry.key <= last:
                items.append(entry.key)
        for entry in self._errors.items():
            if entry.key > id and entry.key <= last:
                items.append(entry.key)
        for entry in self._located.items():
            if entry.key > id and entry.key <= last:
                items.append(entry.key)
        for entry in self._claimed.items():
            if entry.key > id and entry.key <= last:
                items.append(entry.key)
        sort(items)
        for k in range(len(items)):
            if k > 0 and items[k] == items[k - 1]:
                continue
            _ = self._replay_held(items[k])
        if id in self._live:
            _ = self._replay_held(id)

    def _settled(self, id: UInt64) -> Bool:
        return id in self._results or id in self._errors or id in self._located

    def error_of(self, id: UInt64) -> Optional[String]:
        """The error of object `id`, if its task has failed: what `get`
        would raise, known without fetching anything. None while it runs,
        once it has succeeded, and after it's released."""
        if id in self._errors:
            try:
                return self._errors[id]
            except:
                pass
        return None

    def size_of(self, id: UInt64) -> Optional[Int]:
        """The encoded bytes of object `id`'s result, known without fetching:
        a small result's from the copy here, a stored one's from where it
        lives. None while its task runs, if it failed, after it's released,
        and while a restarted head hasn't said where a stored one is."""
        if id in self._errors:
            return None
        if id in self._results:
            try:
                return len(self._results[id])
            except:
                pass
        elif id in self._located:
            try:
                return self._where(id).size
            except:
                pass
        return None

    def _read_one(mut self) raises:
        var f: Optional[Frame]
        try:
            f = read_frame(self._head)
        except e:
            self._resume(e)
            return
        if not f:
            self._resume(Error("the head closed the connection"))
            return
        self._take(f.take())
        self._flush_releases()

    def _take(mut self, var frame: Frame) raises:
        """Handles a frame from the head."""
        var id = frame.object_id
        # A released object is still kept while an unsettled task needs it:
        # a restarted head would need it back.
        var keep = id not in self._released or id in self._dependents
        if frame.kind == KIND_RESULT or frame.kind == KIND_ERROR:
            if keep:
                if frame.kind == KIND_RESULT:
                    self._results[id] = frame.payload.copy()
                else:
                    self._errors[id] = message(frame.payload)
            self._settle(id)
        elif frame.kind == KIND_LOCATED:
            _ = self._claimed.pop(id, False)
            if keep:
                self._located[id] = frame.payload.copy()
            self._settle(id)
        elif frame.kind == KIND_TIMELINE:
            self._spans.extend(parse_timeline(frame.payload))
            self._timeline_answered = True
        elif frame.kind == KIND_COVERED:
            var pos = 0
            self._forget_calls(id, get_scalar[DType.uint64](frame.payload, pos))
        elif frame.kind == KIND_STATS:
            var pos = 0
            var n = List[Int]()
            for _ in range(5):
                n.append(Int(get_scalar[DType.uint64](frame.payload, pos)))
            self._stats = HeadStats(n[0], n[1], n[2], n[3], n[4])
            self._group_slots = None
            if len(frame.payload) >= pos + 16:
                var slots = Int(get_scalar[DType.uint64](frame.payload, pos))
                var fixed = get_scalar[DType.uint64](frame.payload, pos)
                self._group_slots = GroupSlots(slots, fixed == 1)
            self._workers = None
            if len(frame.payload) >= pos + 8:
                # Asked with object ID 1: the workers, each an address.
                var n = Int(get_scalar[DType.uint64](frame.payload, pos))
                if n < 0 or n > (len(frame.payload) - pos) // ADDR_SIZE:
                    raise Error("a stats reply with a bad worker count ", n)
                var found = List[String](capacity=n)
                for _ in range(n):
                    var a = decode_addr(frame.payload, pos)
                    found.append(addr_key(a[0], a[1]))
                self._workers = found^
        else:
            raise Error("driver got frame kind ", Int(frame.kind))

    def ready[R: AnyType](mut self, r: ObjectRef[R]) raises -> Bool:
        """Returns whether `r`'s task has finished, without waiting for it."""
        while not self._settled(r.id):
            if not poll_readable([self._head.fd], 0)[0]:
                return False
            self._read_one()
        return True

    def get[R: Movable](mut self, r: ObjectRef[R]) raises -> R:
        """Waits for `r`'s task and returns its result, or raises its error."""
        if r.id in self._released:
            raise Error(r, " was released")
        while not self._settled(r.id):
            self._read_one()
        if r.id in self._errors:
            raise Error(self._errors[r.id])
        var pos = 0
        if r.id not in self._results:
            var before = self._located[r.id].copy()
            try:
                return self._stored[R](r.id)
            except e:
                # Its worker may have drained and left, and the head have
                # said where the result moved: read what it sent, and try
                # there.
                self._forget_fetcher(r.id, before)
                while poll_readable([self._head.fd], 0)[0]:
                    self._read_one()
                if r.id not in self._located or self._located[r.id] == before:
                    raise e^
                return self._stored[R](r.id)
        return decode[R](self._results[r.id], pos)

    def take[R: Movable & Deinitable](mut self, r: ObjectRef[R]) raises -> R:
        """Waits for `r`'s task, returns its result and releases `r`: `get`
        then `release`, for a result read once, which is most of them.

        A result `get` returned stays here, at the head and on its worker
        until it's released, so a driver that only gets grows without bound.
        `take` lets go as it reads, and a small result is decoded from the
        bytes it drops rather than from a copy. A task given `r` as input
        still gets it. It raises `r`'s error, released all the same.
        """
        if r.id in self._released:
            raise Error(r, " was released")
        while not self._settled(r.id):
            self._read_one()
        if r.id in self._results and self._dependents.get(r.id, 0) == 0:
            # Nothing pending needs these bytes again: decode from them.
            var bytes = self._results.pop(r.id)
            self.release(r)
            var pos = 0
            return decode[R](bytes, pos)
        try:
            var value = self.get(r)
            self.release(r)
            return value^
        except e:
            self.release(r)
            raise e^

    def take[
        R: Copyable & Deinitable
    ](mut self, refs: List[ObjectRef[R]]) raises -> List[R]:
        """Takes every ref in `refs`, in order: their results, each released
        as it's read. The first error raises, and the refs after it stay held.
        """
        var out = List[R](capacity=len(refs))
        for r in refs:
            out.append(self.take(r))
        return out^

    def get[
        R: Movable
    ](mut self, r: ObjectRef[R], timeout: Float64) raises -> R:
        """Waits up to `timeout` seconds for `r`'s task and returns its
        result, or raises its error. Past the timeout it raises an error that
        starts with "timed out"; `r` stays valid, to wait on again or cancel.
        """
        if r.id in self._released:
            raise Error(r, " was released")
        var deadline = Int(perf_counter_ns()) + Int(max(timeout, 0.0) * 1e9)
        while not self._settled(r.id):
            var left = deadline - Int(perf_counter_ns())
            if left <= 0:
                raise Error("timed out after ", timeout, " s waiting for ", r)
            if poll_readable([self._head.fd], left // 1_000_000 + 1)[0]:
                self._read_one()
        return self.get(r)

    def wait(
        mut self, ids: List[UInt64], count: Int = 1, timeout: Float64 = -1.0
    ) raises -> List[Int]:
        """Waits until `count` of these objects' tasks have finished, and
        returns the positions in `ids` of every one that has, in order.

        A task that failed has finished: `get` raises its error. It may
        return more than `count` positions, when more had finished, and fewer
        once `timeout` seconds pass: a negative `timeout` waits without end,
        and 0 only looks. `count` past `len(ids)` means all of them. Nothing
        is fetched, released or changed, so the same list can be waited on
        again. This is the form for refs of several result types: an
        `ObjectRef`'s `id` is its object.
        """
        for id in ids:
            if id in self._released:
                raise Error("object ", id, " was released")
        var want = min(count, len(ids))
        var deadline = Int(perf_counter_ns()) + Int(max(timeout, 0.0) * 1e9)
        while True:
            var done = List[Int]()
            for i in range(len(ids)):
                if self._settled(ids[i]):
                    done.append(i)
            if len(done) >= want:
                return done^
            var ms = -1
            if timeout >= 0.0:
                var left = deadline - Int(perf_counter_ns())
                if left <= 0:
                    return done^
                ms = left // 1_000_000 + 1
            if poll_readable([self._head.fd], ms)[0]:
                self._read_one()
                # Take what else has already arrived before looking again.
                while poll_readable([self._head.fd], 0)[0]:
                    self._read_one()

    def wait[
        R: AnyType
    ](
        mut self,
        refs: List[ObjectRef[R]],
        count: Int = 1,
        timeout: Float64 = -1.0,
    ) raises -> List[Int]:
        """Waits until `count` of `refs` have finished: see `wait` on ids."""
        var ids = List[UInt64](capacity=len(refs))
        for r in refs:
            ids.append(r.id)
        return self.wait(ids, count, timeout)

    def cancel[R: AnyType](mut self, r: ObjectRef[R]) raises:
        """Gives up on `r`: if its task hasn't run, it never does; if it's
        running, it finishes on its worker and the result is dropped. `get`
        raises "cancelled" from then on, and so does any task waiting on
        `r`. A result that's already here is kept, and `get` returns it. An
        actor call still runs, since later calls expect its effect, but its
        answer is "cancelled". `release` it as any other ref.
        """
        if r.id in self._released or self._settled(r.id):
            return
        self._send(KIND_CANCEL, r.id, List[UInt8]())

    def cancel[R: AnyType](mut self, refs: List[ObjectRef[R]]) raises:
        """Cancels every ref in `refs`."""
        for r in refs:
            self.cancel(r)

    def cancel[X: AnyType](mut self, s: StreamRef[X]) raises:
        """Cancels stream `s`: its task's next `put`, or the one waiting for
        the window, raises "cancelled", and the task ends. `next` returns
        the items already answered, then raises "cancelled". Those items
        stay until released, as any result."""
        if s._ended:
            return
        self.cancel(ObjectRef[Int](s.id))

    def _stored[R: Movable](mut self, id: UInt64) raises -> R:
        """Decodes a result that lives on a worker, from where it was last
        said to be."""
        var pos = 0
        var loc = self._where(id)
        if loc.is_local():
            # The file is visible here: decode straight from the mapping.
            var m = SharedMapping(loc.path)
            if loc.size > m.size():
                raise Error("shared object ", loc.path, " is truncated")
            return decode[R](m.bytes()[: loc.size], pos)
        self._fetch(id, loc)
        return decode[R](self._results[id], pos)

    def _forget_fetcher(mut self, id: UInt64, location: List[UInt8]):
        """Stops reusing the connection to the worker at `location`, which
        failed: the next fetch from there connects again."""
        try:
            var pos = 0
            var loc = Location.decode(location, pos)
            _ = self._fetcher_index.pop(addr_key(loc.ip, loc.port), -1)
        except:
            pass

    def release[R: AnyType](mut self, r: ObjectRef[R]) raises:
        """Says this driver is done with `r`.

        The result is freed, here, at the head and on its worker, once no
        submitted task still needs it; a task already given `r` as input
        still gets it. Releasing before the task has finished is fine: the
        result is dropped when it arrives. `get(r)` raises from now on, and a
        task submitted on `r` afterwards fails.
        """
        if r.id in self._released:
            return
        self._released[r.id] = True
        if self._dependents.get(r.id, 0) > 0:
            # Its copy stays here, and the head keeps it, until the tasks
            # that take it settle here: a restarted head would need it back.
            self._release_due[r.id] = True
            return
        self._drop_local(r.id)
        self._send(KIND_RELEASE, r.id, List[UInt8]())

    def release[R: AnyType](mut self, refs: List[ObjectRef[R]]) raises:
        """Releases every ref in `refs`."""
        for r in refs:
            self.release(r)

    def release[X: AnyType](mut self, s: StreamRef[X]) raises:
        """Says this driver is done with stream `s`: releasing one that
        hasn't ended cancels it, as `cancel` does, and `next` raises from
        then on. The items `next` returned stay until released. A stream
        read to its end has nothing left to release."""
        if s._ended:
            return
        self.release(ObjectRef[Int](s.id))

    def stats(mut self) raises -> HeadStats:
        """Asks the head what it holds. Frames that arrive first are kept."""
        self._ask_stats(String())
        return self._stats.value().copy()

    def group_slots(mut self, group: String) raises -> Optional[GroupSlots]:
        """Asks the head how many slots worker group `group` ("" for none)
        has, and whether more of its workers can join; None from a head
        older than this question. Frames that arrive first are kept."""
        self._ask_stats(group)
        return self._group_slots.copy()

    def workers(mut self, group: String = "") raises -> List[String]:
        """The workers that take this program's tasks of worker group
        `group` ("" for none), each by its object server's `ip:port`: what
        `prefer` names a worker by. Workers hosting an actor or draining
        are left out. Empty from a head older than this question, which
        sends none. Frames that arrive first are kept."""
        self._ask_stats(group, workers=True)
        if not self._workers:
            return List[String]()
        return self._workers.value().copy()

    def _ask_stats(mut self, group: String, workers: Bool = False) raises:
        """Sends a stats frame naming `group` and reads until its reply; with
        `workers`, object ID 1, which asks for the workers too."""
        self._stats = None
        self._workers = None
        var body = List[UInt8](group.as_bytes())
        var ask = UInt64(1) if workers else UInt64(0)
        self._send(KIND_STATS, ask, body)
        var asked = self._resumes
        while not self._stats:
            self._read_one()
            if self._resumes != asked:
                # The head that was asked is gone: ask the new one.
                asked = self._resumes
                self._send(KIND_STATS, ask, body)

    def spans(mut self) raises -> List[TaskSpan]:
        """Every task this driver submitted that has finished, with its
        timeline, since the last call. A head restart loses the spans it held
        and those of tasks running then.
        """
        self._timeline_answered = False
        self._send(KIND_TIMELINE, 0, List[UInt8]())
        var asked = self._resumes
        while not self._timeline_answered:
            self._read_one()
            if self._resumes != asked:
                asked = self._resumes
                self._send(KIND_TIMELINE, 0, List[UInt8]())
        var out = self._spans^
        self._spans = List[TaskSpan]()
        return out^

    @staticmethod
    def clock() -> UInt64:
        """Wall-clock nanoseconds, the clock the timeline uses: the start to
        give `span`."""
        return wall_ns()

    def span(mut self, name: String, start: UInt64, end: UInt64 = 0):
        """Records a stretch of this driver's own work for the timeline, from
        `start` (from `clock`) to `end`, or to now. `timeline` draws these as
        the driver's track, above the workers."""
        if len(self._driver_spans) < MAX_DRIVER_SPANS:
            self._driver_spans.append(
                _DriverSpan(name, start, end if end != 0 else wall_ns())
            )

    def bytes_fetched(self) -> Int:
        """How many result bytes this driver has fetched over sockets."""
        return self._socket_bytes

    def _where(self, id: UInt64) raises -> Location:
        var pos = 0
        return Location.decode(self._located[id], pos)

    def location[R: AnyType](mut self, r: ObjectRef[R]) raises -> String:
        """Where `r`'s result lives: a worker's `ip:port`, then its node-store
        file if it has one; "" if it came back with the reply. Waits for the
        task to finish.
        """
        while not self._settled(r.id):
            self._read_one()
        if r.id not in self._located:
            return String()
        var loc = self._where(r.id)
        var place = addr_key(loc.ip, loc.port)
        if loc.path != "":
            place += " " + loc.path
        return place

    def _fetch(mut self, id: UInt64, loc: Location) raises:
        """Copies a result from the worker holding it, over a socket."""
        var key = addr_key(loc.ip, loc.port)
        if key not in self._fetcher_index:
            var s = Stream.connect(
                loc.ip, loc.port, timeout_ms=peer_connect_timeout_ms()
            )
            send_auth(s)
            self._fetchers.append(s^)
            self._fetcher_index[key] = len(self._fetchers) - 1
        var i = self._fetcher_index.get(key, -1)
        write_frame(self._fetchers[i], KIND_FETCH, id, 0, fetch_payload())
        var parts = Parts()
        while True:
            var f = read_frame(self._fetchers[i])
            if not f:
                raise Error("the worker holding object ", id, " hung up")
            ref frame = f.value()
            if frame.kind == KIND_RESULT:
                self._socket_bytes += len(frame.payload)
                self._results[id] = frame.payload.copy()
                return
            if frame.kind != KIND_PART:
                raise Error(message(frame.payload))
            # A result too large for one frame comes in parts.
            if parts.add(frame.payload):
                self._socket_bytes += parts.size
                self._results[id] = parts^.take()
                return


def _one_argument[T: TaskLike]() raises:
    """A `Task2` or `Task3` given one argument would decode garbage on its
    worker: refuse it here, by name."""
    if T.arity() != 1:
        raise Error(
            T.name(),
            " takes ",
            T.arity(),
            " arguments: pass them all to rt.remote",
        )


struct TaskContext(Movable):
    """What a worker hands a `CtxTask`: a client of its own to the head,
    opened the first time a task asks for it. A `TaskStream` gets its sink
    from here, which the worker sets while the stream runs. A
    `StatefulTask` gets its worker's states from here too."""

    var _connect_to: String
    var _resume_at: String
    var _hash: UInt64
    var _groups: List[UInt8]
    """The registry's groups frame, which its client sends too."""
    var _client: Optional[Client]
    var stream: StreamSink
    """Where the running stream's items go; the default raises."""
    var _states: Optional[StatesPtr]
    """The worker's stateful tasks' states; None outside a worker."""

    def __init__(
        out self,
        connect_to: String,
        resume_at: String,
        registry_hash: UInt64,
        var groups: List[UInt8] = List[UInt8](),
        states: Optional[StatesPtr] = None,
    ):
        """`connect_to` is the head's `host:port`; `resume_at` the same in a
        cluster, or "" in local mode, where the head doesn't come back.
        `states` is the worker's, for its stateful tasks."""
        self._connect_to = connect_to
        self._resume_at = resume_at
        self._hash = registry_hash
        self._groups = groups^
        self._client = None
        self.stream = StreamSink()
        self._states = states

    def states(self) raises -> StatesPtr:
        """The worker's stateful tasks' states."""
        if not self._states:
            raise Error("a StatefulTask runs only on a worker")
        return self._states.value()

    def client(mut self) raises -> ref[self._client.value()] Client:
        if not self._client:
            if self._connect_to == "":
                raise Error("this worker has no head address for a client")
            self._client = Client(
                connect_head(self._connect_to),
                self._resume_at,
                self._hash,
                ROLE_CLIENT,
                self._groups.copy(),
            )
        return self._client.value()


trait CtxTaskLike(TaskLike):
    """A task that runs with a `Client`, to call actors or submit tasks."""

    @staticmethod
    def run_ctx(
        args: Span[UInt8, _], mut out: List[UInt8], mut ctx: TaskContext
    ) raises:
        ...


struct CtxTask[
    A_: Movable & Deinitable,
    R_: Movable & Deinitable,
    f: def(mut Client, A_) thin raises -> R_,
](CtxTaskLike):
    """A remote function that also gets a `Client`: from inside the task it
    can call actors, whose handles it was given, and submit tasks.

    ```mojo
    def bump(mut c: Client, h: ActorHandle[CounterActor]) raises -> Int:
        return c.take(c.call[Add](h, 1))

    comptime Bump = CtxTask[ActorHandle[CounterActor], Int, bump]
    ```

    A call from a task blocks that task until the answer comes; an actor
    calling back into the worker that's waiting on it would deadlock, and
    tasks never run on an actor's worker, so a task can't.
    """

    comptime A = Self.A_
    comptime R = Self.R_

    @staticmethod
    def name() -> StaticString:
        return reflect_fn[Self.f].linkage_name()

    @staticmethod
    def id() -> UInt64:
        return fnv1a64(Self.name())

    @staticmethod
    def run(args: Span[UInt8, _], mut out: List[UInt8]) raises:
        raise Error(Self.name(), " needs a context: run it through run_ctx")

    @staticmethod
    def run_ctx(
        args: Span[UInt8, _], mut out: List[UInt8], mut ctx: TaskContext
    ) raises:
        var pos = 0
        var a = decode[Self.A](args, pos)
        if pos != len(args):
            raise Error(
                Self.name(), ": ", len(args) - pos, " argument bytes left over"
            )
        var r = Self.f(ctx.client(), a)
        encode(r, out)


trait CtxMethodLike(MethodLike):
    """A method that runs with a `Client`, to call other actors."""

    @staticmethod
    def call_ctx(
        state: StatePtr,
        args: Span[UInt8, _],
        mut out: List[UInt8],
        mut ctx: TaskContext,
    ) raises:
        ...


struct CtxMethod[
    Act_: ActorLike,
    A_: Movable & Deinitable,
    R_: Movable & Deinitable,
    f: def(mut Act_.S, mut Client, A_) thin raises -> R_,
](CtxMethodLike):
    """A method of `Act_` that also gets a `Client`, so an actor can call
    another actor, or submit tasks.

    The call blocks this actor until the answer comes. An actor that calls
    one which, before answering, calls it back waits on itself: a cycle of
    actor calls deadlocks, as it would with one thread per actor anywhere.
    """

    comptime A = Self.A_
    comptime R = Self.R_
    comptime Act = Self.Act_

    @staticmethod
    def name() -> StaticString:
        return reflect_fn[Self.f].linkage_name()

    @staticmethod
    def id() -> UInt64:
        return fnv1a64(Self.name())

    @staticmethod
    def owner() -> UInt64:
        return Self.Act.id()

    @staticmethod
    def call(
        state: StatePtr, args: Span[UInt8, _], mut out: List[UInt8]
    ) raises:
        raise Error(Self.name(), " needs a context: run it through call_ctx")

    @staticmethod
    def call_ctx(
        state: StatePtr,
        args: Span[UInt8, _],
        mut out: List[UInt8],
        mut ctx: TaskContext,
    ) raises:
        var pos = 0
        var a = decode[Self.A](args, pos)
        if pos != len(args):
            raise Error(
                Self.name(), ": ", len(args) - pos, " argument bytes left over"
            )
        var r = Self.f(state.unsafe_bitcast[Self.Act.S]()[], ctx.client(), a)
        encode(r, out)
