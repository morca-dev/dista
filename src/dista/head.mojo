"""The head: one event loop that schedules every driver's tasks onto workers.

Drivers and workers connect to the head and say hello with their role and
registry hash. A head built into a program refuses a peer whose hash isn't
its own, so every process runs the same tasks. A generic head (`dista head`,
registry hash 0) takes any, and hands a driver's tasks and actors only to
workers built from the same program, so one head serves several programs.
Observers (`dista status`, `timeline` and `stop`) say hello without a hash. A driver gets a number, which becomes the top bits of
every object ID it creates, so the head knows where each result goes.

The loop `poll`s the listener and every connection. Drivers send tasks, ready
to run or waiting on other results; the head queues them, hands them to
workers round-robin up to `pipeline` in flight each, and forwards each result
or error to the driver that owns it. A task whose inputs live mostly on one
node goes to a worker there when one is free (see `_pick`). Every socket is non-blocking with its
own output queue (`Conn`), so a slow peer can't stall anyone else.

Small results come through the head, which keeps them, because a task
submitted later may take one as input. A large result stays on the worker
that computed it: the head records where, tells the owning driver, and sends
a task that needs it as task-inputs, so the worker running that task fetches
it from its peer. A worker that goes away loses the results it held: dista
doesn't rebuild them (that's Ray's lineage reconstruction), so a task that
needs one fails, naming it, and an orchestrator runs the job again. The
tasks it was running are sent to another worker, up to `DISTA_TASK_RETRIES`
times (default 3), unless an input they read from that worker is gone too.

Submissions are admitted, not just accepted. While the tasks queued or
waiting on inputs reach `DISTA_MAX_QUEUED` (default 100,000), or their
arguments `DISTA_MAX_QUEUED_BYTES` (default 1 GiB), the head stops reading
from drivers. Their sockets fill, and `remote` blocks until workers drain the
queue: backpressure through TCP, with no frame of its own. Clients inside a
worker's task are read regardless, since pausing one would hold that worker,
and with every worker held, nothing would drain. 0 turns a limit off.

A driver that doesn't read what the head sends it, busy elsewhere, would
grow the head's output buffer by every result. Past `DISTA_MAX_DRIVER_BUFFER`
bytes waiting for it (default 256 MiB), its queued tasks aren't sent to
workers until it reads; its queue then fills, and admission control stops its
submissions. A driver waiting to submit reads meanwhile (see `Client`), so
this doesn't deadlock it.

Every object is reference counted: its driver holds it until it releases it
(or disconnects), and each submitted task taking it as input holds it until
that task settles. A driver releases an object only once the tasks it
submitted on it have settled on its side, so a head that restarts before
their answers arrive still has the input when they run again. At zero the head forgets the object and tells the worker
holding it, if one does, to delete it. An object released before its task
finishes is freed when the task settles.

The head keeps nothing on disk. When it restarts, its state comes back from
its peers: workers rejoin and report the results they hold, and each driver
reconnects under its old number and restores, claims or resubmits everything
it still needs (see `frame.mojo`). A reported result no resumed driver
claimed is freed, as is one whose driver hasn't come back
`DISTA_ORPHAN_SECONDS` (default 120) after a worker reported it. Only a
resuming driver claims a reported result: a new driver never does, and is
numbered from a random start, so it rarely shares a number with a driver of
the head before (or names an actor whose old checkpoints are still in
`DISTA_CHECKPOINT_URI`). A task that was running when the head died may run
again.

A running `TaskStream`'s items arrive while it runs, each a result or stored
frame whose task ID is the stream's. The head holds each for the stream's
driver, as if the driver had submitted it, and delivers it like any result.
The stream is in flight until its own ID is answered, with the number of
items or an error. A stream whose worker goes away runs again elsewhere only
if none of its items was answered yet; otherwise its end fails. The driver's
credits, how many items it has taken, go on to the stream's worker, whose
`put` waits for them once the window is full. When the driver cancels the
stream, releases it before it ended, or leaves, the head sends the worker a
stream-stop, and drops whatever the stream answers after. A stream on other
results is a task-after with the `STREAM` flag, sent to its worker as a
task-stream, or as task-inputs with the flag. A restarted head knows no
stream: its driver fails the ones that hadn't ended and doesn't send them
again, and their items it answers are dropped.

A worker told to stop drains (see `worker.mojo`). The head sends it no more
tasks and has the other workers adopt every result it holds: each fetches
its copy, the head records where the result is now, and tells the driver
that owns it. A task sent the old location still finds the result, since the
draining worker keeps serving until it's gone. Once the worker runs no task
and holds nothing, the head lets it go, and it leaves without anything
failing or running again. An actor on a draining worker moves: the head
holds its new calls, asks for a checkpoint after the ones it sent, and once
that's written, restores the actor on another worker and sends the held
calls there, so none runs twice. Without `DISTA_CHECKPOINT_URI` the
checkpoint fails, and the actor restarts when its worker leaves, replaying
its calls, as for one lost.

A worker may be in a group (`DISTA_GROUP`, the end of its hello), and a
task runs only on a worker of its own group: one with no group only on a
worker with none. A driver whose tasks have groups sends a groups frame
after its welcome, which the head keeps for it, and a task's group is looked
up when it's queued: its queue is its program's and its group's, and a
worker takes tasks only from its own program's and group's queue. Slots,
capacity, placement by data location and retries all work within a group.
A cluster keeps a task of a group with no worker queued; local mode, where
nobody adds one, fails it at once, as it fails every queued task once all
its workers have gone. An actor's group works the same way: it's placed,
restored after a lost worker, and moved off a draining one only onto a
worker of its group, and in local mode one of a group with no worker left
fails. `dista drain` refuses the last worker of a group while tasks of that
group are queued, waiting or running; a draining worker's actor with no
other worker of its group to go to waits, restored once one joins.

An actor is placed on a worker that hosts no other and runs no stream, the
one with the fewest tasks in flight, as soon as it's created; the worker builds it once those
tasks finish. From then on the head sends that worker only the actor's calls,
each as it arrives, so they run in order. An actor created when every worker
hosts one waits for a worker to join or an actor to be killed. Killing an
actor, or its driver leaving, frees its worker for tasks.

The head keeps every call made to an actor since its last checkpoint. When
the actor's worker goes away, the actor is placed on another worker, built
again from that checkpoint, or from its constructor if it has none, and
those calls are run again in order, so its state is rebuilt: calls run at
least once. Each call is answered once: a call answered before the restart
keeps its first answer, and the replay's is dropped.

A checkpoint is asked for every `checkpoint_every` calls, if the actor was
created with one, and whenever a driver asks. The head sends it to the
actor's worker between calls, numbered by the calls it covers, and once the
worker says it's written, forgets the calls it covers, and tells each
caller the newest of its calls the checkpoint includes.

After a head restart, a resuming driver creates its actors again. The head
restores each from its newest checkpoint in `DISTA_CHECKPOINT_URI`, which
the head lists, or builds it if there's none, and the calls the callers
resend run on that: every call no checkpoint includes, answered or not.
"""

from std.ffi import c_int, external_call
from std.os import getenv
from std.time import perf_counter_ns

from dista.auth import cluster_token
from dista.codec import get_scalar, put_scalar
from dista.conn import Conn
from dista.frame import (
    message,
    parse_groups,
    KIND_GROUPS,
    ADDR_SIZE,
    KIND_ACTOR_CALL,
    KIND_ACTOR_CREATE,
    KIND_ACTOR_KILL,
    KIND_ACTOR_RESTORE,
    KIND_ADOPT,
    KIND_ADOPTED,
    KIND_CANCEL,
    KIND_CREDIT,
    KIND_CAPACITY,
    KIND_CHECKPOINT,
    KIND_CHECKPOINTED,
    KIND_CLAIM,
    KIND_COVERED,
    KIND_DRAIN,
    KIND_ERROR,
    KIND_FREE,
    KIND_HELLO,
    KIND_HOLDING,
    KIND_LOCATED,
    KIND_RELEASE,
    KIND_RESULT,
    KIND_RESUMED,
    KIND_SPAN,
    KIND_STATS,
    KIND_STORED,
    KIND_TASK,
    KIND_TASK_AFTER,
    KIND_TASK_INPUTS,
    KIND_TIMELINE,
    KIND_WELCOME,
    KIND_STATUS,
    KIND_STOP,
    KIND_TASK_MANY,
    KIND_TASK_STREAM,
    KIND_STREAM_STOP,
    KIND_PREFER,
    HEAD_READS_PREFER,
    MAX_PREFER,
    GATHER,
    WITH_VALUE,
    MANY,
    STREAM,
    ROLE_CLIENT,
    ROLE_DRIVER,
    ROLE_OBSERVER,
    ROLE_WORKER,
    decode_addr,
    many_word,
    parse_many,
    Frame,
)
from dista.socket import (
    addr_key,
    POLLERR,
    POLLHUP,
    POLLIN,
    POLLOUT,
    Listener,
    poll,
    wall_ns,
)
from dista.checkpoint import newest_checkpoint
from dista.loss import (
    ACTOR_LOST,
    INPUT_FAILED,
    WORKER_LOST,
    lost_result,
)
from dista.metrics import (
    Histogram,
    answer_scrape,
    metrics_listener,
    write_by_group,
    write_metric,
    write_outcomes,
)
from dista.sizing import CAPACITY_ANNOUNCE
from dista.store import Location
from dista.stream import ITEMS_PER_STREAM
from dista.task import MAX_GROUP, check_group, fnv1a64

comptime DRIVER_SHIFT = 40
"""Object IDs carry their driver's number above this bit."""
comptime MAX_SPANS = 1_000_000
"""Finished task spans the head keeps per driver until it asks for them."""
comptime MAX_DRIVER: UInt64 = 1 << (64 - DRIVER_SHIFT)
"""Driver numbers are below this: they fill an object ID's top bits."""
comptime _ROLE_NONE: UInt8 = 0
comptime _ROLE_GONE: UInt8 = 255
comptime _DRAIN_NO: UInt8 = 0
comptime _DRAIN_YES: UInt8 = 1
comptime _DRAIN_LET_GO: UInt8 = 2


def _mix(var x: UInt64) -> UInt64:
    """splitmix64's finalizer: spreads the bits of `x`."""
    x = (x ^ (x >> 30)) * 0xBF58476D1CE4E5B9
    x = (x ^ (x >> 27)) * 0x94D049BB133111EB
    return x ^ (x >> 31)


def head_epoch() -> UInt64:
    """A random, nonzero number naming one head's lifetime: the wall clock,
    the process ID and the monotonic clock, mixed."""
    var pid = UInt64(Int(external_call["getpid", c_int]()))
    var e = _mix(wall_ns() ^ _mix(pid ^ (UInt64(perf_counter_ns()) << 20)))
    return e if e != 0 else 1


def queue_key(registry_hash: UInt64, group: StringSpan) -> UInt64:
    """The queue a program's tasks of `group` wait in, and that its workers
    of that group take from: the registry hash itself for no group."""
    if group == "":
        return registry_hash
    return _mix(registry_hash ^ fnv1a64(group))


def owner_of(object_id: UInt64) -> UInt64:
    """The number of the driver that created `object_id`."""
    return object_id >> DRIVER_SHIFT


@fieldwise_init
struct _Span(Copyable, Movable):
    """One task's timeline: the head's stamps and the worker's."""

    var object_id: UInt64
    var task_id: UInt64
    var worker: Int
    """The worker that ran it, by its entry in the head's `_book`, or -1."""
    var submitted: UInt64
    var queued: UInt64
    var dispatched: UInt64
    var settled: UInt64
    var arrived: UInt64
    """On the worker: when the task reached it, before any input fetches."""
    var started: UInt64
    var ended: UInt64


struct _Task(Copyable, Movable):
    var object_id: UInt64
    var task_id: UInt64
    var args: List[UInt8]
    var deps: List[UInt64]
    var gather: Bool
    var kind: UInt8
    """`KIND_TASK` with the argument, or `KIND_TASK_INPUTS`, whose input specs
    the head writes as it sends the task, from where its inputs are then
    (`_inputs_spec`); `args` is then a `TaskWith`'s value, or empty."""
    var node: String
    """The node holding more than half of this task's input bytes, which a
    worker there takes first; "" for none."""
    var many: Int
    """A waiting `TaskMany`'s number of results; 0 for any other task."""
    var window: Int
    """A `TaskStream` submitted on other results: its window; -1 for any
    other task."""
    var keep: Bool
    """A waiting `TaskMany` whose results stay on their worker whatever their
    size (`KEEP_ON_WORKER`), sent on in its result count."""
    var prefer: String
    """Where its driver would like it to run (`KIND_PREFER`): a worker's
    `ip:port` or a node's name; "" for no preference. Looked up as it's
    placed (`_pick`), so a worker gone since names nothing."""

    def __init__(
        out self,
        object_id: UInt64,
        task_id: UInt64,
        var args: List[UInt8],
        var deps: List[UInt64] = List[UInt64](),
        gather: Bool = False,
        kind: UInt8 = KIND_TASK,
        var node: String = String(),
        many: Int = 0,
        window: Int = -1,
        keep: Bool = False,
        var prefer: String = String(),
    ):
        self.object_id = object_id
        self.task_id = task_id
        self.args = args^
        self.deps = deps^
        self.gather = gather
        self.kind = kind
        self.node = node^
        self.many = many
        self.window = window
        self.keep = keep
        self.prefer = prefer^

    def is_stream(self) -> Bool:
        """Whether it runs a `TaskStream`: a task-stream, or task-inputs
        for one submitted on other results."""
        return self.kind == KIND_TASK_STREAM or self.window >= 0


@fieldwise_init
struct _GroupRow(Copyable, Movable):
    """One worker group's demand, for `dista status` and `/metrics`."""

    var name: String
    var workers: Int
    var slots: Int
    var ready: Int
    var waiting: Int
    """Tasks waiting for their inputs."""
    var running: Int
    """Tasks and calls in flight on the group's workers."""
    var actors: Int
    """Actors of the group waiting for a worker."""


struct _Actor(Copyable, Movable):
    var type_id: UInt64
    var args: List[UInt8]
    var worker: Int
    """The connection hosting it, or -1 until it's placed."""
    var pending: List[_Task]
    """Calls that arrived before it was placed."""
    var failed: String
    """Why it can't take calls, once its constructor failed or its worker
    went away."""
    var killed: Bool
    """Killed before it was placed: placed anyway, to run its calls, then
    killed."""
    var log: List[_Task]
    """Every call made to it since its last checkpoint, in order: what a
    restart replays."""
    var restarts: Int
    var every: Int
    """Calls between checkpoints, or 0 for only those asked for."""
    var calls: Int
    """Calls made to it so far."""
    var saved: Int
    """The calls its last checkpoint covers, or -1 if it has none."""
    var asked: Int
    """The calls the last checkpoint asked of its worker covers, or -1."""
    var waiters: List[_Waiter]
    """Checkpoints drivers asked for that aren't written yet, oldest first.
    """
    var moving: Int
    """While its worker drains: the calls the checkpoint it moves from
    covers, with later calls held in `pending`; -1 otherwise."""
    var group: String
    """The worker group it's placed in, from its driver's groups frame; ""
    for none."""

    def __init__(
        out self,
        type_id: UInt64,
        var args: List[UInt8],
        every: Int = 0,
        var group: String = String(),
    ):
        self.type_id = type_id
        self.group = group^
        self.args = args^
        self.worker = -1
        self.pending = List[_Task]()
        self.failed = String()
        self.killed = False
        self.log = List[_Task]()
        self.restarts = 0
        self.every = every
        self.calls = 0
        self.saved = -1
        self.asked = -1
        self.waiters = List[_Waiter]()
        self.moving = -1


@fieldwise_init
struct _Waiter(Copyable, Movable):
    """A driver's checkpoint: answered once one covering `calls` is written."""

    var object_id: UInt64
    var calls: Int


comptime _COMPACT_AFTER = 64
"""Tasks handed out of a queue before it may compact."""


struct _Queue(Copyable, Movable, Sized):
    """Tasks ready to run, oldest first, from `head` on.

    A task handed out is moved, not copied, and leaves an empty `_Task` in
    its slot. Once those make up half the list, the tasks still queued move
    down to its start, so a queue that never empties, as under backpressure,
    holds only what's queued, not every task it ever had."""

    var tasks: List[_Task]
    var head: Int
    """The next task to hand out."""

    def __init__(out self):
        self.tasks = List[_Task]()
        self.head = 0

    def __len__(self) -> Int:
        return len(self.tasks) - self.head

    def take(mut self, k: Int) -> _Task:
        """Hands out the task at `k`, one of those from `head` on: the one at
        `head` takes its place."""
        if k != self.head:
            self.tasks.swap_elements(self.head, k)
        var t = _Task(0, 0, List[UInt8]())
        swap(t, self.tasks[self.head])
        self.head += 1
        if self.head == len(self.tasks):
            self.tasks.clear()
            self.head = 0
        elif self.head >= _COMPACT_AFTER and self.head * 2 >= len(self.tasks):
            self._compact()
        return t^

    def _compact(mut self):
        """Moves the queued tasks to the start of a list of their own."""
        var rest = List[_Task](capacity=len(self.tasks) - self.head)
        for k in range(self.head, len(self.tasks)):
            var t = _Task(0, 0, List[UInt8]())
            swap(t, self.tasks[k])
            rest.append(t^)
        self.tasks = rest^
        self.head = 0

    def take_all(mut self) -> List[_Task]:
        """Every queued task, oldest first, leaving the queue empty."""
        self._compact()
        var out = self.tasks^
        self.tasks = List[_Task]()
        return out^


def _env_int(name: String, default: Int) -> Int:
    """An integer from the environment, or `default` if it's unset or bad."""
    try:
        return max(Int(getenv(name, String(default))), 0)
    except:
        return default


comptime DRIVER_READ = 1 << 20
"""Bytes read from a driver per poll: frames past the admission limits stay
in its socket rather than in the head's buffer."""

comptime LOOKAHEAD = 64
"""How far into its queue a free worker looks for a task to take."""
comptime MAX_SLOTS = 4096
"""The most slots a worker's hello may claim."""


struct Head(Movable):
    var _listener: Listener
    var _registry_hash: UInt64
    var _pipeline: Int
    var _exit_when_idle: Bool
    var _local_workers: Int
    """In local mode, how many workers the runtime forked; 0 otherwise."""
    var _workers_lost: Int
    """Workers that said hello and then went away. In local mode, once all
    `_local_workers` have, nothing can replace them, and queued tasks fail.
    Counting them, rather than looking for a live one, keeps a worker that's
    slow to say hello from being taken for a lost one."""
    var _conns: List[Conn]
    var _roles: List[UInt8]
    var _inflight: List[List[UInt64]]
    """For a worker, the objects it is computing, oldest first."""
    var _slots: List[Int]
    """For a worker, the tasks it runs at once (`DISTA_WORKER_SLOTS`, from
    its hello; 1 for a worker from before slots). It's sent its slots plus
    `pipeline - 1` tasks: with one slot, `pipeline`, as before slots."""
    var _admit: List[Int]
    """For a worker, the slots it has room to fill now: its slots, unless it
    said fewer (`KIND_CAPACITY`, from a worker sized by `auto`)."""
    var _group: List[String]
    """For a worker, its group (`DISTA_GROUP`, from its hello); "" for none.
    """
    var _wkey: List[UInt64]
    """For a worker, the queue it takes tasks from (`queue_key`)."""
    var _groups: Dict[UInt64, Dict[UInt64, String]]
    """Each driver's groups frame, by number: task ID to group name. A
    driver without one has every task in no group."""
    var _key_group: Dict[UInt64, String]
    """For each queue, the group its tasks are in."""
    var _local_groups: Dict[String, Int]
    """In local mode, how many workers the runtime forked in each group, ""
    included; empty otherwise."""
    var _lost_in: Dict[String, Int]
    """In local mode, how many workers of each group have gone away."""
    var _driver_conn: Dict[UInt64, Int]
    var _next_driver: UInt64
    """The next driver number to try. It starts at a random place, so a head
    that restarts doesn't hand a new driver the number of a driver of the
    head before it, whose results workers may still hold."""
    var _epoch: UInt64
    """This head's random epoch, sent in each welcome. A driver resuming
    carries the epoch of the head that numbered it, so a head can tell a
    driver it numbered from another one with the same number."""
    var _fresh: Dict[UInt64, Bool]
    """Drivers this head numbered, rather than took back resuming: none of
    a previous head's results are theirs."""
    var _orphan_owners: Dict[UInt64, UInt64]
    """Drivers whose results rejoining workers reported as orphans, to when
    the last such report came: freed if the driver hasn't come back
    `DISTA_ORPHAN_SECONDS` later."""
    var _orphan_grace: UInt64
    """`DISTA_ORPHAN_SECONDS`, in nanoseconds (default 120 s: twice the 60 s
    a driver keeps trying to reach a restarted head)."""
    var _drivers_seen: Bool
    var _queues: Dict[UInt64, _Queue]
    """Tasks ready to run, by the registry hash of the program that
    submitted them: only a worker built from the same program runs them."""
    var _hashes: List[UInt64]
    """For each connection, the registry hash its hello carried."""
    var _driver_hash: Dict[UInt64, UInt64]
    """Each driver's registry hash, by number."""
    var _prefer: Dict[UInt64, String]
    """Preferences (`KIND_PREFER`) whose task frame hasn't been read yet, by
    object ID: the task takes its own when it arrives."""
    var _worker_at: Dict[String, Int]
    """Each connected worker's connection, by its object server's `ip:port`:
    what a preference for a worker names."""
    var _stopped: Bool
    var _many: Dict[UInt64, Int]
    """A running `TaskMany`'s first result, and how many it has: its worker
    going away fails them all."""
    var _streams: Dict[UInt64, Int]
    """Each `TaskStream` submitted and not ended, by its own ID, with how
    many of its items have been answered: a stream with any can't run again.
    """
    var _stream_at: Dict[UInt64, Int]
    """Each running `TaskStream`, by its own ID, with the worker running it:
    where its credits and its stop go."""
    var _waiting: Dict[UInt64, _Task]
    """Tasks waiting for their inputs, by object, oldest first."""
    var _waiters: Dict[UInt64, List[UInt64]]
    """For an input that hasn't settled, the waiting tasks that take it, once
    per time each takes it."""
    var _unsettled: Dict[UInt64, Int]
    """For a waiting task, how many of its inputs haven't settled."""
    var _recheck: List[UInt64]
    """Waiting tasks whose inputs have all settled, or one failed, since the
    loop last looked: the only ones `_release_waiting` looks at."""
    var _results: Dict[UInt64, List[UInt8]]
    var _errors: Dict[UInt64, String]
    var _worker_addr: List[List[UInt8]]
    """For a worker, its object server's address, as frames carry it."""
    var _node: List[String]
    """For a worker, its node, learned from the results it stores; "" until
    it stores one."""
    var _location: Dict[UInt64, Int]
    """Results that stayed on a worker: object ID to that worker's connection.
    """
    var _where: Dict[UInt64, List[UInt8]]
    """Those results' encoded locations, as the worker reported them."""
    var _held_on: List[Int]
    """For a worker, the bytes of the results `_location` places on it."""
    var _free_slots: List[Int]
    """Connections dropped, whose slots the next connections take: a
    long-lived head polled every second doesn't scan every connection it
    ever had."""
    var _book: List[List[UInt8]]
    """Every worker's address since the head started, as frames carry it:
    what a span names its worker by, since a slot outlives its worker."""
    var _book_of: List[Int]
    """For a worker, its entry in `_book`; -1 for any other connection."""
    var _refs: Dict[UInt64, Int]
    """Every live object's reference count."""
    var _held: Dict[UInt64, Bool]
    """Objects whose driver hasn't released them; each counts once in `_refs`.
    Changed only through `_mark_held` and `_unhold`, which keep `_held_by`.
    """
    var _held_by: Dict[UInt64, Int]
    """How many objects each driver holds, by number: what `dista status`
    shows, since a driver that never releases grows the head."""
    var _warn_held: Int
    """`DISTA_WARN_HELD`: the head logs a driver holding this many objects,
    and again at each doubling; 0, never."""
    var _warned_at: Dict[UInt64, Int]
    """For each driver it has warned about, the count that warns next."""
    var _deps_of: Dict[UInt64, List[UInt64]]
    """A waiting task's inputs, each holding a reference until it settles."""
    var _dead: Dict[UInt64, Bool]
    """Objects freed before their task settled: dropped when it does."""
    var _orphans: Dict[UInt64, Bool]
    """Results a rejoining worker reported that no driver has claimed yet."""
    var _resumed: Dict[UInt64, Bool]
    """Drivers that have finished resuming with this head."""
    var _resuming: Dict[UInt64, Bool]
    """Drivers that came back with their old number and haven't finished
    resuming: the actors they create again are restored, not built."""
    var _running: Dict[UInt64, _Task]
    """Every task sent to a worker and not settled, kept to send again if
    the worker goes away."""
    var _tries: Dict[UInt64, Int]
    """How many times each of those has been sent."""
    var _task_timeout: UInt64
    """`DISTA_TASK_TIMEOUT`, in nanoseconds: how long a task may run once
    sent to a worker before it fails; 0, for ever."""
    var _due: Dict[UInt64, UInt64]
    """With a task timeout: when each running task fails, by `wall_ns`."""
    var _max_retries: Int
    """How many times a task whose worker went away runs again:
    `DISTA_TASK_RETRIES`, default 3."""
    var _spans: Dict[UInt64, _Span]
    """Tasks in progress, by object."""
    var _finished: Dict[UInt64, List[_Span]]
    """Settled tasks' spans, by driver, until the driver asks for them."""
    var _departed: List[UInt64]
    """Drivers that left, oldest first, whose spans are kept for observers:
    at most `MAX_SPANS` of them in all."""
    var _actors: Dict[UInt64, _Actor]
    """Live actors, by ID."""
    var _unplaced: List[UInt64]
    """Actors waiting for a worker, oldest first."""
    var _hosting: List[UInt64]
    """For a worker, the actor it hosts, or 0."""
    var _clients: Dict[Int, Bool]
    """Driver connections that are workers' clients (`ROLE_CLIENT`): they
    don't keep a local-mode head alive."""
    var _metrics: Optional[Listener]
    """Where `/metrics` is served, with `DISTA_METRICS_PORT` set."""
    var _submitted: Int
    var _finished_ok: Int
    var _finished_err: Int
    var _durations: Histogram
    """Tasks' and calls' run times on their workers."""
    var _restarts: Int
    var _retried: Int
    """Tasks sent again because their worker went away."""
    var _timed_out: Int
    """Tasks failed for running past `DISTA_TASK_TIMEOUT`."""
    var _checkpoints: Int
    var _checkpoint_failures: Int
    var _draining: List[UInt8]
    """For each connection: `_DRAIN_NO`, `_DRAIN_YES` while a worker drains,
    or `_DRAIN_LET_GO` once it's been told it may leave."""
    var _n_draining: Int
    var _busy_at: List[UInt64]
    """For a worker, when it last had a task in flight, an actor, or a task
    queued that it could take: how long it's been idle, for autoscaling."""
    var _moving: Dict[UInt64, Int]
    """Results being adopted from draining workers, to the adopting worker.
    """
    var _stuck: Dict[UInt64, Bool]
    """Results no worker could adopt: they go with their worker."""
    var _holdouts: Dict[UInt64, Int]
    """Tasks sent, before a worker started draining, where to fetch inputs
    from it, to that worker: it stays until they settle, since they may not
    have fetched yet."""
    var _moved: Int
    var _actors_moved: Int
    var _max_queued: Int
    """`DISTA_MAX_QUEUED`: past this many tasks queued or waiting, drivers
    aren't read; 0, no limit."""
    var _max_queued_bytes: Int
    """`DISTA_MAX_QUEUED_BYTES`, the same for their arguments' bytes."""
    var _queued_bytes: Int
    """Bytes of the arguments of the tasks in `_queues`."""
    var _waiting_bytes: Int
    """And of those in `_waiting`."""
    var _paused: Bool
    var _max_driver_buffer: Int
    """`DISTA_MAX_DRIVER_BUFFER`: past this many bytes waiting for a driver,
    its tasks wait; 0, no limit."""
    var _pauses: Int
    """Times the head stopped reading drivers, for the metrics."""
    var _cancelled: Dict[UInt64, Bool]
    """Objects a driver cancelled while their task was queued, or that wasn't
    a task: a queued one is dropped when it reaches the front of its queue.
    """

    def __init__(
        out self,
        var listener: Listener,
        registry_hash: UInt64,
        pipeline: Int,
        exit_when_idle: Bool,
        local_workers: Int = 0,
        var local_groups: Dict[String, Int] = Dict[String, Int](),
    ):
        """A head serving `listener`.

        Args:
            listener: Where drivers and workers connect.
            registry_hash: What every peer's hello must carry.
            pipeline: Tasks in flight per worker.
            exit_when_idle: Return once the last driver leaves (local mode).
            local_workers: In local mode, how many workers were forked.
            local_groups: In local mode, how many of those are in each
                group; the rest are in none.
        """
        self._listener = listener^
        self._registry_hash = registry_hash
        self._pipeline = pipeline
        self._exit_when_idle = exit_when_idle
        self._local_workers = local_workers
        self._workers_lost = 0
        self._conns = List[Conn]()
        self._roles = List[UInt8]()
        self._inflight = List[List[UInt64]]()
        self._slots = List[Int]()
        self._admit = List[Int]()
        self._group = List[String]()
        self._wkey = List[UInt64]()
        self._groups = Dict[UInt64, Dict[UInt64, String]]()
        self._key_group = Dict[UInt64, String]()
        self._lost_in = Dict[String, Int]()
        if local_workers > 0:
            var grouped = 0
            for entry in local_groups.items():
                grouped += entry.value
            local_groups[""] = local_workers - grouped
        self._local_groups = local_groups^
        self._driver_conn = Dict[UInt64, Int]()
        self._epoch = head_epoch()
        self._next_driver = (self._epoch >> 7) % (MAX_DRIVER - 1) + 1
        self._fresh = Dict[UInt64, Bool]()
        self._orphan_owners = Dict[UInt64, UInt64]()
        self._orphan_grace = (
            UInt64(_env_int("DISTA_ORPHAN_SECONDS", 120)) * 1_000_000_000
        )
        self._drivers_seen = False
        self._queues = Dict[UInt64, _Queue]()
        self._hashes = List[UInt64]()
        self._driver_hash = Dict[UInt64, UInt64]()
        self._prefer = Dict[UInt64, String]()
        self._worker_at = Dict[String, Int]()
        self._stopped = False
        self._many = Dict[UInt64, Int]()
        self._streams = Dict[UInt64, Int]()
        self._stream_at = Dict[UInt64, Int]()
        self._running = Dict[UInt64, _Task]()
        self._tries = Dict[UInt64, Int]()
        self._task_timeout = 0
        try:
            var secs = Float64(getenv("DISTA_TASK_TIMEOUT", "0"))
            if secs > 0:
                self._task_timeout = UInt64(secs * 1e9)
        except:
            pass
        self._due = Dict[UInt64, UInt64]()
        self._max_retries = 3
        try:
            self._max_retries = Int(getenv("DISTA_TASK_RETRIES", "3"))
        except:
            pass
        self._waiting = Dict[UInt64, _Task]()
        self._waiters = Dict[UInt64, List[UInt64]]()
        self._unsettled = Dict[UInt64, Int]()
        self._recheck = List[UInt64]()
        self._results = Dict[UInt64, List[UInt8]]()
        self._errors = Dict[UInt64, String]()
        self._worker_addr = List[List[UInt8]]()
        self._node = List[String]()
        self._location = Dict[UInt64, Int]()
        self._where = Dict[UInt64, List[UInt8]]()
        self._held_on = List[Int]()
        self._free_slots = List[Int]()
        self._book = List[List[UInt8]]()
        self._book_of = List[Int]()
        self._refs = Dict[UInt64, Int]()
        self._held = Dict[UInt64, Bool]()
        self._held_by = Dict[UInt64, Int]()
        self._warn_held = _env_int("DISTA_WARN_HELD", 100_000)
        self._warned_at = Dict[UInt64, Int]()
        self._deps_of = Dict[UInt64, List[UInt64]]()
        self._dead = Dict[UInt64, Bool]()
        self._orphans = Dict[UInt64, Bool]()
        self._resumed = Dict[UInt64, Bool]()
        self._resuming = Dict[UInt64, Bool]()
        self._spans = Dict[UInt64, _Span]()
        self._finished = Dict[UInt64, List[_Span]]()
        self._departed = List[UInt64]()
        self._actors = Dict[UInt64, _Actor]()
        self._unplaced = List[UInt64]()
        self._hosting = List[UInt64]()
        self._clients = Dict[Int, Bool]()
        self._metrics = None
        try:
            self._metrics = metrics_listener()
        except e:
            print("dista head: no metrics:", e)
        self._submitted = 0
        self._finished_ok = 0
        self._finished_err = 0
        self._retried = 0
        self._timed_out = 0
        self._durations = Histogram()
        self._restarts = 0
        self._checkpoints = 0
        self._checkpoint_failures = 0
        self._draining = List[UInt8]()
        self._n_draining = 0
        self._busy_at = List[UInt64]()
        self._moving = Dict[UInt64, Int]()
        self._stuck = Dict[UInt64, Bool]()
        self._holdouts = Dict[UInt64, Int]()
        self._moved = 0
        self._actors_moved = 0
        self._max_queued = _env_int("DISTA_MAX_QUEUED", 100_000)
        self._max_queued_bytes = _env_int("DISTA_MAX_QUEUED_BYTES", 1 << 30)
        self._queued_bytes = 0
        self._waiting_bytes = 0
        self._paused = False
        self._max_driver_buffer = _env_int("DISTA_MAX_DRIVER_BUFFER", 1 << 28)
        self._pauses = 0
        self._cancelled = Dict[UInt64, Bool]()

    def run(mut self) raises:
        """Serves until the last driver leaves, in local mode; else forever."""
        while True:
            self._expire_orphans()
            self._expire_tasks()
            self._release_waiting()
            self._dispatch()
            self._note_busy()
            if self._n_draining > 0:
                self._drain()
            if self._exit_when_idle and self._drivers_seen:
                if len(self._driver_conn) == len(self._clients):
                    self._shutdown()
                    return
            if self._stopped:
                self._shutdown()
                return
            self._admit_buffered()
            var paused = self._full()
            if paused and not self._paused:
                self._pauses += 1
            self._paused = paused
            var fds: List[c_int] = [self._listener.fd]
            var events: List[Int16] = [POLLIN]
            var which: List[Int] = [-1]
            if self._metrics:
                fds.append(self._metrics.value().fd)
                events.append(POLLIN)
                which.append(-2)
            for i in range(len(self._conns)):
                if self._roles[i] == _ROLE_GONE:
                    continue
                fds.append(self._conns[i].fd())
                var ev = POLLIN
                if paused and self._held_back(i):
                    ev = 0  # a hang-up still shows, as POLLHUP
                if self._conns[i].wants_write():
                    ev |= POLLOUT
                events.append(ev)
                which.append(i)
            # While orphans wait for their drivers, or tasks run against a
            # deadline, wake to expire them.
            var tick = len(self._orphan_owners) > 0 or len(self._due) > 0
            var revents = poll(fds, events, 1000 if tick else -1)
            if revents[0] & POLLIN:
                self._accept()
            for k in range(1, len(fds)):
                var i = which[k]
                if i == -2:
                    if revents[k] & POLLIN:
                        answer_scrape(self._metrics.value(), self._page())
                    continue
                if revents[k] == 0 or self._roles[i] == _ROLE_GONE:
                    continue
                try:
                    if revents[k] & POLLOUT:
                        self._conns[i].flush()
                    if revents[k] & (POLLIN | POLLERR | POLLHUP):
                        # A driver's frames are read a little at a time, so
                        # those past the limits wait in its socket, not here.
                        self._conns[i].read_available(
                            limit=DRIVER_READ if self._held_back(i) else 0
                        )
                        while not (self._held_back(i) and self._full()):
                            var f = self._conns[i].next_frame()
                            if not f:
                                break
                            self._handle(i, f.take())
                            if self._roles[i] == _ROLE_GONE:
                                break
                    if self._conns[i].closed:
                        self._drop(i)
                except e:
                    print("dista head: dropping connection:", e)
                    self._drop(i)

    def _page(self) -> String:
        """The head's `/metrics` page."""
        var workers = 0
        var slots = 0
        var admitted = 0
        for i in range(len(self._roles)):
            if self._roles[i] == ROLE_WORKER:
                workers += 1
                slots += self._slots[i]
                admitted += self._admit[i]
        var held = 0
        for entry in self._results.items():
            held += len(entry.value)
        var out = String()
        write_metric(
            out,
            "counter",
            "dista_tasks_submitted_total",
            "Tasks, actor calls and actors submitted to the head.",
            self._submitted,
        )
        write_outcomes(
            out,
            "dista_tasks_finished_total",
            "Tasks, actor calls and actors settled, by outcome.",
            self._finished_ok,
            self._finished_err,
        )
        write_metric(
            out,
            "counter",
            "dista_tasks_retried_total",
            "Tasks sent again because their worker went away.",
            self._retried,
        )
        write_metric(
            out,
            "counter",
            "dista_tasks_timed_out_total",
            "Tasks failed for running longer than DISTA_TASK_TIMEOUT.",
            self._timed_out,
        )
        self._durations.write(
            out,
            "dista_task_duration_seconds",
            "How long tasks and actor calls ran on their workers.",
        )
        write_metric(
            out,
            "gauge",
            "dista_queue_depth",
            "Tasks waiting for a worker or for their inputs.",
            self._queued() + len(self._waiting),
        )
        write_metric(
            out,
            "gauge",
            "dista_queued_bytes",
            "Bytes of the arguments of tasks waiting for a worker or inputs.",
            self._queued_bytes + self._waiting_bytes,
        )
        write_metric(
            out,
            "gauge",
            "dista_admission_paused",
            (
                "1 while the queue is full and drivers aren't read"
                " (DISTA_MAX_QUEUED, DISTA_MAX_QUEUED_BYTES)."
            ),
            1 if self._paused else 0,
        )
        var behind = 0
        if self._max_driver_buffer > 0:
            for entry in self._driver_conn.items():
                if (
                    entry.value not in self._clients
                    and self._conns[entry.value].unsent()
                    > self._max_driver_buffer
                ):
                    behind += 1
        write_metric(
            out,
            "gauge",
            "dista_drivers_behind",
            (
                "Drivers with more than DISTA_MAX_DRIVER_BUFFER bytes waiting"
                " for them, whose tasks wait."
            ),
            behind,
        )
        write_metric(
            out,
            "counter",
            "dista_admission_pauses_total",
            "Times a full queue stopped the head reading drivers.",
            self._pauses,
        )
        write_metric(
            out,
            "gauge",
            "dista_objects",
            "Objects the head counts references to.",
            len(self._refs),
        )
        var most = 0
        for entry in self._held_by.items():
            most = max(most, entry.value)
        write_metric(
            out,
            "gauge",
            "dista_driver_held_objects_max",
            (
                "The most objects one driver holds: results it hasn't"
                " released, kept at the head and on the workers."
            ),
            most,
        )
        write_metric(
            out,
            "gauge",
            "dista_head_result_bytes",
            "Bytes of small results the head holds.",
            held,
        )
        write_metric(
            out,
            "gauge",
            "dista_stored_results",
            "Results that stayed on the workers that made them.",
            len(self._location),
        )
        write_metric(
            out, "gauge", "dista_workers", "Workers connected.", workers
        )
        write_metric(
            out,
            "gauge",
            "dista_slots",
            "Task slots across the connected workers (DISTA_WORKER_SLOTS).",
            slots,
        )
        write_metric(
            out,
            "gauge",
            "dista_slots_admitted",
            (
                "Of those, the slots workers have memory to fill now"
                " (DISTA_WORKER_SLOTS=auto)."
            ),
            admitted,
        )
        write_metric(
            out,
            "gauge",
            "dista_workers_draining",
            (
                "Workers draining, after SIGTERM or `dista drain`, that haven't"
                " left."
            ),
            self._n_draining,
        )
        write_metric(
            out,
            "counter",
            "dista_results_moved_total",
            "Results moved off draining workers.",
            self._moved,
        )
        write_metric(
            out,
            "gauge",
            "dista_drivers",
            "Drivers connected, not counting tasks' clients.",
            len(self._driver_conn) - len(self._clients),
        )
        write_metric(
            out, "gauge", "dista_actors", "Live actors.", len(self._actors)
        )
        write_metric(
            out,
            "gauge",
            "dista_tasks_ready",
            "Tasks whose inputs are ready, waiting for a worker.",
            self._queued(),
        )
        write_metric(
            out,
            "gauge",
            "dista_tasks_waiting",
            "Tasks waiting for their inputs.",
            len(self._waiting),
        )
        write_metric(
            out,
            "gauge",
            "dista_tasks_running",
            "Tasks and actor calls sent to workers and not settled.",
            len(self._running),
        )
        write_metric(
            out,
            "gauge",
            "dista_workers_idle",
            "Workers with nothing to do that aren't draining.",
            self._idle_workers(),
        )
        write_metric(
            out,
            "gauge",
            "dista_actors_waiting",
            "Actors waiting for a worker of their own.",
            len(self._unplaced),
        )
        # The same per group, under their own names, so a sum over the
        # unlabelled totals above doesn't count anything twice.
        var names = List[String]()
        var per = List[List[Int]]()
        for _ in range(6):
            per.append(List[Int]())
        for g in self._group_rows():
            names.append(g.name)
            per[0].append(g.workers)
            per[1].append(g.slots)
            per[2].append(g.ready)
            per[3].append(g.waiting)
            per[4].append(g.running)
            per[5].append(g.actors)
        var gauges: List[String] = [
            "workers",
            "slots",
            "tasks_ready",
            "tasks_waiting",
            "tasks_running",
            "actors_waiting",
        ]
        var helps: List[String] = [
            "Workers connected, by group.",
            "Their slots, by group.",
            "Tasks ready and waiting for a worker of their group.",
            "Tasks of the group waiting for their inputs.",
            "Tasks and actor calls in flight on the group's workers.",
            "Actors of the group waiting for a worker.",
        ]
        for k in range(6):
            write_by_group(
                out, String("dista_group_", gauges[k]), helps[k], names, per[k]
            )
        write_metric(
            out,
            "counter",
            "dista_actors_moved_total",
            "Actors moved off draining workers, from a checkpoint.",
            self._actors_moved,
        )
        write_metric(
            out,
            "counter",
            "dista_actor_restarts_total",
            "Actors restarted on another worker after theirs went away.",
            self._restarts,
        )
        write_outcomes(
            out,
            "dista_checkpoints_total",
            "Actor checkpoints the workers reported, by outcome.",
            self._checkpoints,
            self._checkpoint_failures,
        )
        return out^

    def _observe(mut self, i: Int, var f: Frame) raises:
        """A frame from an observer: status, timeline, drain or stop."""
        if f.kind == KIND_STATUS:
            # Object ID 1 asks for JSON; an older observer sends 0.
            var text = (
                self._status_json() if f.object_id == 1 else self._status()
            )
            self._conns[i].send(KIND_STATUS, 0, 0, text.as_bytes())
        elif f.kind == KIND_DRAIN:
            var why = self._drain_by_name(message(f.payload))
            self._conns[i].send(KIND_DRAIN, 0, 0, why.as_bytes())
        elif f.kind == KIND_TIMELINE:
            self._send_timeline(i)
        elif f.kind == KIND_STOP:
            print("dista head: stopping, as an observer asked")
            for j in range(len(self._conns)):
                if self._roles[j] == ROLE_WORKER:
                    try:
                        self._conns[j].send(KIND_STOP, 0, 0, List[UInt8]())
                        self._conns[j].flush()
                    except:
                        pass
            self._conns[i].send(KIND_STOP, 0, 0, List[UInt8]())
            self._conns[i].flush()
            self._stopped = True
        else:
            raise Error("observer sent frame kind ", Int(f.kind))

    def _addr(self, i: Int) -> String:
        """Worker `i`'s object server, as `ip:port`."""
        try:
            var pos = 0
            var a = decode_addr(self._worker_addr[i], pos)
            return addr_key(a[0], a[1])
        except:
            return String("?")

    def _status(self) -> String:
        """The head's state, for `dista status`."""
        var out = String()
        var workers = 0
        for i in range(len(self._roles)):
            if self._roles[i] == ROLE_WORKER:
                workers += 1
        out += String(
            "head: ",
            workers,
            " workers, ",
            len(self._driver_conn) - len(self._clients),
            " drivers, ",
            len(self._actors),
            " actors; ",
            self._queued() + len(self._waiting),
            " tasks waiting, ",
            len(self._refs),
            " objects; ",
            self._finished_ok,
            " tasks done, ",
            self._finished_err,
            " failed\n",
        )
        if self._registry_hash != 0:
            out += String("registry ", hex(self._registry_hash), "\n")
        # A line per group once any has a name, those with no workers too.
        var rows = self._group_rows()
        var named = False
        for g in rows:
            named = named or g.name != ""
        if named:
            out += "groups:\n"
            for g in rows:
                out += String(
                    "  ",
                    g.name if g.name != "" else "(none)",
                    "  workers ",
                    g.workers,
                    "  slots ",
                    g.slots,
                    "  ready ",
                    g.ready,
                    "  waiting ",
                    g.waiting,
                    "  running ",
                    g.running,
                )
                if g.actors > 0:
                    out += String("  actors waiting ", g.actors)
                out += "\n"
        out += "workers:\n"
        for i in range(len(self._roles)):
            if self._roles[i] != ROLE_WORKER:
                continue
            out += String(
                "  ",
                self._addr(i),
                "  registry ",
                hex(self._hashes[i]),
                "  running ",
                len(self._inflight[i]),
            )
            if self._slots[i] != 1:
                out += String("  slots ", self._slots[i])
            if self._group[i] != "":
                out += String("  group ", self._group[i])
            if self._hosting[i] != 0:
                out += String("  actor ", self._hosting[i])
            if self._draining[i] != _DRAIN_NO:
                out += "  draining"
            out += "\n"
        out += "drivers:\n"
        for entry in self._driver_conn.items():
            out += String(
                "  ",
                entry.key,
                "  registry ",
                hex(self._driver_hash.get(entry.key, 0)),
            )
            out += String("  holds ", self._held_by.get(entry.key, 0))
            if entry.value in self._clients:
                out += "  (a task's client)"
            out += "\n"
        out += "actors:\n"
        for entry in self._actors.items():
            ref act = entry.value
            out += String("  ", entry.key, "  ")
            if act.failed:
                out += String("failed: ", act.failed)
            elif act.worker >= 0:
                out += String("on ", self._addr(act.worker))
            else:
                out += "waiting for a worker"
            out += String("  calls ", act.calls)
            if act.saved >= 0:
                out += String("  checkpoint after ", act.saved)
            if act.restarts > 0:
                out += String("  restarts ", act.restarts)
            out += "\n"
        return out^

    def _start_drain(mut self, i: Int):
        """Worker `i` drains: no new work, and what it holds moves. Its own
        SIGTERM or an observer's `dista drain` starts it."""
        if self._draining[i] != _DRAIN_NO:
            return
        print("dista head: worker", self._addr(i), "is draining")
        self._draining[i] = _DRAIN_YES
        self._n_draining += 1
        for entry in self._running.items():
            if entry.value.kind != KIND_TASK_INPUTS:
                continue
            for d in entry.value.deps:
                if self._location.get(d, -1) == i:
                    self._holdouts[entry.key] = i
                    break
        if self._hosting[i] != 0:
            self._move_actor(self._hosting[i])

    def _drain_by_name(mut self, addr: String) -> String:
        """`dista drain <addr>`: starts draining the worker whose object
        server is at `addr`, as a SIGTERM would; "" if it did, else why not.
        """
        var found = -1
        for i in range(len(self._roles)):
            if self._roles[i] == ROLE_WORKER and self._addr(i) == addr:
                found = i
        if found < 0:
            return String("no worker at ", addr)
        if self._draining[found] != _DRAIN_NO:
            return ""
        # The last worker of its group, with tasks of that group to run. An
        # actor doesn't hold it: it moves, or waits for a worker of its
        # group to join, restored from the checkpoint it moved from.
        var g = self._group[found].copy()
        var others = 0
        var grouped = False
        for i in range(len(self._roles)):
            if self._roles[i] != ROLE_WORKER or i == found:
                continue
            grouped = grouped or self._group[i] != ""
            if self._draining[i] == _DRAIN_NO and self._group[i] == g:
                others += 1
        var work = 0
        for entry in self._queues.items():
            if self._key_group.get(entry.key, String()) == g:
                work += len(entry.value)
        for entry in self._waiting.items():
            if self._group_of(entry.value) == g:
                work += 1
        for entry in self._running.items():
            if self._group_of(entry.value) == g:
                work += 1
        if others == 0 and work > 0:
            var which = String("the last worker")
            if g != "":
                which = String("the last worker of group ", g)
            elif grouped:
                which = String("the last worker without a group")
            return String(
                "not draining ",
                addr,
                ": it's ",
                which,
                " and ",
                work,
                " tasks are queued or running",
            )
        self._start_drain(found)
        try:
            self._conns[found].send(KIND_DRAIN, 0, 0, List[UInt8]())
        except e:
            print("dista head: lost worker:", e)
            self._drop(found)
        return ""

    def _wanted(self, i: Int) -> Bool:
        """Whether worker `i` has a task in flight, an actor, or a task
        queued that it could take."""
        if len(self._inflight[i]) > 0 or self._hosting[i] != 0:
            return True
        try:
            if self._wkey[i] in self._queues:
                return len(self._queues[self._wkey[i]]) > 0
        except:
            pass
        return False

    def _note_busy(mut self):
        var now = wall_ns()
        for i in range(len(self._roles)):
            if self._roles[i] == ROLE_WORKER and self._wanted(i):
                self._busy_at[i] = now

    def _idle_seconds(self, i: Int, now: UInt64) -> Float64:
        """How long worker `i` has had nothing to do; 0 while it has."""
        if self._wanted(i) or now <= self._busy_at[i]:
            return 0
        return Float64(now - self._busy_at[i]) / 1e9

    def _held_bytes(self, i: Int) -> Int:
        """Bytes of the results that stayed on worker `i`."""
        return self._held_on[i]

    def _put_location(mut self, obj: UInt64, i: Int, loc: Span[UInt8, _]):
        """Records that `obj`'s result is on worker `i`, at `loc`; it moves
        there if it was elsewhere."""
        _ = self._pop_location(obj)
        self._location[obj] = i
        self._where[obj] = List[UInt8](loc)
        try:
            var pos = 0
            self._held_on[i] += Location.decode(loc, pos).size
        except:
            pass
        self._settled(obj)

    def _pop_location(mut self, obj: UInt64) -> Int:
        """Forgets where `obj`'s result is; the worker it was on, or -1."""
        var i = self._location.pop(obj, -1)
        var loc = self._where.pop(obj, List[UInt8]())
        if i >= 0:
            try:
                var pos = 0
                self._held_on[i] -= Location.decode(loc, pos).size
            except:
                pass
        return i

    def _group_rows(self) -> List[_GroupRow]:
        """Each group's demand, by name ("" first): every group with a
        worker, a task or an actor waiting, the one with no name included.
        A task's running count is its worker's group's."""
        var rows = List[_GroupRow]()

        def at(mut rows: List[_GroupRow], name: String) -> Int:
            for k in range(len(rows)):
                if rows[k].name == name:
                    return k
            rows.append(_GroupRow(name.copy(), 0, 0, 0, 0, 0, 0))
            return len(rows) - 1

        for i in range(len(self._roles)):
            if self._roles[i] == ROLE_WORKER:
                var k = at(rows, self._group[i])
                rows[k].workers += 1
                rows[k].slots += self._slots[i]
                rows[k].running += len(self._inflight[i])
        for entry in self._queues.items():
            if len(entry.value) > 0:
                var g = self._key_group.get(entry.key, String())
                rows[at(rows, g)].ready += len(entry.value)
        for entry in self._waiting.items():
            rows[at(rows, self._group_of(entry.value))].waiting += 1
        for a in self._unplaced:
            if a in self._actors:
                try:
                    rows[at(rows, self._actors[a].group)].actors += 1
                except:
                    pass
        for i in range(1, len(rows)):
            var j = i
            while j > 0 and rows[j - 1].name > rows[j].name:
                rows.swap_elements(j - 1, j)
                j -= 1
        return rows^

    def _idle_workers(self) -> Int:
        var now = wall_ns()
        var n = 0
        for i in range(len(self._roles)):
            if (
                self._roles[i] == ROLE_WORKER
                and self._draining[i] == _DRAIN_NO
                and self._idle_seconds(i, now) > 0
            ):
                n += 1
        return n

    def _status_json(self) -> String:
        """The head's demand and workers, for `dista status --json` and an
        autoscaler: one object, on one line."""
        var now = wall_ns()
        var out = String(
            '{"tasks_ready":',
            self._queued(),
            ',"tasks_waiting":',
            len(self._waiting),
            ',"tasks_running":',
            len(self._running),
            ',"actors_waiting":',
            len(self._unplaced),
            ',"tasks_done":',
            self._finished_ok,
            ',"tasks_failed":',
            self._finished_err,
            ',"drivers":',
            len(self._driver_conn) - len(self._clients),
            ',"pipeline":',
            self._pipeline,
            ',"checkpoints":',
            "true" if getenv("DISTA_CHECKPOINT_URI") else "false",
            ',"driver_objects":[',
        )
        # What each driver holds: one that never releases grows the head.
        var sep = ""
        for entry in self._driver_conn.items():
            out += String(
                sep,
                '{"driver":',
                entry.key,
                ',"held":',
                self._held_by.get(entry.key, 0),
                ',"client":',
                "true" if entry.value in self._clients else "false",
                "}",
            )
            sep = ","
        out += '],"workers":['
        var first = True
        for i in range(len(self._roles)):
            if self._roles[i] != ROLE_WORKER:
                continue
            out += String(
                "" if first else ",",
                '{"address":"',
                self._addr(i),
                '","node":"',
                self._node[i].replace('"', ""),
                '","registry":"',
                hex(self._hashes[i]),
                '","running":',
                len(self._inflight[i]),
                ',"slots":',
                self._slots[i],
                ',"group":"',
                self._group[i],
                '"',
                ',"idle_seconds":',
                self._idle_seconds(i, now),
                ',"held_bytes":',
                self._held_bytes(i),
                ',"actor":',
                self._hosting[i],
                ',"draining":',
                "true" if self._draining[i] != _DRAIN_NO else "false",
                "}",
            )
            first = False
        # Per group, the same counts: an autoscaler sizes each group alone.
        out += '],"groups":['
        sep = ""
        for g in self._group_rows():
            out += String(
                sep,
                '{"group":"',
                g.name,
                '","workers":',
                g.workers,
                ',"slots":',
                g.slots,
                ',"tasks_ready":',
                g.ready,
                ',"tasks_waiting":',
                g.waiting,
                ',"tasks_running":',
                g.running,
                ',"actors_waiting":',
                g.actors,
                "}",
            )
            sep = ","
        out += "]}\n"
        return out^

    def _accept(mut self) raises:
        var c = Conn(self._listener.accept())
        c.require_token(cluster_token())
        _ = self._add_conn(c^)

    def _add_conn(mut self, var conn: Conn) -> Int:
        """A new connection, with an entry in every per-connection list; its
        index, a dropped connection's if there is one. The fuzzer adds its
        connections here too."""
        if len(self._free_slots) > 0:
            var i = self._free_slots.pop()
            self._conns[i] = conn^
            self._roles[i] = _ROLE_NONE
            self._inflight[i] = List[UInt64]()
            self._slots[i] = 1
            self._admit[i] = 1
            self._group[i] = String()
            self._wkey[i] = 0
            self._worker_addr[i] = List[UInt8]()
            self._node[i] = String()
            self._hosting[i] = 0
            self._hashes[i] = 0
            self._draining[i] = _DRAIN_NO
            self._busy_at[i] = wall_ns()
            self._held_on[i] = 0
            self._book_of[i] = -1
            return i
        self._conns.append(conn^)
        self._held_on.append(0)
        self._book_of.append(-1)
        self._roles.append(_ROLE_NONE)
        self._inflight.append(List[UInt64]())
        self._slots.append(1)
        self._admit.append(1)
        self._group.append(String())
        self._wkey.append(0)
        self._worker_addr.append(List[UInt8]())
        self._node.append(String())
        self._hosting.append(0)
        self._hashes.append(0)
        self._draining.append(_DRAIN_NO)
        self._busy_at.append(wall_ns())
        return len(self._conns) - 1

    def _handle(mut self, i: Int, var f: Frame) raises:
        var role = self._roles[i]
        if role == _ROLE_NONE:
            self._hello(i, f^)
        elif role == ROLE_OBSERVER:
            self._observe(i, f^)
        elif role == ROLE_DRIVER:
            if f.kind == KIND_PREFER:
                if len(f.payload) > MAX_PREFER:
                    raise Error("a task's preference is too long")
                self._prefer[f.object_id] = String(
                    from_utf8_lossy=Span(f.payload)
                )
            elif f.kind == KIND_TASK:
                var obj = f.object_id
                var task = f.task_id
                var prefer = self._prefer.pop(obj, String())
                if self._known(obj):
                    return
                self._hold(obj)
                if self._adopt(obj):
                    return
                self._open_span(obj, task)
                self._enqueue(
                    _Task(obj, task, f^.take_payload(), prefer=prefer^)
                )
                self._stamp_queued(obj)
            elif f.kind == KIND_TASK_AFTER:
                var prefer = self._prefer.pop(f.object_id, String())
                if len(f.payload) < 9:
                    raise Error("truncated task-after")
                var flags = f.payload[0]
                var gather = (flags & GATHER) != 0
                var pos = 1
                var many = 0
                var keep = False
                if flags & MANY:
                    if len(f.payload) < 17:
                        raise Error("truncated task-after")
                    var word = get_scalar[DType.uint64](f.payload, pos)
                    try:
                        many, keep = parse_many(word)
                    except e:
                        raise Error("task-after with a ", e)
                    var last = f.object_id + UInt64(many - 1)
                    if owner_of(last) != owner_of(f.object_id):
                        raise Error("task-many results run past their IDs")
                var window = -1
                if flags & STREAM:
                    if flags & MANY or len(f.payload) < 17:
                        raise Error("bad task-after for a stream")
                    window = Int(get_scalar[DType.uint64](f.payload, pos))
                    if window < 0:
                        raise Error("task-after with a bad stream window")
                    var last = f.object_id + UInt64(ITEMS_PER_STREAM)
                    if last < f.object_id or owner_of(last) != owner_of(
                        f.object_id
                    ):
                        raise Error("task-stream items run past their IDs")
                var n = Int(get_scalar[DType.uint64](f.payload, pos))
                if n < 0 or n > (len(f.payload) - pos) // 8:
                    raise Error("task-after with a bad input count ", n)
                var deps = List[UInt64](capacity=n)
                for _ in range(n):
                    deps.append(get_scalar[DType.uint64](f.payload, pos))
                # A `TaskWith`'s value, kept to go before the inputs.
                var value = List[UInt8]()
                if flags & WITH_VALUE:
                    var size = Int(get_scalar[DType.uint64](f.payload, pos))
                    if size < 0 or size != len(f.payload) - pos:
                        raise Error("task-after with a bad value length")
                    value = List[UInt8](f.payload[pos:])
                if self._known(f.object_id):
                    return
                self._hold(f.object_id)
                # A `TaskMany`'s other results, held like its first.
                for k in range(1, many):
                    var part = f.object_id + UInt64(k)
                    if not self._known(part):
                        self._hold(part)
                if self._adopt(f.object_id):
                    # Its worker answers the first result last, so a worker
                    # that reported the first reported the others too.
                    for k in range(1, many):
                        _ = self._adopt(f.object_id + UInt64(k))
                    return
                if many > 0:
                    self._many[f.object_id] = many
                if window >= 0:
                    self._streams[f.object_id] = 0
                var missing = False
                for d in deps:
                    if d not in self._refs:
                        missing = True
                if missing:
                    self._fail_all(
                        f.object_id,
                        String("an input was released before this task ran"),
                    )
                    return
                for d in deps:
                    self._refs[d] = self._refs.get(d, 0) + 1
                self._deps_of[f.object_id] = deps.copy()
                self._open_span(f.object_id, f.task_id)
                self._waiting_bytes += len(value)
                self._wait_for(f.object_id, deps)
                self._waiting[f.object_id] = _Task(
                    f.object_id,
                    f.task_id,
                    value^,
                    deps=deps^,
                    gather=gather,
                    many=many,
                    window=window,
                    keep=keep,
                    prefer=prefer^,
                )
            elif f.kind == KIND_TASK_MANY:
                self._task_many(f^)
            elif f.kind == KIND_TASK_STREAM:
                self._task_stream(f^)
            elif f.kind == KIND_RESULT or f.kind == KIND_ERROR:
                # Resuming: a small result or error the driver kept.
                var obj = f.object_id
                if self._known(obj):
                    return
                self._hold(obj)
                var failed = f.kind == KIND_ERROR
                if f.kind == KIND_RESULT:
                    self._results[obj] = f^.take_payload()
                else:
                    self._errors[obj] = message(f.payload)
                self._settled(obj, failed)
            elif f.kind == KIND_CLAIM:
                var obj = f.object_id
                if self._known(obj):
                    return
                self._hold(obj)
                _ = self._orphans.pop(obj, False)
                # The driver forgot where it was; say where this head has it.
                # If no worker has reported it yet, `_holding` says when one
                # does.
                if obj in self._location:
                    self._deliver(
                        obj, KIND_LOCATED, self._where.get(obj, List[UInt8]())
                    )
            elif f.kind == KIND_GROUPS:
                var table = parse_groups(f.payload)
                var d = UInt64(0)
                for entry in self._driver_conn.items():
                    if entry.value == i:
                        d = entry.key
                if d != 0:
                    self._groups[d] = table^
            elif f.kind == KIND_RESUMED:
                var d = owner_of(f.object_id)
                self._resumed[d] = True
                _ = self._resuming.pop(d, False)
                _ = self._orphan_owners.pop(d, 0)
                var unclaimed = List[UInt64]()
                for entry in self._orphans.items():
                    if owner_of(entry.key) == d:
                        unclaimed.append(entry.key)
                for obj in unclaimed:
                    _ = self._orphans.pop(obj, False)
                    if obj not in self._refs:
                        self._free(obj)
            elif f.kind == KIND_RELEASE:
                if self._unhold(f.object_id):
                    self._dec(f.object_id)
            elif f.kind == KIND_ACTOR_CREATE:
                var a = f.object_id
                var type_id = f.task_id
                if len(f.payload) < 8:
                    raise Error("truncated actor-create")
                if self._known(a):
                    return
                var pos = 0
                var every = Int(get_scalar[DType.uint64](f.payload, pos))
                if every < 0:
                    raise Error("actor-create with a bad checkpoint_every")
                self._hold(a)
                self._open_span(a, type_id)
                self._actors[a] = _Actor(
                    type_id,
                    List[UInt8](f.payload[8:]),
                    every,
                    self._group_of_id(owner_of(a), type_id),
                )
                if owner_of(a) in self._resuming:
                    self._resume_actor(a)
                self._unplaced.append(a)
            elif f.kind == KIND_ACTOR_CALL:
                self._call(f^)
            elif f.kind == KIND_ACTOR_KILL:
                self._kill(f.object_id)
            elif f.kind == KIND_CANCEL:
                self._cancel(f.object_id)
            elif f.kind == KIND_CREDIT:
                self._credit(f^)
            elif f.kind == KIND_CHECKPOINT:
                self._ask_checkpoint(f^)
            elif f.kind == KIND_TIMELINE:
                self._send_timeline(i)
            elif f.kind == KIND_STATS:
                var body = List[UInt8]()
                put_scalar[DType.uint64](body, UInt64(len(self._refs)))
                put_scalar[DType.uint64](body, UInt64(len(self._results)))
                put_scalar[DType.uint64](body, UInt64(len(self._errors)))
                put_scalar[DType.uint64](body, UInt64(len(self._location)))
                put_scalar[DType.uint64](
                    body, UInt64(self._queued() + len(self._waiting))
                )
                # The group the payload names ("" for none, as an older
                # driver's empty payload asks): its slots, and whether no
                # more of its workers can join. An older driver reads only
                # the five counts above.
                var g = message(f.payload)
                put_scalar[DType.uint64](body, UInt64(self._slots_in(g)))
                put_scalar[DType.uint64](
                    body, UInt64(1) if self._all_joined(g) else UInt64(0)
                )
                if f.object_id == 1:
                    # Asked for the workers too (`Client.workers`): those
                    # that take this driver's tasks of that group. A driver
                    # asking for counts only sends object ID 0.
                    var key = queue_key(self._hashes[i], g)
                    var found = List[Int]()
                    for j in range(len(self._roles)):
                        if (
                            self._roles[j] == ROLE_WORKER
                            and self._wkey[j] == key
                            and self._hosting[j] == 0
                            and self._draining[j] == _DRAIN_NO
                        ):
                            found.append(j)
                    put_scalar[DType.uint64](body, UInt64(len(found)))
                    for j in found:
                        body.extend(Span(self._worker_addr[j]))
                self._conns[i].send(KIND_STATS, 0, 0, body)
            else:
                raise Error("driver sent frame kind ", Int(f.kind))
        elif role == ROLE_WORKER:
            if f.kind == KIND_HOLDING:
                self._holding(i, f.payload)
                return
            if f.kind == KIND_CHECKPOINTED:
                self._checkpointed(i, f^)
                return
            if f.kind == KIND_DRAIN:
                self._start_drain(i)
                return
            if f.kind == KIND_CAPACITY:
                if len(f.payload) != 8:
                    raise Error("a worker's capacity must be one u64")
                var pos = 0
                var n = Int(get_scalar[DType.uint64](f.payload, pos))
                self._admit[i] = max(min(n, self._slots[i]), 1)
                return
            if f.kind == KIND_ADOPTED:
                self._adopted(i, f^)
                return
            if f.kind == KIND_SPAN:
                if f.object_id in self._spans:
                    var pos = 0
                    ref sp = self._spans[f.object_id]
                    sp.arrived = get_scalar[DType.uint64](f.payload, pos)
                    sp.started = get_scalar[DType.uint64](f.payload, pos)
                    sp.ended = get_scalar[DType.uint64](f.payload, pos)
                return
            if (
                f.kind != KIND_RESULT
                and f.kind != KIND_ERROR
                and f.kind != KIND_STORED
            ):
                raise Error("worker sent frame kind ", Int(f.kind))
            if f.task_id != 0:
                # An item of the stream the task ID names.
                if not self._stream_item(i, f.object_id, f.task_id, f.kind):
                    return
            ref flight = self._inflight[i]
            for k in range(len(flight)):
                if flight[k] == f.object_id:
                    _ = flight.pop(k)
                    break
            var obj = f.object_id
            if self._dead.pop(obj, False):
                # Released while it ran: keep nothing, and free its copy.
                if f.kind == KIND_STORED:
                    self._conns[i].send(KIND_FREE, obj, 0, List[UInt8]())
            elif self._answered(obj):
                # A second answer: a restarted actor replaying its calls, or a
                # task run twice across a head restart. The first one stands.
                if f.kind == KIND_STORED and self._location.get(obj, -1) != i:
                    self._conns[i].send(KIND_FREE, obj, 0, List[UInt8]())
                if (
                    f.kind == KIND_ERROR
                    and obj in self._actors
                    and self._hosting[i] == obj
                ):
                    # Its constructor failed on the restart.
                    self._actors[obj].failed = String(
                        "actor failed to restart: ", message(f.payload)
                    )
                    self._hosting[i] = 0
                return
            elif f.kind == KIND_RESULT:
                self._results[obj] = f.payload.copy()
                self._settled(obj)
                self._deliver(obj, f.kind, f.payload)
            elif f.kind == KIND_STORED:
                if obj in self._location:
                    # A task run twice across a head restart: keep one copy.
                    # On the same worker it's the same copy, rewritten.
                    if self._location.get(obj, -1) != i:
                        self._conns[i].send(KIND_FREE, obj, 0, List[UInt8]())
                else:
                    self._put_location(obj, i, f.payload)
                    self._learn_node(i, f.payload)
                    self._deliver(obj, KIND_LOCATED, f.payload)
            else:
                self._errors[obj] = message(f.payload)
                self._settled(obj, failed=True)
                self._deliver(obj, f.kind, f.payload)
                if obj in self._actors and self._hosting[i] == obj:
                    # Its constructor failed: the worker hosts nothing.
                    self._actors[obj].failed = String(
                        "actor failed to start: ", message(f.payload)
                    )
                    self._hosting[i] = 0
            self._settle(obj)

    def _answered(self, obj: UInt64) -> Bool:
        """Whether `obj` already has its answer, or nobody wants it any more:
        a result for it now is a repeat."""
        if obj in self._results or obj in self._errors or obj in self._location:
            return True
        return obj not in self._refs

    # ── actors ───────────────────────────────────────────────────────────
    def _call(mut self, var f: Frame) raises:
        """A method call: to the actor's worker, or held until it's placed."""
        if len(f.payload) < 8:
            raise Error("truncated actor-call")
        var obj = f.object_id
        var pos = 0
        var a = get_scalar[DType.uint64](f.payload, pos)
        if self._known(obj):
            if not self._answered(obj) or a not in self._actors:
                return  # sent again while it runs
            # Answered, but resent after a head restart: the actor's state
            # restored from its checkpoint hasn't seen it. It runs again,
            # and the answer it has stands.
        else:
            self._hold(obj)
            self._open_span(obj, f.task_id)
            self._stamp_queued(obj)
        if a not in self._actors:
            self._fail(obj, String("no such actor: killed, or never created"))
            return
        ref act = self._actors[a]
        if act.killed:
            self._fail(obj, String("no such actor: killed, or never created"))
            return
        if act.failed:
            self._fail(obj, act.failed.copy())
            return
        var method = f.task_id
        var t = _Task(obj, method, f^.take_payload(), kind=KIND_ACTOR_CALL)
        # Kept until a checkpoint covers it, so a restart can rebuild the
        # actor's state by running it again.
        act.log.append(t.copy())
        act.calls += 1
        if act.worker < 0 or act.moving >= 0:
            act.pending.append(t^)
        else:
            self._send_to(act.worker, t)
            self._maybe_checkpoint(a)

    # ── checkpoints ──────────────────────────────────────────────────────
    def _maybe_checkpoint(mut self, a: UInt64):
        """Asks actor `a`'s worker for a checkpoint after the calls sent so
        far, if one is due: `checkpoint_every` calls since the last one, or
        a driver waiting for one."""
        var worker: Int
        var calls: Int
        var body = List[UInt8]()
        try:
            ref act = self._actors[a]
            if act.worker < 0 or act.failed or act.moving >= 0:
                return
            var last = max(act.asked, act.saved)
            var due = act.every > 0 and act.calls - max(last, 0) >= act.every
            if len(act.waiters) > 0:
                due = due or act.waiters[len(act.waiters) - 1].calls > last
            if not due or act.calls <= last:
                return
            act.asked = act.calls
            worker = act.worker
            calls = act.calls
            put_scalar[DType.int64](body, Int64(act.saved))
        except:
            return
        try:
            self._conns[worker].send(KIND_CHECKPOINT, a, UInt64(calls), body)
        except e:
            print("dista head: lost worker:", e)
            self._drop(worker)

    def _task_many(mut self, var f: Frame) raises:
        """A `TaskMany`: its results are this object and the ones after it,
        each held, answered and freed on its own."""
        if len(f.payload) < 8:
            raise Error("truncated task-many")
        var pos = 0
        # Its top bit, `KEEP_ON_WORKER`, is the worker's: the payload goes on
        # as it came.
        var n: Int
        try:
            n = parse_many(get_scalar[DType.uint64](f.payload, pos))[0]
        except e:
            raise Error("task-many with a ", e)
        var first = f.object_id
        if owner_of(first + UInt64(n - 1)) != owner_of(first):
            raise Error("task-many results run past their driver's IDs")
        var new = False
        for k in range(n):
            var id = first + UInt64(k)
            if not self._known(id):
                self._hold(id)
                new = True
        if not new:
            return  # sent again, as by a driver resuming
        self._many[first] = n
        var task = f.task_id
        self._open_span(first, task)
        self._enqueue(
            _Task(first, task, f^.take_payload(), kind=KIND_TASK_MANY)
        )
        self._stamp_queued(first)

    def _task_stream(mut self, var f: Frame) raises:
        """A `TaskStream`: queued like a task. Its items, the IDs after its
        own, are held as they arrive (`_stream_item`)."""
        var prefer = self._prefer.pop(f.object_id, String())
        if len(f.payload) < 8:
            raise Error("truncated task-stream")
        var obj = f.object_id
        var last = obj + UInt64(ITEMS_PER_STREAM)
        if last < obj or owner_of(last) != owner_of(obj):
            raise Error("task-stream items run past their driver's IDs")
        if self._known(obj):
            return  # sent again, as by a driver resuming
        self._hold(obj)
        self._streams[obj] = 0
        var task = f.task_id
        self._open_span(obj, task)
        self._enqueue(
            _Task(
                obj,
                task,
                f^.take_payload(),
                kind=KIND_TASK_STREAM,
                prefer=prefer^,
            )
        )
        self._stamp_queued(obj)

    def _stream_item(
        mut self, i: Int, obj: UInt64, stream: UInt64, kind: UInt8
    ) raises -> Bool:
        """Worker `i` answered `obj`, an item of `stream`: holds it for the
        stream's driver, the first time, and says whether to take the answer
        as any result's. An item nobody wants any more, because its stream
        ended or was cancelled or its driver left, is dropped, and its copy
        freed."""
        var wanted = (
            stream in self._streams
            and obj > stream
            and obj - stream <= UInt64(ITEMS_PER_STREAM)
            and owner_of(stream) in self._driver_conn
            and stream not in self._dead
        )
        if not wanted or kind == KIND_ERROR:
            if kind == KIND_STORED:
                self._conns[i].send(KIND_FREE, obj, 0, List[UInt8]())
            return False
        if obj not in self._refs and obj not in self._dead:
            self._hold(obj)
            self._streams[stream] = self._streams.get(stream, 0) + 1
        return True

    def _credit(mut self, var f: Frame) raises:
        """A driver took items of the stream `f` names: passed on to the
        worker running it, and dropped for a stream not running."""
        if len(f.payload) != 8:
            raise Error("a credit must be one u64")
        var obj = f.object_id
        var w = self._stream_at.get(obj, -1)
        if w < 0 or obj not in self._streams or obj in self._dead:
            return
        if self._roles[w] != ROLE_WORKER:
            return
        try:
            self._conns[w].send(KIND_CREDIT, obj, 0, f.payload)
        except e:
            print("dista head: lost worker:", e)
            self._drop(w)

    def _stop_stream(mut self, obj: UInt64):
        """Tells the worker running stream `obj`, if one is, that nobody
        reads it any more: its task's next `put` raises "cancelled". What it
        answers after is dropped (`_stream_item`)."""
        var w = self._stream_at.pop(obj, -1)
        if w < 0 or self._roles[w] != ROLE_WORKER:
            return
        try:
            self._conns[w].send(KIND_STREAM_STOP, obj, 0, List[UInt8]())
        except e:
            print("dista head: lost worker:", e)
            self._drop(w)

    def _resume_actor(mut self, a: UInt64):
        """An actor created again by a driver resuming after a head restart:
        it restores from its newest checkpoint, if it has one, and the calls
        its callers resend run on that."""
        var newest = -1
        try:
            newest = newest_checkpoint(a)
        except e:
            print("dista head: no checkpoints for actor", a, ":", e)
        if newest >= 0:
            print(
                "dista head: restoring actor",
                a,
                "from its checkpoint after",
                newest,
                "calls",
            )
        try:
            ref act = self._actors[a]
            act.saved = newest
            act.asked = newest
            act.calls = max(newest, 0)
        except:
            pass

    def _ask_checkpoint(mut self, var f: Frame) raises:
        """A driver's `checkpoint`: answered with the calls covered once a
        checkpoint after every call it has made so far is written."""
        if len(f.payload) != 8:
            raise Error("checkpoint frame needs the actor's ID")
        var obj = f.object_id
        var pos = 0
        var a = get_scalar[DType.uint64](f.payload, pos)
        if self._known(obj):
            return
        self._hold(obj)
        if a not in self._actors or self._actors[a].killed:
            self._fail(obj, String("no such actor: killed, or never created"))
            return
        ref act = self._actors[a]
        if act.failed:
            self._fail(obj, act.failed.copy())
            return
        if act.saved == act.calls:
            self._answer_checkpoint(obj, act.saved)
            return
        act.waiters.append(_Waiter(obj, act.calls))
        self._maybe_checkpoint(a)

    def _answer_checkpoint(mut self, obj: UInt64, calls: Int):
        if self._dead.pop(obj, False) or obj in self._errors:
            return  # released, or cancelled
        var body = List[UInt8]()
        put_scalar[DType.int](body, Scalar[DType.int](calls))
        self._results[obj] = body.copy()
        self._settled(obj)
        self._deliver(obj, KIND_RESULT, body)

    def _checkpointed(mut self, i: Int, var f: Frame) raises:
        """A worker wrote a checkpoint, or couldn't: forget the calls it
        covers, and answer the drivers waiting for it."""
        var a = f.object_id
        var calls = Int(f.task_id)
        if a not in self._actors or self._hosting[i] != a:
            return  # killed since, or from a worker it's no longer on
        var why = message(f.payload)
        var done = List[_Waiter]()
        var ok = len(f.payload) == 0
        ref act = self._actors[a]
        var newest = Dict[UInt64, UInt64]()
        if ok and calls > act.saved:
            var covered = calls - max(act.saved, 0)
            if covered > len(act.log):
                raise Error("checkpoint covers calls the head never sent")
            for k in range(covered):
                var obj = act.log[k].object_id
                var d = owner_of(obj)
                if obj > newest.get(d, 0):
                    newest[d] = obj
            var rest = List[_Task](capacity=len(act.log) - covered)
            for k in range(covered, len(act.log)):
                rest.append(act.log[k].copy())
            act.log = rest^
            act.saved = calls
        if ok:
            self._checkpoints += 1
        else:
            self._checkpoint_failures += 1
            print("dista head: actor", a, "checkpoint failed:", why)
        var still = List[_Waiter]()
        for ref w in act.waiters:
            if w.calls <= calls:
                done.append(w.copy())
            else:
                still.append(w.copy())
        act.waiters = still^
        var saved = act.saved
        # Its callers can let go of the calls it now includes.
        for entry in newest.items():
            var d = entry.key
            if d not in self._driver_conn:
                continue
            var j = self._driver_conn.get(d, -1)
            var body = List[UInt8]()
            put_scalar[DType.uint64](body, entry.value)
            try:
                self._conns[j].send(KIND_COVERED, a, 0, body)
            except e:
                print("dista head: lost driver", d, ":", e)
                self._drop(j)
        for ref w in done:
            if ok:
                self._answer_checkpoint(w.object_id, saved)
            else:
                self._fail(w.object_id, String("checkpoint failed: ", why))
        if a in self._actors and self._actors[a].moving == calls:
            self._moved_actor(i, a, ok)

    def _send_to(mut self, i: Int, t: _Task):
        """Sends a task or call to worker `i` and counts it in flight there."""
        self._inflight[i].append(t.object_id)
        if t.object_id in self._spans:
            try:
                ref sp = self._spans[t.object_id]
                sp.worker = self._book_of[i]
                sp.dispatched = wall_ns()
            except:
                pass
        try:
            self._conns[i].send(t.kind, t.object_id, t.task_id, t.args)
        except e:
            print("dista head: lost worker:", e)
            self._drop(i)

    def _place(mut self) raises:
        """Gives each waiting actor a worker of its own, built from the same
        program and in the actor's group, while there are any. In local mode
        an actor of a group no worker is left in fails."""
        var waiting = self._unplaced^
        self._unplaced = List[UInt64]()
        var still = List[UInt64]()
        for a in waiting:
            if a not in self._actors:
                continue  # killed before it was placed
            var why = self._unserved(self._actors[a].group)
            if why:
                self._fail_actor(a, why)
                continue
            var key = queue_key(self._hash_of(a), self._actors[a].group)
            var best = -1
            for i in range(len(self._conns)):
                if self._roles[i] != ROLE_WORKER or self._hosting[i] != 0:
                    continue
                if self._wkey[i] != key or self._draining[i] != _DRAIN_NO:
                    continue
                if self._streams_on(i) > 0:
                    # The actor would wait for the stream to end, which may
                    # wait for its driver to read it: wait for a worker.
                    continue
                if best < 0 or len(self._inflight[i]) < len(
                    self._inflight[best]
                ):
                    best = i
            if best < 0:
                still.append(a)
                continue
            self._hosting[best] = a
            ref act = self._actors[a]
            act.worker = best
            act.asked = act.saved
            var create = _Task(
                a, act.type_id, act.args.copy(), kind=KIND_ACTOR_CREATE
            )
            if act.saved >= 0:
                var body = List[UInt8]()
                put_scalar[DType.uint64](body, UInt64(act.saved))
                create = _Task(a, act.type_id, body^, kind=KIND_ACTOR_RESTORE)
            var calls = act.pending.copy()
            act.pending.clear()
            var killed = act.killed
            self._send_to(best, create)
            for ref t in calls:
                if self._roles[best] != ROLE_WORKER:
                    # Lost sending: `_drop` failed the actor; fail the rest.
                    self._fail(t.object_id, String(ACTOR_LOST))
                else:
                    self._send_to(best, t)
            if self._roles[best] == ROLE_WORKER:
                self._maybe_checkpoint(a)
            if killed:
                self._kill(a)
        # Restarts queued while placing go after the ones still waiting.
        still.extend(self._unplaced^)
        self._unplaced = still^

    def _fail_actor(mut self, a: UInt64, why: String) raises:
        """Fails unplaced actor `a` for good: its create, unless answered
        before a restart, and every call waiting for it."""
        ref act = self._actors[a]
        act.failed = why.copy()
        var calls = act.pending.copy()
        act.pending.clear()
        var waiters = act.waiters.copy()
        act.waiters.clear()
        var killed = act.killed
        if not self._answered(a):
            self._fail(a, why.copy())
        for ref t in calls:
            if not self._answered(t.object_id):
                self._fail(t.object_id, why.copy())
        for ref w in waiters:
            self._fail(w.object_id, why.copy())
        if killed:
            self._kill(a)

    def _kill(mut self, a: UInt64) raises:
        """Destroys actor `a` and frees its worker; its driver's done with it.
        """
        if a in self._actors and self._actors[a].worker < 0:
            ref act = self._actors[a]
            if len(act.pending) > 0 and not act.failed:
                # Its calls were sent first: they run, then it's killed.
                act.killed = True
            else:
                var act = self._actors.pop(a)
                for ref w in act.waiters:
                    self._fail(w.object_id, String("the actor was killed"))
        elif a in self._actors:
            var act = self._actors.pop(a)
            for ref w in act.waiters:
                self._fail(w.object_id, String("the actor was killed"))
            var i = act.worker
            if i >= 0 and self._hosting[i] == a:
                self._hosting[i] = 0
                if self._roles[i] == ROLE_WORKER:
                    # After its calls: the worker runs frames in order.
                    try:
                        self._conns[i].send(
                            KIND_ACTOR_KILL, a, 0, List[UInt8]()
                        )
                    except e:
                        print("dista head: lost worker:", e)
                        self._drop(i)
            for ref t in act.pending:
                self._fail(t.object_id, String("the actor was killed"))
        if self._unhold(a):
            self._dec(a)

    def _adopt(mut self, obj: UInt64) -> Bool:
        """A resubmitted task whose result a rejoining worker already reported:
        settle it with that result instead of running it again."""
        if owner_of(obj) not in self._resuming:
            # Only the driver that made it, resuming, can claim a result
            # from before the restart; a new one never does.
            return False
        if not self._orphans.pop(obj, False):
            return False
        self._deliver(obj, KIND_LOCATED, self._where.get(obj, List[UInt8]()))
        return True

    def _holding(mut self, i: Int, payload: Span[UInt8, _]) raises:
        """A rejoining worker's results: keep the claimed, free the rest."""
        var pos = 0
        var n = Int(get_scalar[DType.uint64](payload, pos))
        for _ in range(n):
            var obj = get_scalar[DType.uint64](payload, pos)
            var start = pos
            _ = Location.decode(payload, pos)
            var loc = List[UInt8](payload[start:pos])
            if obj in self._location:
                # The task ran again first: one copy is enough. On the same
                # worker it's the same copy, rewritten.
                if self._location.get(obj, -1) != i:
                    self._conns[i].send(KIND_FREE, obj, 0, List[UInt8]())
                continue
            if owner_of(obj) in self._fresh:
                # Its driver's number is one this head handed out: the result
                # is from a driver of an earlier head with the same number,
                # or one this head already counted lost. Nobody claims it.
                self._conns[i].send(KIND_FREE, obj, 0, List[UInt8]())
                continue
            self._put_location(obj, i, loc)
            self._learn_node(i, loc)
            if obj in self._refs:
                # Claimed already: tell the driver where it is again.
                self._deliver(obj, KIND_LOCATED, loc)
            elif owner_of(obj) in self._resumed:
                self._free(obj)
            else:
                self._orphans[obj] = True
                self._orphan_owners[owner_of(obj)] = wall_ns()

    def _hello(mut self, i: Int, var f: Frame) raises:
        if f.kind != KIND_HELLO or len(f.payload) < 9:
            raise Error("expected a hello frame")
        var pos = 1
        var hash = get_scalar[DType.uint64](f.payload, pos)
        if f.payload[0] == ROLE_OBSERVER:
            self._roles[i] = ROLE_OBSERVER
            var body = List[UInt8]()
            put_scalar[DType.uint64](body, 0)
            self._conns[i].send(KIND_WELCOME, 0, 0, body)
            return
        self._hashes[i] = hash
        if self._registry_hash != 0 and hash != self._registry_hash:
            var msg = String(
                "registry mismatch: this peer was built with different tasks"
            )
            self._conns[i].send(KIND_ERROR, 0, 0, msg.as_bytes())
            self._roles[i] = _ROLE_GONE
            self._conns[i].stream.close()
            self._conns[i].release_buffers()
            self._free_slots.append(i)
            return
        if f.payload[0] == ROLE_DRIVER or f.payload[0] == ROLE_CLIENT:
            var n: UInt64
            if len(f.payload) == 17 or len(f.payload) == 25:
                # A driver resuming after a head restart keeps its number,
                # and says which head gave it (an older driver doesn't).
                var p = 9
                n = get_scalar[DType.uint64](f.payload, p)
                var epoch = UInt64(0)
                if len(f.payload) == 25:
                    epoch = get_scalar[DType.uint64](f.payload, p)
                if n == 0 or n >= MAX_DRIVER:
                    raise Error("a resuming driver's number is out of range")
                var why = String()
                if n in self._fresh and epoch != 0 and epoch != self._epoch:
                    why = String(
                        "driver number ",
                        n,
                        (
                            " belongs to another driver of this head; this one"
                            " was numbered by an earlier head, whose results"
                            " are gone: run the job again"
                        ),
                    )
                elif n in self._driver_conn and epoch == 0:
                    why = String("driver ", n, " is already connected")
                if why:
                    self._conns[i].send(KIND_ERROR, 0, 0, why.as_bytes())
                    self._roles[i] = _ROLE_GONE
                    self._conns[i].stream.close()
                    return
                if n in self._driver_conn:
                    # The same driver, back before this head noticed its old
                    # connection go: that one is stale.
                    var old = self._driver_conn.get(n, -1)
                    print(
                        "dista head: driver",
                        n,
                        "reconnected; dropping its old connection",
                    )
                    self._drop(old)
                self._resuming[n] = True
            else:
                n = self._new_driver_number()
                self._fresh[n] = True
            self._roles[i] = ROLE_DRIVER
            self._driver_conn[n] = i
            self._driver_hash[n] = hash
            if f.payload[0] == ROLE_CLIENT:
                self._clients[i] = True
            else:
                self._drivers_seen = True
            var body = List[UInt8]()
            put_scalar[DType.uint64](body, n)
            put_scalar[DType.uint64](body, self._epoch)
            # Its features: an older driver reads the two words above only.
            put_scalar[DType.uint64](body, HEAD_READS_PREFER)
            self._conns[i].send(KIND_WELCOME, 0, 0, body)
        elif f.payload[0] == ROLE_WORKER:
            var n = len(f.payload)
            if n != 9 + ADDR_SIZE and n < 17 + ADDR_SIZE:
                raise Error("a worker's hello must carry its address")
            var slots = 1
            var group = String()
            if n >= 17 + ADDR_SIZE:
                # Its slots, after the address; a worker with one and no
                # group sends none.
                var p = 9 + ADDR_SIZE
                slots = Int(get_scalar[DType.uint64](f.payload, p))
                if slots < 1 or slots > MAX_SLOTS:
                    raise Error("a worker's slots are out of range: ", slots)
                if n > p:
                    # Its group: a length byte and the name.
                    var size = Int(f.payload[p])
                    if size > MAX_GROUP or n != p + 1 + size:
                        raise Error("a worker's group is malformed")
                    group = String(
                        from_utf8_lossy=f.payload[p + 1 : p + 1 + size]
                    )
                    check_group(group)
            self._roles[i] = ROLE_WORKER
            self._slots[i] = slots
            self._admit[i] = slots
            self._wkey[i] = queue_key(hash, group)
            self._group[i] = group^
            # This head reads `KIND_CAPACITY`: a free of object 0, which
            # names nothing, so a worker from before ignores it.
            self._conns[i].send(KIND_FREE, CAPACITY_ANNOUNCE, 0, List[UInt8]())
            self._worker_addr[i] = List[UInt8](f.payload[9 : 9 + ADDR_SIZE])
            self._book_of[i] = len(self._book)
            self._book.append(self._worker_addr[i].copy())
            self._worker_at[self._addr(i)] = i
        else:
            raise Error("unknown role ", Int(f.payload[0]))

    def _new_driver_number(mut self) raises -> UInt64:
        """The next free driver number, from where the last one left off,
        wrapping below `MAX_DRIVER`: never one a driver here has, had, or
        may come back with."""
        for _ in range(Int(MAX_DRIVER)):
            var n = self._next_driver
            self._next_driver = n + 1 if n + 1 < MAX_DRIVER else 1
            if (
                n in self._driver_conn
                or n in self._fresh
                or n in self._resuming
                or n in self._resumed
                or n in self._orphan_owners
            ):
                continue
            return n
        raise Error("no driver numbers left")

    def _expire_orphans(mut self):
        """Frees the orphans of drivers that haven't come back
        `DISTA_ORPHAN_SECONDS` after a worker last reported their results:
        such a driver has given up, and nothing else may claim them."""
        if len(self._orphan_owners) == 0:
            return
        var now = wall_ns()
        var gone = Dict[UInt64, Bool]()
        for entry in self._orphan_owners.items():
            var d = entry.key
            if d in self._driver_conn or d in self._resuming:
                continue
            if now >= entry.value + self._orphan_grace:
                gone[d] = True
        if len(gone) == 0:
            return
        var unclaimed = List[UInt64]()
        for entry in self._orphans.items():
            if owner_of(entry.key) in gone:
                unclaimed.append(entry.key)
        for entry in gone.items():
            _ = self._orphan_owners.pop(entry.key, 0)
            print(
                "dista head: driver",
                entry.key,
                "didn't come back for its results; freeing them",
            )
        for obj in unclaimed:
            _ = self._orphans.pop(obj, False)
            if obj not in self._refs:
                self._free(obj)

    def _deliver(
        mut self, object_id: UInt64, kind: UInt8, payload: Span[UInt8, _]
    ):
        """Forwards a result or error to the driver that owns it, if it's here.
        """
        var d = owner_of(object_id)
        if d not in self._driver_conn:
            return
        var i = self._driver_conn.get(d, -1)
        try:
            self._conns[i].send(kind, object_id, 0, payload)
        except e:
            print("dista head: lost driver", d, ":", e)
            self._drop(i)

    def _fail_all(mut self, first: UInt64, var msg: String):
        """Fails a task's result, and if it's a `TaskMany`, every one. A
        stream running on a worker is told to stop."""
        if first in self._stream_at:
            self._stop_stream(first)
        var parts = self._many.get(first, 1)
        for k in range(1, parts):
            self._fail(first + UInt64(k), msg.copy())
        self._fail(first, msg^)

    def _fail(mut self, object_id: UInt64, var msg: String):
        if not self._dead.pop(object_id, False):
            self._errors[object_id] = msg.copy()
            self._settled(object_id, failed=True)
            self._deliver(object_id, KIND_ERROR, msg.as_bytes())
        self._settle(object_id)

    # ── reference counts ─────────────────────────────────────────────────
    def _known(mut self, object_id: UInt64) -> Bool:
        """Whether a driver's new object is one this head already has: sent
        again, as by a driver that lost its connection. It's the same object,
        held by its driver again, not a second one."""
        if self._dead.pop(object_id, False):
            # Its driver let go while its task ran: held again, kept when the
            # task settles.
            self._hold(object_id)
            return True
        if object_id not in self._refs:
            return False
        if not self._held.get(object_id, False):
            self._mark_held(object_id)
            self._refs[object_id] = self._refs.get(object_id, 0) + 1
        return True

    def _hold(mut self, object_id: UInt64):
        """A new object, held by its driver."""
        self._refs[object_id] = 1
        self._mark_held(object_id)

    def _mark_held(mut self, object_id: UInt64):
        """`object_id`'s driver holds it: counted for that driver, with a
        warning in the log once it holds `DISTA_WARN_HELD` objects."""
        if object_id in self._held:
            return
        self._held[object_id] = True
        var d = owner_of(object_id)
        var n = self._held_by.get(d, 0) + 1
        self._held_by[d] = n
        if self._warn_held > 0 and n >= self._warned_at.get(d, self._warn_held):
            self._warned_at[d] = n * 2
            print(
                "dista head: driver",
                d,
                "holds",
                n,
                (
                    "objects; results stay at the head and on the workers"
                    " until released: read them with take, or release them"
                    " after get"
                ),
            )

    def _unhold(mut self, object_id: UInt64) -> Bool:
        """Its driver lets go of `object_id`: whether it held it."""
        if not self._held.pop(object_id, False):
            return False
        var d = owner_of(object_id)
        var n = self._held_by.get(d, 0) - 1
        if n > 0:
            self._held_by[d] = n
        else:
            _ = self._held_by.pop(d, 0)
        return True

    def _expire_tasks(mut self):
        """Fails the running tasks past `DISTA_TASK_TIMEOUT`. A worker that
        hangs, or whose host froze without closing its connection, would
        otherwise hold them for ever. The worker isn't stopped: a result it
        sends later is a repeat, and dropped."""
        if len(self._due) == 0:
            return
        var now = wall_ns()
        var late = List[UInt64]()
        for entry in self._due.items():
            if now >= entry.value:
                late.append(entry.key)
        for obj in late:
            _ = self._due.pop(obj, 0)
            if obj not in self._running:
                continue
            self._timed_out += 1
            self._fail_all(
                obj,
                String(
                    "timed out: ran longer than DISTA_TASK_TIMEOUT (",
                    Float64(self._task_timeout) / 1e9,
                    " s) on its worker",
                ),
            )

    def _settle(mut self, object_id: UInt64):
        """`object_id`'s task is done: it no longer holds its inputs."""
        _ = self._many.pop(object_id, 0)
        _ = self._streams.pop(object_id, 0)
        _ = self._stream_at.pop(object_id, -1)
        _ = self._running.pop(object_id, _Task(0, 0, List[UInt8]()))
        _ = self._tries.pop(object_id, 0)
        _ = self._due.pop(object_id, 0)
        var deps = self._deps_of.pop(object_id, List[UInt64]())
        for d in deps:
            self._dec(d)
        self._close_span(object_id)

    # ── timeline ─────────────────────────────────────────────────────────
    def _open_span(mut self, object_id: UInt64, task_id: UInt64):
        self._submitted += 1
        self._spans[object_id] = _Span(
            object_id, task_id, -1, wall_ns(), 0, 0, 0, 0, 0, 0
        )

    def _stamp_queued(mut self, object_id: UInt64):
        if object_id in self._spans:
            try:
                self._spans[object_id].queued = wall_ns()
            except:
                pass

    def _close_span(mut self, object_id: UInt64):
        var sp = self._spans.pop(
            object_id, _Span(0, 0, -1, 0, 0, 0, 0, 0, 0, 0)
        )
        if sp.submitted == 0:
            return
        sp.settled = wall_ns()
        if object_id in self._errors:
            self._finished_err += 1
        else:
            self._finished_ok += 1
        if sp.ended > sp.started and sp.started > 0:
            self._durations.observe(Float64(sp.ended - sp.started) / 1e9)
        var d = owner_of(object_id)
        if d not in self._finished:
            self._finished[d] = List[_Span]()
        try:
            ref done = self._finished[d]
            if len(done) < MAX_SPANS:
                done.append(sp^)
        except:
            pass

    def _forget_spans(mut self, gone: UInt64):
        """Keeps a departed driver's spans for `dista timeline`, dropping the
        oldest departed drivers' once they hold more than `MAX_SPANS`."""
        if gone in self._finished:
            self._departed.append(gone)
        var total = 0
        for d in self._departed:
            total += len(self._finished.get(d, List[_Span]()))
        while total > MAX_SPANS and len(self._departed) > 0:
            var d = self._departed.pop(0)
            total -= len(self._finished.pop(d, List[_Span]()))

    def _send_timeline(mut self, i: Int) raises:
        """Sends driver `i` its finished spans, and forgets them; or an
        observer every driver's, and keeps them."""
        var done = List[_Span]()
        if self._roles[i] == ROLE_OBSERVER:
            for entry in self._finished.items():
                done.extend(entry.value.copy())
        else:
            var d = UInt64(0)
            for entry in self._driver_conn.items():
                if entry.value == i:
                    d = entry.key
            done = self._finished.pop(d, List[_Span]())
        var body = List[UInt8]()
        put_scalar[DType.uint64](body, UInt64(len(done)))
        for ref sp in done:
            put_scalar[DType.uint64](body, sp.object_id)
            put_scalar[DType.uint64](body, sp.task_id)
            for v in [
                sp.submitted,
                sp.queued,
                sp.dispatched,
                sp.settled,
                sp.arrived,
                sp.started,
                sp.ended,
            ]:
                put_scalar[DType.uint64](body, v)
            if sp.worker >= 0 and sp.worker < len(self._book):
                body.extend(Span(self._book[sp.worker]))
            else:
                body.extend(List[UInt8](length=ADDR_SIZE, fill=0))
        self._conns[i].send(KIND_TIMELINE, 0, 0, body)

    def _dec(mut self, object_id: UInt64):
        if object_id not in self._refs:
            return
        var n = self._refs.get(object_id, 0) - 1
        if n > 0:
            self._refs[object_id] = n
            return
        _ = self._refs.pop(object_id, 0)
        if (
            object_id in self._results
            or object_id in self._errors
            or object_id in self._location
        ):
            self._free(object_id)
        else:
            self._dead[object_id] = True
            if object_id in self._stream_at:
                # A running stream nobody holds: its items would be dropped.
                self._stop_stream(object_id)

    def _free(mut self, object_id: UInt64):
        """Forgets a settled object, and has its worker delete it."""
        _ = self._stuck.pop(object_id, False)
        _ = self._cancelled.pop(object_id, False)
        _ = self._results.pop(object_id, List[UInt8]())
        _ = self._errors.pop(object_id, String())
        var i = self._pop_location(object_id)
        if i >= 0 and self._roles[i] == ROLE_WORKER:
            try:
                self._conns[i].send(KIND_FREE, object_id, 0, List[UInt8]())
            except e:
                print("dista head: lost worker:", e)
                self._drop(i)

    def _drop(mut self, i: Int):
        """Forgets connection `i`. A worker's in-flight tasks fail."""
        var role = self._roles[i]
        if role == _ROLE_GONE:
            return
        self._roles[i] = _ROLE_GONE
        self._conns[i].stream.close()
        # A driver that left may have had results waiting to be sent to it.
        self._conns[i].release_buffers()
        self._free_slots.append(i)
        if role == ROLE_DRIVER:
            _ = self._clients.pop(i, False)
            var gone = UInt64(0)
            for entry in self._driver_conn.items():
                if entry.value == i:
                    gone = entry.key
            if gone != 0:
                _ = self._driver_conn.pop(gone, -1)
                _ = self._groups.pop(gone, Dict[UInt64, String]())
                # Its tasks that haven't run never will: nobody would read
                # them. Those running finish, and their results are dropped.
                self._purge(gone)
                self._forget_spans(gone)
                var unread = List[UInt64]()
                for entry in self._prefer.items():
                    if owner_of(entry.key) == gone:
                        unread.append(entry.key)
                for obj in unread:
                    _ = self._prefer.pop(obj, String())
                # A driver that's gone holds nothing.
                var mine = List[UInt64]()
                for entry in self._held.items():
                    if owner_of(entry.key) == gone:
                        mine.append(entry.key)
                var actors = List[UInt64]()
                for entry in self._actors.items():
                    if owner_of(entry.key) == gone:
                        actors.append(entry.key)
                for a in actors:
                    try:
                        self._kill(a)
                    except:
                        pass
                for obj in mine:
                    if self._unhold(obj):
                        self._dec(obj)
                _ = self._warned_at.pop(gone, 0)
        elif role == ROLE_WORKER:
            self._workers_lost += 1
            var addr = self._addr(i)
            if self._worker_at.get(addr, -1) == i:
                _ = self._worker_at.pop(addr, -1)
            var g = self._group[i].copy()
            self._lost_in[g] = self._lost_in.get(g, 0) + 1
            if self._draining[i] != _DRAIN_NO:
                self._draining[i] = _DRAIN_NO
                self._n_draining -= 1
            # Results it was adopting stay where they were, to move again.
            var adopting = List[UInt64]()
            for entry in self._moving.items():
                if entry.value == i:
                    adopting.append(entry.key)
            for obj in adopting:
                _ = self._moving.pop(obj, -1)
            var holding_out = List[UInt64]()
            for entry in self._holdouts.items():
                if entry.value == i:
                    holding_out.append(entry.key)
            for obj in holding_out:
                _ = self._holdouts.pop(obj, -1)
            var streams = List[UInt64]()
            for entry in self._stream_at.items():
                if entry.value == i:
                    streams.append(entry.key)
            for obj in streams:
                _ = self._stream_at.pop(obj, -1)
            var a = self._hosting[i]
            self._hosting[i] = 0
            var replays = Dict[UInt64, Bool]()
            if a in self._actors:
                try:
                    ref act = self._actors[a]
                    act.moving = -1
                    if not act.failed:
                        # Restart it elsewhere from its last checkpoint or
                        # its constructor, and run every call since again:
                        # the calls in flight here get their answers from
                        # the replay, and the ones already answered keep
                        # their first answer.
                        act.worker = -1
                        act.restarts += 1
                        self._restarts += 1
                        act.pending = act.log.copy()
                        self._unplaced.insert(0, a)
                        replays[a] = True
                        for ref t in act.log:
                            replays[t.object_id] = True
                except:
                    pass
            # The results it held are gone. dista doesn't rebuild them by
            # running their tasks again (Ray's lineage reconstruction, out of
            # scope: https://github.com/magmalake/dista.mojo/issues/69): a job that needs one fails,
            # and the orchestrator runs it again.
            var held = List[UInt64]()
            for entry in self._location.items():
                if entry.value == i:
                    held.append(entry.key)
            for obj in held:
                _ = self._pop_location(obj)
                if self._orphans.pop(obj, False):
                    continue
                self._fail(obj, lost_result(obj))
            # The tasks it was running run again elsewhere, up to
            # `_max_retries` times, unless an input they read from a worker
            # is gone too.
            var lost = self._inflight[i].copy()
            self._inflight[i].clear()
            for obj in lost:
                if obj in replays:
                    continue
                if (
                    obj in self._errors
                    or obj in self._results
                    or obj in self._location
                ):
                    continue  # answered already: cancelled while it ran
                var why = self._why_not_retry(obj)
                if why == "":
                    try:
                        var t = self._running.pop(obj)
                        self._enqueue(t^)
                        self._retried += 1
                        continue
                    except:
                        why = String(WORKER_LOST, "task")
                # A `TaskMany`'s worker answers its first result last, so
                # it's in flight until every result is answered.
                var parts = self._many.pop(obj, 1)
                for k in range(parts):
                    var part = obj + UInt64(k)
                    if k > 0 and self._answered(part):
                        continue
                    self._fail(part, why.copy())

    def _cancel(mut self, obj: UInt64):
        """A driver's `cancel`: `obj` fails with "cancelled". Its task, if it
        hasn't run, never does; if it's running, its result is dropped when
        it comes. An actor call still runs, since the calls after it expect
        the actor's state to have seen it. A settled object is left alone.
        """
        if self._answered(obj):
            return
        if obj in self._running:
            self._fail_all(obj, String("cancelled"))
            return
        if obj in self._waiting:
            try:
                var t = self._waiting.pop(obj)
                self._waiting_bytes -= len(t.args)
            except:
                pass
            _ = self._unsettled.pop(obj, 0)
            self._fail_all(obj, String("cancelled"))
            return
        # Queued, most likely: `_dispatch` drops it when it reaches the front
        # of its queue. If it's no task in a queue, the mark goes with the
        # object.
        self._cancelled[obj] = True
        self._fail_all(obj, String("cancelled"))

    def _purge(mut self, d: UInt64):
        """Drops departed driver `d`'s tasks that are queued or waiting for
        inputs. They go entirely, so the same driver resuming with this head
        submits them afresh."""
        var dropped = List[UInt64]()
        var hashes = List[UInt64]()
        for entry in self._queues.items():
            hashes.append(entry.key)
        for h in hashes:
            try:
                ref q = self._queues[h]
                var kept = List[_Task]()
                while len(q.tasks) > q.head:
                    var t = q.tasks.pop()
                    if owner_of(t.object_id) == d:
                        self._queued_bytes -= len(t.args)
                        dropped.append(t.object_id)
                    else:
                        kept.append(t^)
                kept.reverse()
                q.tasks = kept^
                q.head = 0
            except:
                pass
        var gone = List[UInt64]()
        for entry in self._waiting.items():
            if owner_of(entry.key) == d:
                gone.append(entry.key)
        for obj in gone:
            try:
                var t = self._waiting.pop(obj)
                self._waiting_bytes -= len(t.args)
            except:
                continue
            _ = self._unsettled.pop(obj, 0)
            dropped.append(obj)
        for obj in dropped:
            var parts = self._many.pop(obj, 1)
            _ = self._streams.pop(obj, 0)
            _ = self._tries.pop(obj, 0)
            _ = self._spans.pop(obj, _Span(0, 0, -1, 0, 0, 0, 0, 0, 0, 0))
            var deps = self._deps_of.pop(obj, List[UInt64]())
            for dep in deps:
                self._dec(dep)
            for k in range(parts):
                var part = obj + UInt64(k)
                _ = self._unhold(part)
                _ = self._refs.pop(part, 0)
                _ = self._dead.pop(part, False)
                self._free(part)

    def _move_actor(mut self, a: UInt64):
        """Starts moving actor `a` off its draining worker: holds its new
        calls, and asks for a checkpoint after those it was sent."""
        var worker: Int
        var calls: Int
        var body = List[UInt8]()
        try:
            ref act = self._actors[a]
            if act.failed or act.worker < 0:
                return
            act.moving = act.calls
            act.asked = act.calls
            worker = act.worker
            calls = act.calls
            put_scalar[DType.int64](body, Int64(act.saved))
        except:
            return
        try:
            self._conns[worker].send(KIND_CHECKPOINT, a, UInt64(calls), body)
        except e:
            print("dista head: lost worker:", e)
            self._drop(worker)

    def _moved_actor(mut self, i: Int, a: UInt64, ok: Bool):
        """The checkpoint actor `a` moves from is written, or failed. Written,
        the actor leaves worker `i` for another, restored from it, with the
        calls held since; failed, its calls go on to `i`, and it restarts
        when `i` leaves, as for a worker lost."""
        try:
            ref act = self._actors[a]
            act.moving = -1
            var held = act.pending.copy()
            act.pending.clear()
            if not ok:
                print(
                    "dista head: actor",
                    a,
                    (
                        "can't move without a checkpoint; it restarts when its"
                        " worker leaves"
                    ),
                )
                for ref t in held:
                    self._send_to(i, t)
                return
            # Placed like a restart, but with nothing to replay: the
            # checkpoint covers every call sent to `i`.
            act.worker = -1
            act.pending = held^
            self._hosting[i] = 0
            self._unplaced.insert(0, a)
            self._actors_moved += 1
        except:
            pass

    def _held_back(self, i: Int) -> Bool:
        """Whether connection `i` is one admission control stops reading: a
        driver, not a task's client."""
        return self._roles[i] == ROLE_DRIVER and i not in self._clients

    def _full(self) -> Bool:
        """Whether the queued and waiting tasks reach a limit, so drivers
        aren't read until they drain."""
        if self._max_queued > 0:
            if self._queued() + len(self._waiting) >= self._max_queued:
                return True
        if self._max_queued_bytes > 0:
            if (
                self._queued_bytes + self._waiting_bytes
                >= self._max_queued_bytes
            ):
                return True
        return False

    def _admit_buffered(mut self):
        """Handles drivers' frames read before the queue filled, as far as
        there's room: no poll will say they're there."""
        for i in range(len(self._conns)):
            if not self._held_back(i):
                continue
            try:
                while not self._full():
                    var f = self._conns[i].next_frame()
                    if not f:
                        break
                    self._handle(i, f.take())
                    if self._roles[i] == _ROLE_GONE:
                        break
            except e:
                print("dista head: dropping connection:", e)
                self._drop(i)

    def _drain(mut self):
        """Moves draining workers' results to other workers, and lets each
        draining worker go once it runs no task and holds nothing."""
        for i in range(len(self._conns)):
            if self._roles[i] != ROLE_WORKER:
                continue
            if self._draining[i] != _DRAIN_YES:
                continue
            var here = List[UInt64]()
            for entry in self._location.items():
                if entry.value == i and entry.key not in self._stuck:
                    here.append(entry.key)
            var waiting = False
            for obj in here:
                if obj in self._moving:
                    waiting = True
                    continue
                var j = self._adopter(i)
                if j < 0:
                    continue  # nowhere to go: it leaves with its worker
                waiting = True
                self._moving[obj] = j
                try:
                    self._conns[j].send(
                        KIND_ADOPT, obj, 0, self._where.get(obj, List[UInt8]())
                    )
                except e:
                    print("dista head: lost worker:", e)
                    self._drop(j)
            if waiting:
                continue
            # Tasks still running here; an actor's calls don't count, since
            # it restarts elsewhere. And tasks elsewhere that may still fetch
            # from here.
            var busy = False
            var a = self._hosting[i]
            if a != 0 and a in self._actors:
                try:
                    if self._actors[a].moving >= 0:
                        busy = True  # its checkpoint isn't written yet
                except:
                    pass
            for obj in self._inflight[i]:
                if obj in self._running:
                    busy = True
            var done = List[UInt64]()
            for entry in self._holdouts.items():
                if entry.value != i:
                    continue
                if entry.key in self._running:
                    busy = True
                else:
                    done.append(entry.key)
            for obj in done:
                _ = self._holdouts.pop(obj, -1)
            if busy:
                continue
            self._draining[i] = _DRAIN_LET_GO
            try:
                self._conns[i].send(KIND_STOP, 0, 0, List[UInt8]())
            except e:
                print("dista head: lost worker:", e)
                self._drop(i)

    def _adopter(self, i: Int) -> Int:
        """The worker to take a result off draining worker `i`: one not
        draining, on `i`'s node if one is, with the fewest tasks in flight;
        -1 if there's none."""
        var best = -1
        for j in range(len(self._conns)):
            if j == i or self._roles[j] != ROLE_WORKER:
                continue
            if self._draining[j] != _DRAIN_NO:
                continue
            if best < 0:
                best = j
                continue
            var same = self._node[j] == self._node[i]
            var best_same = self._node[best] == self._node[i]
            if same != best_same:
                if same:
                    best = j
            elif len(self._inflight[j]) < len(self._inflight[best]):
                best = j
        return best

    def _adopted(mut self, j: Int, var f: Frame) raises:
        """Worker `j` took a draining worker's result, or couldn't."""
        var obj = f.object_id
        _ = self._moving.pop(obj, -1)
        if len(f.payload) < 1:
            raise Error("truncated adopted")
        if f.payload[0] != 1:
            print(
                "dista head: worker",
                self._addr(j),
                "couldn't adopt",
                obj,
                ":",
                message(f.payload[1:]),
            )
            self._stuck[obj] = True
            return
        var loc = List[UInt8](f.payload[1:])
        if obj not in self._location:
            # Freed, or lost, while it moved: this copy isn't needed.
            self._conns[j].send(KIND_FREE, obj, 0, List[UInt8]())
            return
        # The old copy stays until its worker leaves: a task may have been
        # sent its location.
        self._put_location(obj, j, loc)
        self._learn_node(j, loc)
        self._moved += 1
        self._deliver(obj, KIND_LOCATED, loc)

    def _fail_queued(mut self):
        """Fails every queued task: in local mode, with every worker gone,
        nothing will run them, and a driver waiting on one would wait for
        ever."""
        var hashes = List[UInt64]()
        for h in self._queues.keys():
            hashes.append(h)
        for h in hashes:
            self._fail_queue(
                h, String("no workers left: every local worker went away")
            )
        self._queues = Dict[UInt64, _Queue]()
        self._queued_bytes = 0

    def _fail_queue(mut self, h: UInt64, why: String):
        """Fails every task queued in queue `h` with `why`."""
        var queued: List[_Task]
        try:
            queued = self._queues[h].take_all()
        except:
            return
        for ref t in queued:
            self._queued_bytes -= len(t.args)
            if self._cancelled.pop(t.object_id, False):
                continue  # failed already
            var parts = self._many.get(t.object_id, 1)
            for k in range(parts):
                self._fail(t.object_id + UInt64(k), why.copy())

    def _fail_unserved(mut self):
        """In local mode, fails the tasks queued for a group none of the
        forked workers is in, or whose every worker has gone: nobody will
        add one."""
        var dead = List[UInt64]()
        for entry in self._queues.items():
            if len(entry.value) == 0:
                continue
            if self._unserved(self._key_group.get(entry.key, String())):
                dead.append(entry.key)
        for h in dead:
            self._fail_queue(
                h, self._unserved(self._key_group.get(h, String()))
            )

    def _unserved(self, g: String) -> String:
        """In local mode, why nothing of group `g` can run: no forked worker
        is in it, or every one has gone. "" if one is left, or in a cluster,
        where one may join."""
        if self._local_workers == 0:
            return String()
        var started = self._local_groups.get(g, 0)
        if self._lost_in.get(g, 0) < started:
            return String()
        if started == 0:
            if g == "":
                return String(
                    "no worker without a group: every local worker is in"
                    " one (Runtime(workers=...))"
                )
            return String(
                "no worker of group ",
                g,
                ': local mode started none (Runtime(groups="',
                g,
                '=1"))',
            )
        if g == "":
            return String(
                "no workers left without a group: every local worker"
                " without one went away"
            )
        return String(
            "no worker of group ",
            g,
            " left: every local worker of it went away",
        )

    def _why_not_retry(self, obj: UInt64) -> String:
        """Why the task making `obj`, whose worker went away, can't run
        again: "" if it can."""
        var tries = self._tries.get(obj, 0)
        if obj not in self._running:
            return String(WORKER_LOST, "task")
        if tries > self._max_retries:
            return String(
                WORKER_LOST,
                "task, ",
                tries,
                " times (DISTA_TASK_RETRIES is ",
                self._max_retries,
                ")",
            )
        for d in self._deps_of.get(obj, List[UInt64]()):
            if d in self._errors:
                return String(
                    WORKER_LOST,
                    "task, and an input with it: ",
                    self._errors.get(d, String()),
                )
        var parts = self._many.get(obj, 1)
        for k in range(1, parts):
            if self._answered(obj + UInt64(k)):
                return String(
                    WORKER_LOST,
                    "task, after some of its results were answered",
                )
        if self._streams.get(obj, 0) > 0:
            # Its driver may have read those: running it again would make
            # them twice.
            return String(
                WORKER_LOST,
                "stream, after some of its items were answered",
            )
        return String()

    def _shutdown(mut self):
        for i in range(len(self._conns)):
            if self._roles[i] != _ROLE_GONE:
                self._roles[i] = _ROLE_GONE
                self._conns[i].stream.close()

    def _wait_for(mut self, obj: UInt64, deps: List[UInt64]):
        """Indexes waiting task `obj` by the inputs it waits for. With none
        unsettled, it's looked at on the next pass."""
        var n = 0
        for d in deps:
            if not self._is_settled(d):
                n += 1
                if d not in self._waiters:
                    self._waiters[d] = List[UInt64]()
                try:
                    self._waiters[d].append(obj)
                except:
                    pass
        self._unsettled[obj] = n
        if n == 0:
            self._recheck.append(obj)

    def _is_settled(self, d: UInt64) -> Bool:
        return d in self._errors or d in self._location or d in self._results

    def _settled(mut self, obj: UInt64, failed: Bool = False):
        """`obj` has its answer: the waiting tasks that take it have one input
        fewer to wait for, and fail at once if it did."""
        var waiting = self._waiters.pop(obj, List[UInt64]())
        for w in waiting:
            var n = self._unsettled.get(w, 0) - 1
            if n < 0:
                continue  # released already, or failed by another input
            self._unsettled[w] = n
            if n == 0 or failed:
                self._recheck.append(w)

    def _release_waiting(mut self):
        """Queues the waiting tasks whose inputs have all settled, and fails
        those with an input that failed. Only the tasks `_settled` named are
        looked at, oldest first."""
        if len(self._recheck) == 0:
            return
        var ids = self._recheck^
        self._recheck = List[UInt64]()
        sort(ids)
        var last = UInt64(0)
        for id in ids:
            if id == last or id not in self._waiting:
                continue
            last = id
            var failed = String()
            var settled = True
            var remote = False
            try:
                ref t = self._waiting[id]
                for d in t.deps:
                    if d in self._errors:
                        failed = self._errors.get(d, String())
                    elif d in self._location:
                        remote = True
                    elif d not in self._results:
                        settled = False
            except:
                continue
            if not failed and not settled:
                continue  # one input failed and another settled since
            var t: _Task
            try:
                t = self._waiting.pop(id)
            except:
                continue
            _ = self._unsettled.pop(id, 0)
            self._waiting_bytes -= len(t.args)
            if failed:
                self._fail_all(id, String(INPUT_FAILED, failed))
            elif not remote:
                # A `TaskMany` runs on its number of results, then the input.
                var args = List[UInt8]()
                if t.many > 0:
                    put_scalar[DType.uint64](args, many_word(t.many, t.keep))
                if t.window >= 0:
                    # A `TaskStream` runs on its window, then the input.
                    put_scalar[DType.uint64](args, UInt64(t.window))
                args.extend(Span(t.args))
                if t.gather:
                    put_scalar[DType.int64](args, Int64(len(t.deps)))
                for d in t.deps:
                    try:
                        args.extend(Span(self._results[d]))
                    except:
                        pass
                var kind = KIND_TASK_MANY if t.many > 0 else KIND_TASK
                if t.window >= 0:
                    kind = KIND_TASK_STREAM
                self._enqueue(
                    _Task(
                        id, t.task_id, args^, kind=kind, prefer=t.prefer.copy()
                    )
                )
                self._stamp_queued(id)
            else:
                # Some inputs live on workers: the worker that runs this task
                # is told where to fetch them as it's sent the task.
                var node = self._preferred_node(t.deps)
                t.kind = KIND_TASK_INPUTS
                t.node = node^
                self._enqueue(t^)
                self._stamp_queued(id)

    def _inputs_spec(self, t: _Task) -> List[UInt8]:
        """A task-inputs payload for `t`: where each input that lives on a
        worker is now, and the rest inline. Written as the task is sent, so
        it names where an input moved to from a draining worker."""
        var flags = GATHER if t.gather else UInt8(0)
        if len(t.args) > 0:
            flags |= WITH_VALUE
        if t.many > 0:
            flags |= MANY
        if t.window >= 0:
            flags |= STREAM
        var spec: List[UInt8] = [flags]
        if t.many > 0:
            put_scalar[DType.uint64](spec, many_word(t.many, t.keep))
        if t.window >= 0:
            put_scalar[DType.uint64](spec, UInt64(t.window))
        put_scalar[DType.uint64](spec, UInt64(len(t.deps)))
        for d in t.deps:
            if d in self._location:
                spec.append(1)
                put_scalar[DType.uint64](spec, d)
                spec.extend(self._where.get(d, List[UInt8]()))
            else:
                spec.append(0)
                put_scalar[DType.uint64](spec, d)
                try:
                    ref r = self._results[d]
                    put_scalar[DType.uint64](spec, UInt64(len(r)))
                    spec.extend(Span(r))
                except:
                    put_scalar[DType.uint64](spec, 0)
        if len(t.args) > 0:
            put_scalar[DType.uint64](spec, UInt64(len(t.args)))
            spec.extend(Span(t.args))
        return spec^

    def _input_failed(self, t: _Task) -> String:
        """Why a queued task's input failed while it waited, as when its
        worker left with it; "" if none did."""
        if t.kind != KIND_TASK_INPUTS:
            return String()
        for d in t.deps:
            if d in self._errors:
                return self._errors.get(d, String())
        return String()

    def _driver_behind(self, obj: UInt64) -> Bool:
        """Whether the driver `obj` is for has more than
        `DISTA_MAX_DRIVER_BUFFER` bytes waiting to be sent to it: its tasks
        wait until it reads. A task's client never waits, as with admission.
        """
        if self._max_driver_buffer == 0:
            return False
        var j = self._driver_conn.get(owner_of(obj), -1)
        if j < 0 or j in self._clients:
            return False
        return self._conns[j].unsent() > self._max_driver_buffer

    def _on_draining(self, t: _Task) -> Bool:
        """Whether an input of `t` is on a draining worker, about to move:
        sent now, `t` would be told to fetch it from there."""
        if self._n_draining == 0 or t.kind != KIND_TASK_INPUTS:
            return False
        for d in t.deps:
            var j = self._location.get(d, -1)
            if j >= 0 and self._draining[j] != _DRAIN_NO:
                return True
        return False

    def _queued(self) -> Int:
        var n = 0
        for entry in self._queues.items():
            n += len(entry.value)
        return n

    def _group_of(self, t: _Task) -> String:
        """The group task `t` runs in, from its driver's groups frame."""
        return self._group_of_id(owner_of(t.object_id), t.task_id)

    def _group_of_id(self, d: UInt64, task_id: UInt64) -> String:
        """The group driver `d`'s task or actor type `task_id` is in."""
        if d not in self._groups:
            return String()
        try:
            return self._groups[d].get(task_id, String())
        except:
            return String()

    def _hash_of(self, object_id: UInt64) -> UInt64:
        """The registry hash of the program that made `object_id`."""
        return self._driver_hash.get(owner_of(object_id), self._registry_hash)

    def _learn_node(mut self, i: Int, location: Span[UInt8, _]):
        """Worker `i`'s node, from a location it reported."""
        try:
            var pos = 0
            self._node[i] = Location.decode(location, pos).node
        except:
            pass

    def _preferred_node(self, deps: List[UInt64]) -> String:
        """The node holding more than half the bytes of the inputs that live
        on workers, or "" if none does. In an all-to-all shuffle no node does,
        and the task goes to whichever worker is free, as before."""
        var bytes = Dict[String, Int]()
        var total = 0
        for d in deps:
            if d not in self._location:
                continue
            try:
                var pos = 0
                var loc = Location.decode(
                    self._where.get(d, List[UInt8]()), pos
                )
                bytes[loc.node] = bytes.get(loc.node, 0) + loc.size
                total += loc.size
            except:
                pass
        for entry in bytes.items():
            if entry.value * 2 > total:
                return entry.key
        return String()

    def _pick(self, q: _Queue, i: Int, depth: Int) -> Int:
        """Which of the next `LOOKAHEAD` queued tasks worker `i` takes: the
        first that prefers worker `i` itself (`KIND_PREFER`), else the first
        that prefers its node, else the first that prefers no node or a node
        with no free worker; -1 if every one is waiting for a free worker on
        its own node, which then takes it.

        A worker with `r` slots free (`_room_for`) has the first `r` of
        these tasks that prefer it kept for it: it takes them this round or
        a later one of the same dispatch, and the others leave them. Any
        other task preferring a worker, one with no slot free, gone or never
        there, is placed as if it had no worker preference. A preferred node
        counts as the task's node while a worker there is free
        (`_free_on`), and above the node holding its inputs' bytes."""
        var fallback = -1
        var local = -1
        # Tasks so far kept for each preferred worker.
        var kept = Dict[Int, Int]()
        var end = min(q.head + LOOKAHEAD, len(q.tasks))
        for k in range(q.head, end):
            if q.tasks[k].object_id in self._cancelled:
                continue  # dropped when it reaches the front
            if self._on_draining(q.tasks[k]):
                continue
            if self._driver_behind(q.tasks[k].object_id):
                continue
            if q.tasks[k].prefer:
                ref prefer = q.tasks[k].prefer
                var p = self._worker_at.get(prefer, -1)
                if p >= 0:
                    var n = kept.get(p, 0)
                    if n < self._room_for(p, i, depth):
                        if p == i:
                            return k
                        kept[p] = n + 1
                        continue  # kept for its own worker
                elif self._node[i] == prefer:
                    if local < 0:
                        local = k
                    continue
                elif self._free_on(prefer, i, depth):
                    continue  # left for a free worker on its node
            ref want = q.tasks[k].node
            if want == "":
                if fallback < 0:
                    fallback = k
                if self._node[i] == "" and local < 0:
                    local = k
            elif want == self._node[i]:
                if local < 0:
                    local = k
            elif fallback < 0 and not self._free_on(want, i, depth):
                fallback = k
        return local if local >= 0 else fallback

    def _room_for(self, j: Int, i: Int, depth: Int) -> Int:
        """How many tasks preferring worker `j` it has room for, as worker
        `i` looks at them in round `depth`: 0 unless `j` runs `i`'s program
        and group, hosts no actor, isn't draining, and hasn't had its turn
        of this dispatch yet (no fewer tasks in flight than `depth`); else
        its slots free, the slots it admits less its tasks in flight, no
        more than `_capacity` (which streams holding every slot lower)
        allows. A task waiting in a worker's pipeline holds no slot."""
        if j < 0 or j >= len(self._conns):
            return 0
        var n = len(self._inflight[j])
        if (
            self._roles[j] != ROLE_WORKER
            or self._hosting[j] != 0
            or self._wkey[j] != self._wkey[i]
            or self._draining[j] != _DRAIN_NO
            or n < depth
        ):
            return 0
        return max(0, min(self._admit[j], self._capacity(j)) - n)

    def _free_on(self, node: String, i: Int, depth: Int) -> Bool:
        """Whether a worker on `node`, running worker `i`'s program, has no
        more than `depth` tasks in flight, so it can take a task this round."""
        for j in range(len(self._conns)):
            if (
                j != i
                and self._roles[j] == ROLE_WORKER
                and self._hosting[j] == 0
                and self._wkey[j] == self._wkey[i]
                and self._draining[j] == _DRAIN_NO
                and self._node[j] == node
                and len(self._inflight[j]) <= depth
                and len(self._inflight[j]) < self._capacity(j)
            ):
                return True
        return False

    def _capacity(self, i: Int) -> Int:
        """Tasks worker `i` is sent at once: the slots it has room for, and
        `pipeline - 1` more waiting there, so a slot that frees has the next
        one at hand. A slot held by a stream isn't one: a stream runs until
        its driver reads it, so with every slot held by one, a task sent
        there would wait on that driver, who may be waiting on the task."""
        var streams = self._streams_on(i)
        if streams > 0 and streams >= self._admit[i]:
            return streams
        return self._admit[i] + self._pipeline - 1

    def _slots_in(self, g: String) -> Int:
        """The slots that group `g`'s workers have room to fill, those
        draining left out: what a flow's streams and tasks of that group
        share."""
        var n = 0
        for i in range(len(self._roles)):
            if (
                self._roles[i] == ROLE_WORKER
                and self._group[i] == g
                and self._draining[i] == _DRAIN_NO
            ):
                n += self._admit[i]
        return n

    def _all_joined(self, g: String) -> Bool:
        """Whether no more workers of group `g` can join: in local mode,
        once every one forked in it has said hello or gone away. Never in a
        cluster, where one may join at any time."""
        if self._local_workers == 0:
            return False
        var joined = self._lost_in.get(g, 0)
        for i in range(len(self._roles)):
            if self._roles[i] == ROLE_WORKER and self._group[i] == g:
                joined += 1
        return joined >= self._local_groups.get(g, 0)

    def _streams_on(self, i: Int) -> Int:
        """How many streams worker `i` is running."""
        var n = 0
        for entry in self._stream_at.items():
            if entry.value == i:
                n += 1
        return n

    def _order(self, depth: Int) -> List[Int]:
        """The workers with `depth` tasks in flight, in the order a round
        offers them tasks: the most room first (`_capacity` less what's in
        flight), and among equals, in connection order, as before."""
        var order = List[Int]()
        for i in range(len(self._conns)):
            if (
                self._roles[i] == ROLE_WORKER
                and len(self._inflight[i]) == depth
            ):
                order.append(i)
        # Stable insertion sort by room, most first: workers are few.
        for a in range(1, len(order)):
            var i = order[a]
            var room = self._capacity(i) - depth
            var b = a
            while b > 0 and self._capacity(order[b - 1]) - depth < room:
                order[b] = order[b - 1]
                b -= 1
            order[b] = i
        return order^

    def _rounds(self) -> Int:
        """Dispatch rounds: the largest worker's capacity."""
        var n = self._pipeline
        for i in range(len(self._conns)):
            if self._roles[i] == ROLE_WORKER:
                n = max(n, self._capacity(i))
        return n

    def _enqueue(mut self, var t: _Task):
        self._queued_bytes += len(t.args)
        var group = self._group_of(t)
        var h = queue_key(self._hash_of(t.object_id), group)
        if h not in self._queues:
            self._queues[h] = _Queue()
            self._key_group[h] = group^
        try:
            self._queues[h].tasks.append(t^)
        except:
            pass

    def _dispatch(mut self):
        """Places waiting actors, then hands queued tasks to the workers that
        host none, one round per pipeline slot."""
        try:
            self._place()
        except e:
            print("dista head: placing an actor:", e)
        if (
            self._local_workers > 0
            and self._workers_lost >= self._local_workers
        ):
            self._fail_queued()
            return
        if self._local_workers > 0:
            self._fail_unserved()
        for depth in range(self._rounds()):
            for i in self._order(depth):
                if self._roles[i] != ROLE_WORKER or self._hosting[i] != 0:
                    continue
                if self._draining[i] != _DRAIN_NO:
                    continue
                if len(self._inflight[i]) != depth:
                    continue
                if depth >= self._capacity(i):
                    continue
                var h = self._wkey[i]
                if h not in self._queues:
                    continue
                var t: _Task
                try:
                    ref q = self._queues[h]
                    while (
                        len(q) > 0
                        and q.tasks[q.head].object_id in self._cancelled
                    ):
                        _ = self._cancelled.pop(
                            q.tasks[q.head].object_id, False
                        )
                        self._queued_bytes -= len(q.tasks[q.head].args)
                        q.tasks[q.head].args = List[UInt8]()
                        q.head += 1
                    if q.head == len(q.tasks):
                        q.tasks.clear()
                        q.head = 0
                    if len(q) == 0:
                        continue
                    var k = self._pick(q, i, depth)
                    if k < 0:
                        continue
                    t = q.take(k)
                    self._queued_bytes -= len(t.args)
                except:
                    continue
                self._inflight[i].append(t.object_id)
                if t.object_id in self._spans:
                    try:
                        ref sp = self._spans[t.object_id]
                        sp.worker = self._book_of[i]
                        sp.dispatched = wall_ns()
                    except:
                        pass
                var failed = self._input_failed(t)
                if failed:
                    _ = self._inflight[i].pop()
                    self._fail_all(t.object_id, String(INPUT_FAILED, failed))
                    continue
                var obj = t.object_id
                self._tries[obj] = self._tries.get(obj, 0) + 1
                if t.is_stream():
                    self._stream_at[obj] = i
                if self._task_timeout > 0:
                    self._due[obj] = wall_ns() + self._task_timeout
                # Sent from the task itself, which then moves into `_running`:
                # its arguments aren't copied.
                var lost = False
                try:
                    if t.kind == KIND_TASK_INPUTS:
                        self._conns[i].send(
                            t.kind, obj, t.task_id, self._inputs_spec(t)
                        )
                    else:
                        self._conns[i].send(t.kind, obj, t.task_id, t.args)
                except e:
                    print("dista head: lost worker:", e)
                    lost = True
                var stop = t.is_stream() and obj in self._dead
                # Running before the drop, which sends it to another worker.
                self._running[obj] = t^
                if lost:
                    self._drop(i)
                elif stop:
                    # Run again after its worker went away, but released
                    # meanwhile: nobody reads it.
                    self._stop_stream(obj)
