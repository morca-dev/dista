"""The runtime: one binary that runs as driver, head or worker.

```mojo
comptime Square = Task[Int, Int, square]

def main() raises:
    var rt = Runtime[Square](workers=4)
    var r = rt.remote[Square](7)
    print(rt.take(r))  # 49: get, then release
```

`Runtime(...)` reads the environment to decide what this process is:

| Environment | Role |
|---|---|
| `DISTA_ROLE=head` | runs the head on `DISTA_PORT` (default 6390) and never returns |
| `DISTA_ROLE=worker` | serves the head at `DISTA_HEAD=host:port` and never returns |
| `DISTA_HEAD=host:port` | a driver that submits to that head |
| neither | local mode: forks a head and `workers` workers, then drives them |

With `Runtime(workers=4, spawn=True)` local mode starts its workers as new
processes of this program instead of forking them. A task that calls
`max.algorithm.parallelize` needs it (or `parallelize`'s worker count set to
1): in a forked worker it hangs or crashes, since `fork` doesn't copy the Mojo
runtime's threads. `main` runs again in each spawned worker, up to its
`Runtime`, as in a cluster (`dista.spawn`).

So a cluster runs one image everywhere, and the same program runs on a laptop
unchanged. The registry is the runtime's parameter list: workers dispatch
with a `comptime for` over it, and every process's hello carries a hash of it
so the head refuses a mismatched build.

A driver sends tasks to the head and reads results back. Small results come
with the reply; a large one stays on the worker that computed it. On the same
host `get` maps it from the node store and decodes it in place; from another
host it fetches it from that worker directly. A task can take
another task's result: pass an `ObjectRef[A]` instead of an `A`, or a
`List[ObjectRef[X]]` to a task that takes a `Seq[X]`. The head runs it once
every input exists, and fails it if an input failed.

`stream` runs a `TaskStream`, whose items `next` reads one at a time as the
task puts them, each an object of its own.

A task whose type names a group (`group="gpu"`) runs only on workers of that
group: in a cluster, workers started with `DISTA_GROUP=gpu`; in local mode,
`Runtime(workers=4, groups="gpu=1")` forks one in group `gpu` beside the
four in none. A task of a group with no worker waits in a cluster and fails
at once in local mode.

`create` starts an actor on a worker of its own and returns its handle;
`call` runs one of its methods there, in the order of the calls, and returns
an `ObjectRef` like a task does; `checkpoint` saves its state to
`DISTA_CHECKPOINT_URI`; `kill` destroys it.
"""

import libc
from std.ffi import c_int
from std.os import getenv, setenv, unsetenv

from dista.auth import send_auth
from dista.client import (
    ActorHandle,
    Client,
    CtxMethodLike,
    CtxTaskLike,
    HeadStats,
    ObjectRef,
    TaskContext,
    TaskSpan,
    connect_head,
    write_trace,
)
from dista.frame import encode_groups
from dista.head import Head
from dista.signals import exit_on_sigterm
from dista.socket import Listener, Stream, exit_now, fork, wait_child, wall_ns
from dista.spawn import SpawnedAs, spawn_workers
from dista.stream import StreamLike, StreamRef
from dista.task import (
    ActorLike,
    ManyLike,
    MethodLike,
    Task2Like,
    Task3Like,
    StatefulLike,
    StatePtr,
    TaskLike,
    check_group,
    fnv1a64,
)
from dista.worker import Worker

comptime DEFAULT_PORT = 6390


def _parse_groups(
    spec: String, mut names: List[String], mut counts: List[Int]
) raises:
    """Local mode's `groups`, `"gpu=1,io=2"`: each group's name, checked,
    and how many workers to fork in it."""
    if spec == "":
        return
    for part in spec.split(","):
        var kv = part.split("=")
        if len(kv) != 2:
            raise Error("groups takes name=count, comma-separated: ", spec)
        var name = String(kv[0].strip())
        check_group(name)
        var n = Int(String(kv[1].strip()))
        if n < 0:
            raise Error("a group's worker count must be 0 or more: ", spec)
        for ref seen in names:
            if seen == name:
                raise Error("group ", name, " is given twice: ", spec)
        names.append(name)
        counts.append(n)


struct Runtime[*Ts: TaskLike](Movable):
    """A driver for tasks `Ts`, or a head or worker if the environment says so.
    """

    var _c: Client
    var _pids: List[Int]

    def __init__(
        out self,
        workers: Int = 4,
        pipeline: Int = 2,
        groups: String = "",
        *,
        spawn: Bool = False,
    ) raises:
        """Starts this process in the role its environment names.

        Args:
            workers: Workers in no group to fork in local mode; ignored
                otherwise.
            pipeline: Tasks in flight per worker, if this process runs a head.
            groups: Workers in groups to fork as well in local mode, as
                `"gpu=1,io=2"`; ignored otherwise.
            spawn: In local mode, start the workers as new processes of this
                program, which can use threads (`parallelize`), instead of
                forking them. What `main` does before this runs again in each.
                Ignored otherwise.
        """
        Self._check_registry()
        var names = List[String]()
        var counts = List[Int]()
        _parse_groups(groups, names, counts)
        if pipeline < 1:
            raise Error("pipeline must be at least 1")
        var role = getenv("DISTA_ROLE")
        if role == "head" or role == "worker":
            # A container's PID 1 would otherwise ignore Kubernetes' SIGTERM.
            exit_on_sigterm()
        if role == "head":
            var port = Int(getenv("DISTA_PORT", String(DEFAULT_PORT)))
            var listener = Listener(port, any_interface=True)
            print("dista head listening on port", listener.port)
            var head = Head(listener^, Self._registry_hash(), pipeline, False)
            head.run()
            exit_now(0)
        if role == "worker":
            var at = getenv("DISTA_HEAD")
            var how = SpawnedAs(Self._registry_hash())
            if how.spawned:
                # Local mode's: it leaves with its head, as a forked one.
                # Nor does it raise: `main` could catch that and go on as a
                # driver, with workers of its own.
                var code = 0
                try:
                    Self._work(connect_head(at), "", at, sharing=how.sharing)
                except e:
                    print("dista worker:", e)
                    code = 1
                exit_now(code)
            else:
                Self._work(connect_head(at), at, at)
            exit_now(0)
        if role != "":
            raise Error("DISTA_ROLE must be head or worker, got ", role)

        var pids = List[Int]()
        var head_addr = getenv("DISTA_HEAD")
        var stream: Stream
        if head_addr != "":
            stream = connect_head(head_addr)
        else:
            var total = workers
            var local = Dict[String, Int]()
            for k in range(len(names)):
                total += counts[k]
                local[names[k]] = counts[k]
            if workers < 0 or total < 1:
                raise Error("need at least one worker")
            var listener = Listener()
            var port = listener.port
            var pid = fork()
            if pid == 0:
                var code = 0
                try:
                    var head = Head(
                        listener^,
                        Self._registry_hash(),
                        pipeline,
                        True,
                        local_workers=total,
                        local_groups=local^,
                    )
                    head.run()
                except e:
                    print("dista head:", e)
                    code = 1
                exit_now(code)
            else:
                # The head child has its own copy of the listening socket.
                var mine = listener^
                mine.close()
            pids.append(pid)
            # The workers in no group first, then each group's.
            var group_of = List[String]()
            for _ in range(workers):
                group_of.append(String())
            for k in range(len(names)):
                for _ in range(counts[k]):
                    group_of.append(names[k])
            if spawn:
                try:
                    pids.extend(
                        spawn_workers(group_of, port, Self._registry_hash())
                    )
                except e:
                    # The head, which waits for a driver that won't come.
                    _ = libc.kill(c_int(pid), c_int(9))
                    _ = wait_child(pid)
                    raise e^
                group_of.clear()
            for ref g in group_of:
                pid = fork()
                if pid == 0:
                    var code = 0
                    try:
                        if g == "":
                            _ = unsetenv("DISTA_GROUP")
                        else:
                            _ = setenv("DISTA_GROUP", g)
                        var s = Stream.connect(port)
                        send_auth(s)
                        Self._work(
                            s^,
                            "",
                            String("127.0.0.1:", port),
                            sharing=total,
                        )
                    except e:
                        print("dista worker:", e)
                        code = 1
                    exit_now(code)
                pids.append(pid)
            stream = Stream.connect(port)
            send_auth(stream)
        self._c = Client(
            stream^,
            head_addr,
            Self._registry_hash(),
            groups=Self._groups_frame(),
        )
        self._pids = pids^

    def __deinit__(deinit self):
        # In local mode the head exits once its only driver leaves, and closes
        # the workers' connections, which is their signal to exit.
        self._c.close()
        for pid in self._pids:
            _ = wait_child(pid)

    @staticmethod
    def _registry_hash() -> UInt64:
        """A hash of every registered task's name, in order."""
        var all = String()
        comptime for i in range(Self.Ts.length):
            all += Self.Ts[i].name()
            all += "\n"
        return fnv1a64(all)

    @staticmethod
    def _groups_frame() -> List[UInt8]:
        """The groups frame a driver sends after its welcome: each task with
        a group, and its group. Empty, and never sent, if none has one."""
        var ids = List[UInt64]()
        var names = List[String]()
        comptime for i in range(Self.Ts.length):
            if Self.Ts[i].group_name() != "":
                ids.append(Self.Ts[i].id())
                names.append(String(Self.Ts[i].group_name()))
        if len(ids) == 0:
            return List[UInt8]()
        return encode_groups(ids, names)

    @staticmethod
    def _check_registry() raises:
        """Raises if two registered tasks share a wire ID, or one names a
        group that isn't a group's name."""
        comptime for i in range(Self.Ts.length):
            if Self.Ts[i].group_name() != "":
                try:
                    check_group(Self.Ts[i].group_name())
                except e:
                    raise Error(Self.Ts[i].name(), ": ", e)
        comptime for i in range(Self.Ts.length):
            comptime for j in range(i + 1, Self.Ts.length):
                if Self.Ts[i].id() == Self.Ts[j].id():
                    raise Error(
                        "tasks ",
                        Self.Ts[i].name(),
                        " and ",
                        Self.Ts[j].name(),
                        " share an ID",
                    )

    @staticmethod
    def _dispatch(
        task_id: UInt64,
        args: Span[UInt8, _],
        mut out: List[UInt8],
        mut ctx: TaskContext,
    ) raises:
        comptime for i in range(Self.Ts.length):
            if Self.Ts[i].id() == task_id:
                comptime if conforms_to(Self.Ts[i], StreamLike):
                    comptime assert conforms_to(Self.Ts[i], StreamLike)
                    Self.Ts[i].run_stream(args, out, ctx.stream)
                elif conforms_to(Self.Ts[i], CtxTaskLike):
                    comptime assert conforms_to(Self.Ts[i], CtxTaskLike)
                    Self.Ts[i].run_ctx(args, out, ctx)
                elif conforms_to(Self.Ts[i], StatefulLike):
                    comptime assert conforms_to(Self.Ts[i], StatefulLike)
                    Self.Ts[i].run_with(ctx.states(), args, out)
                else:
                    Self.Ts[i].run(args, out)
                return
        raise Error("unknown task ID ", task_id)

    @staticmethod
    def _create(type_id: UInt64, args: List[UInt8]) raises -> StatePtr:
        comptime for i in range(Self.Ts.length):
            if Self.Ts[i].is_actor() and Self.Ts[i].id() == type_id:
                return Self.Ts[i].create(args)
        raise Error("unknown actor ID ", type_id)

    @staticmethod
    def _call(
        method_id: UInt64,
        type_id: UInt64,
        state: StatePtr,
        args: List[UInt8],
        mut out: List[UInt8],
        mut ctx: TaskContext,
    ) raises:
        comptime for i in range(Self.Ts.length):
            if Self.Ts[i].id() == method_id:
                # The state is only valid as its own actor's type.
                if Self.Ts[i].owner() != type_id:
                    raise Error(
                        Self.Ts[i].name(), " is not a method of this actor"
                    )
                comptime if conforms_to(Self.Ts[i], CtxMethodLike):
                    comptime assert conforms_to(Self.Ts[i], CtxMethodLike)
                    Self.Ts[i].call_ctx(state, args, out, ctx)
                else:
                    Self.Ts[i].call(state, args, out)
                return
        raise Error("unknown method ID ", method_id)

    @staticmethod
    def _destroy(type_id: UInt64, state: StatePtr):
        comptime for i in range(Self.Ts.length):
            if Self.Ts[i].is_actor() and Self.Ts[i].id() == type_id:
                Self.Ts[i].destroy(state)
                return

    @staticmethod
    def _save(type_id: UInt64, state: StatePtr, mut out: List[UInt8]) raises:
        comptime for i in range(Self.Ts.length):
            if Self.Ts[i].is_actor() and Self.Ts[i].id() == type_id:
                Self.Ts[i].save(state, out)
                return
        raise Error("unknown actor ID ", type_id)

    @staticmethod
    def _restore(type_id: UInt64, bytes: List[UInt8]) raises -> StatePtr:
        comptime for i in range(Self.Ts.length):
            if Self.Ts[i].is_actor() and Self.Ts[i].id() == type_id:
                return Self.Ts[i].restore(bytes)
        raise Error("unknown actor ID ", type_id)

    @staticmethod
    def _dispatch_list(
        task_id: UInt64,
        args: List[UInt8],
        mut out: List[UInt8],
        mut ctx: TaskContext,
    ) raises:
        Self._dispatch(task_id, args, out, ctx)

    @staticmethod
    def _work(
        var head: Stream,
        rejoin_at: String = "",
        head_addr: String = "",
        sharing: Int = 1,
    ) raises:
        """A worker: run tasks and serve results until the head hangs up.

        Given the head's address, a worker whose head goes away reconnects
        (for up to `DISTA_CONNECT_TIMEOUT` seconds) and rejoins it with its
        results, so a restarted head picks up where it left off. `head_addr`
        is where its tasks' client connects.
        """
        var w = Worker[
            Self._dispatch_list,
            Self._create,
            Self._call,
            Self._destroy,
            Self._save,
            Self._restore,
        ](
            head^,
            Self._registry_hash(),
            head_addr,
            rejoin_at,
            sharing,
            Self._groups_frame(),
        )
        while True:
            w.run()
            if rejoin_at == "" or w.stopped:
                return
            print("dista worker: head gone, rejoining", rejoin_at)
            w.rejoin(connect_head(rejoin_at), Self._registry_hash())

    @staticmethod
    def _check_registered[T: TaskLike]() raises:
        comptime for i in range(Self.Ts.length):
            if Self.Ts[i].id() == T.id():
                return
        raise Error(T.name(), " is not registered with this runtime")

    def client(mut self) -> ref[self._c] Client:
        """The driver's client, for code that submits on object IDs, as a
        flow's executor does (`dista.flow`). The client doesn't check that a
        task is registered, so such code checks its tasks once first."""
        return self._c

    def remote[
        T: TaskLike
    ](mut self, arg: T.A, *, prefer: String = "") raises -> ObjectRef[T.R]:
        """Submits task `T` on `arg` and returns a handle to its result.

        `prefer` asks for a worker, by the `ip:port` that `workers` gives, or
        a node, by its name (`DISTA_NODE` or the host's): the head runs the
        task there while that worker has a slot free (or, for a node, while a
        worker there is free), and places it as usual when it hasn't, or the
        worker is gone or unknown. A preference, not a pin: the task never
        waits or fails for it. It ranks above the node holding most of a
        task's input bytes. An older head ignores it.
        """
        Self._check_registered[T]()
        return self._c.remote[T](arg, prefer=prefer)

    def remote[
        T: Task2Like
    ](mut self, a: T.A, b: T.B, *, prefer: String = "") raises -> ObjectRef[
        T.R
    ]:
        """Submits task `T`, a `Task2`, on `a` and `b`; `prefer` as for the
        first form."""
        Self._check_registered[T]()
        return self._c.remote[T](a, b, prefer=prefer)

    def remote[
        T: Task3Like
    ](
        mut self, a: T.A, b: T.B, c: T.C, *, prefer: String = ""
    ) raises -> ObjectRef[T.R]:
        """Submits task `T`, a `Task3`, on `a`, `b` and `c`; `prefer` as for
        the first form."""
        Self._check_registered[T]()
        return self._c.remote[T](a, b, c, prefer=prefer)

    def remote[
        T: TaskLike
    ](
        mut self, arg: ObjectRef[T.A], *, prefer: String = ""
    ) raises -> ObjectRef[T.R]:
        """Submits task `T` to run on another task's result, once it exists;
        `prefer` as for the first form."""
        Self._check_registered[T]()
        return self._c.remote[T](arg, prefer=prefer)

    def remote[
        X: AnyType, //, T: TaskLike
    ](
        mut self, args: List[ObjectRef[X]], *, prefer: String = ""
    ) raises -> ObjectRef[T.R]:
        """Submits task `T`, which takes a `Seq[X]`, to run on these results.

        The task runs once every result exists, and receives them in order.
        `prefer` as for the first form.
        """
        Self._check_registered[T]()
        return self._c.remote[T](args, prefer=prefer)

    def remote[
        X: AnyType, //, T: TaskLike
    ](
        mut self, arg: T.A, args: List[ObjectRef[X]], *, prefer: String = ""
    ) raises -> ObjectRef[T.R]:
        """Submits task `T`, a `TaskWith`, on `arg` and these results: it runs
        once every result exists, and receives them in order as a `Seq`.

        A shuffle's reducer takes this shape: its partition number, and the
        map outputs holding that partition. `prefer` as for the first form.
        """
        Self._check_registered[T]()
        return self._c.remote[T](arg, args, prefer=prefer)

    def remote_many[
        T: ManyLike
    ](
        mut self, arg: T.A, n: Int, *, keep_on_worker: Bool = False
    ) raises -> List[ObjectRef[T.Part]]:
        """Submits task `T`, a `TaskMany`, on `arg`, for `n` results: each is
        an object of its own, stored, fetched and freed on its own.

        A shuffle's map task takes this shape: one partition per reducer.
        A result of 64 KiB or less goes to the head and this driver, as any
        task's does; with `keep_on_worker` every result stays on the worker
        that made it, in its store, which spills: for many small pieces.
        """
        Self._check_registered[T]()
        return self._c.remote_many[T](arg, n, keep_on_worker=keep_on_worker)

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
        Self._check_registered[T]()
        return self._c.remote_many[T](arg, n, keep_on_worker=keep_on_worker)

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
        results once they exist, for `n` results; `keep_on_worker` as for the
        first form.

        A shuffle's later stage takes this shape: it partitions again what
        earlier tasks made, without the driver fetching it.
        """
        Self._check_registered[T]()
        return self._c.remote_many[T](args, n, keep_on_worker=keep_on_worker)

    def stream[
        T: StreamLike
    ](
        mut self, arg: T.A, window: Int = 16, *, prefer: String = ""
    ) raises -> StreamRef[T.Item]:
        """Submits task `T`, a `TaskStream`, on `arg`: its items, each an
        object of its own, are read in order with `next`.

        `window` is how many items the task may put that `next` hasn't
        returned (0, any): its `put` waits while that many are unread, so a
        stream nobody reads stops. `cancel(s)` or `release(s)` stops it.
        `prefer` names a worker or a node to run it on, as for `remote`.
        """
        Self._check_registered[T]()
        return self._c.stream[T](arg, window, prefer=prefer)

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
        once it exists; `prefer` as for the first form."""
        Self._check_registered[T]()
        return self._c.stream[T](arg, window, prefer=prefer)

    def next[
        X: AnyType
    ](
        mut self, mut s: StreamRef[X], timeout: Float64 = -1.0
    ) raises -> Optional[ObjectRef[X]]:
        """Waits for stream `s`'s next item and returns its ref, or None once
        the task has ended: see `Client.next`. If the task raised, its items
        come first, then this raises its error."""
        return self._c.next(s, timeout)

    def create[
        T: ActorLike
    ](mut self, arg: T.A, checkpoint_every: Int = 0) raises -> ActorHandle[T]:
        """Starts actor `T` on a worker of its own, built from `arg`.

        It returns at once; calls made before the actor is up wait for it.
        If the constructor raises, every call fails with its error. The
        handle is a value: a task given it can call the actor too.

        With `checkpoint_every` set, the actor's state is written to
        `DISTA_CHECKPOINT_URI` after every that many calls, and a restart
        restores it from there instead of running every call again.
        """
        Self._check_registered[T]()
        return self._c.create[T](arg, checkpoint_every)

    def checkpoint[
        T: ActorLike
    ](mut self, actor: ActorHandle[T]) raises -> ObjectRef[Int]:
        """Checkpoints `actor` after the calls made to it so far. The result
        is the number of calls the checkpoint covers, once it's written."""
        return self._c.checkpoint(actor)

    def call[
        M: MethodLike
    ](mut self, actor: ActorHandle[M.Act], arg: M.A) raises -> ObjectRef[M.R]:
        """Calls method `M` on `actor` with `arg`, after every earlier call."""
        Self._check_registered[M]()
        return self._c.call[M](actor, arg)

    def kill[T: ActorLike](mut self, actor: ActorHandle[T]) raises:
        """Destroys `actor` once its earlier calls have run, and frees its
        worker. Their results stay until released."""
        self._c.kill(actor)

    def ready[R: AnyType](mut self, r: ObjectRef[R]) raises -> Bool:
        """Returns whether `r`'s task has finished, without waiting for it."""
        return self._c.ready(r)

    def get[R: Movable](mut self, r: ObjectRef[R]) raises -> R:
        """Waits for `r`'s task and returns its result, or raises its error."""
        return self._c.get(r)

    def take[R: Movable & Deinitable](mut self, r: ObjectRef[R]) raises -> R:
        """Waits for `r`'s task, returns its result and releases `r`: what
        to read a result with unless it's read again. See `Client.take`."""
        return self._c.take(r)

    def take[
        R: Copyable & Deinitable
    ](mut self, refs: List[ObjectRef[R]]) raises -> List[R]:
        """Takes every ref in `refs`, in order."""
        return self._c.take(refs)

    def get[
        R: Movable
    ](mut self, r: ObjectRef[R], timeout: Float64) raises -> R:
        """Waits up to `timeout` seconds for `r`: see `Client.get`."""
        return self._c.get(r, timeout)

    def wait[
        R: AnyType
    ](
        mut self,
        refs: List[ObjectRef[R]],
        count: Int = 1,
        timeout: Float64 = -1.0,
    ) raises -> List[Int]:
        """Waits until `count` of `refs` have finished, and returns the
        positions of every one that has: see `Client.wait`."""
        return self._c.wait(refs, count, timeout)

    def wait(
        mut self, ids: List[UInt64], count: Int = 1, timeout: Float64 = -1.0
    ) raises -> List[Int]:
        """`wait` on object ids (`ref.id`), for refs of several types."""
        return self._c.wait(ids, count, timeout)

    def cancel[R: AnyType](mut self, r: ObjectRef[R]) raises:
        """Gives up on `r`: see `Client.cancel`."""
        self._c.cancel(r)

    def cancel[R: AnyType](mut self, refs: List[ObjectRef[R]]) raises:
        """Cancels every ref in `refs`."""
        self._c.cancel(refs)

    def cancel[X: AnyType](mut self, s: StreamRef[X]) raises:
        """Cancels stream `s`, acting on `s.id`: see `Client.cancel`. Its
        task's next `put` raises "cancelled"."""
        self._c.cancel(s)

    def release[R: AnyType](mut self, r: ObjectRef[R]) raises:
        """Says this driver is done with `r`: see `Client.release`."""
        self._c.release(r)

    def release[R: AnyType](mut self, refs: List[ObjectRef[R]]) raises:
        """Releases every ref in `refs`."""
        self._c.release(refs)

    def release[X: AnyType](mut self, s: StreamRef[X]) raises:
        """Says this driver is done with stream `s`, acting on `s.id`:
        releasing one that hasn't ended cancels it. See `Client.release`."""
        self._c.release(s)

    def stats(mut self) raises -> HeadStats:
        """Asks the head what it holds. Frames that arrive first are kept."""
        return self._c.stats()

    def workers(mut self, group: String = "") raises -> List[String]:
        """The workers that run this program's tasks of worker group `group`
        ("" for none), each by its `ip:port`, the name `prefer` takes: see
        `Client.workers`."""
        return self._c.workers(group)

    def location[R: AnyType](mut self, r: ObjectRef[R]) raises -> String:
        """Where `r`'s result lives: see `Client.location`."""
        return self._c.location(r)

    def bytes_fetched(self) -> Int:
        """How many result bytes this driver has fetched over sockets."""
        return self._c.bytes_fetched()

    @staticmethod
    def clock() -> UInt64:
        """Wall-clock nanoseconds, the clock the timeline uses: the start to
        give `span`."""
        return wall_ns()

    def span(mut self, name: String, start: UInt64, end: UInt64 = 0):
        """Records a stretch of this driver's own work for the timeline, from
        `start` (from `clock`) to `end`, or to now. `timeline` draws these as
        the driver's track, above the workers."""
        self._c.span(name, start, end)

    @staticmethod
    def _task_name(task_id: UInt64) -> String:
        comptime for i in range(Self.Ts.length):
            if Self.Ts[i].id() == task_id:
                return String(Self.Ts[i].name())
        return String("task ", task_id)

    def spans(mut self) raises -> List[TaskSpan]:
        """Every task this driver submitted that has finished, with its
        timeline, since the last call. A head restart loses the spans it held
        and those of tasks running then.
        """
        var out = self._c.spans()
        for ref sp in out:
            sp.task = Self._task_name(sp.task_id)
        return out^

    def timeline(mut self, path: String) raises -> Int:
        """Writes the finished tasks' timeline to `path` in Chrome's trace
        format, for Perfetto (ui.perfetto.dev) or chrome://tracing, and
        returns how many tasks it holds.

        Each worker is a process with two tracks: its tasks running, and its
        tasks waiting for their inputs. The driver's own spans, from `span`,
        are a process above them. Times are microseconds from the first
        submission or driver span; each run's arguments carry the head's
        waits too. Driver spans are written once, like task spans.
        """
        return write_trace(path, self.spans(), self._c.take_driver_spans())
