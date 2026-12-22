"""Tasks: remote functions, their IDs, and how a worker runs one.

A task wraps a top-level `def` with its argument and result types:

```mojo
def square(x: Int) -> Int:
    return x * x

comptime Square = Task[Int, Int, square]
```

The types are spelled out because Mojo can't infer a function's result type
from the function value. The function may raise or not; both bind to
`def(A) thin raises -> R`.

Every node runs the same binary, so a task message names the task by ID: a
64-bit FNV-1a hash of the function's linkage name, which includes its module
and argument types. The hash is fixed, unlike `hash()`, so a driver and a
worker started separately agree on it.

A task may name a worker group, and then runs only on workers started with
that `DISTA_GROUP`; one without runs only on workers without:

```mojo
comptime Encode = Task[String, Vectors, encode, group="gpu"]
```

The parameter is `group`, so the trait's method for it is `group_name()`:
Mojo doesn't let a member share a parameter's name.

An actor is a state type and the function that builds it, and each of its
methods is a function taking the state `mut`:

```mojo
def new_counter(start: Int) -> Counter:
    return Counter(start)

def add(mut c: Counter, n: Int) -> Int:
    c.total += n
    return c.total

comptime CounterActor = Actor[Counter, Int, new_counter]
comptime Add = Method[CounterActor, Int, Int, add]
```

Actors and methods go in the runtime's registry with the tasks. The worker
hosting an actor keeps its state behind a `StatePtr`, which only the actor's
own `create`, `destroy`, `save` and `restore` and its methods' `call` cast
back to its type. A checkpoint is the state through the codec, so a state
type that implements `Codec` chooses what it saves.

A stateful task is a task whose function also gets a state, which each
worker builds with `new` before the first call it runs and keeps until it
exits:

```mojo
def load_model() raises -> Model: ...
def encode(mut m: Model, batch: RecordBatch) raises -> RecordBatch: ...

comptime Encode = StatefulTask[Model, RecordBatch, RecordBatch, load_model, encode]
```

It is submitted, routed, retried and released as a `Task` is. The worker
keeps one state per task type in its `WorkerStates`, and runs one call of
each type at a time, behind that state's lock.
"""

from std.memory.alloc import unsafe_alloc
from std.reflection import reflect_fn

from threads import Mutex

from dista.codec import decode, encode, get_scalar, put_scalar
from dista.seq import Seq


def fnv1a64(s: StringSpan) -> UInt64:
    """The 64-bit FNV-1a hash of `s`'s bytes."""
    var h: UInt64 = 0xCBF29CE484222325
    for b in s.as_bytes():
        h ^= UInt64(b)
        h *= 0x100000001B3
    return h


comptime MAX_GROUP = 32
"""The longest worker group name, in bytes."""


def check_group(name: StringSpan) raises:
    """Raises unless `name` is a worker group's name: 1 to `MAX_GROUP` bytes
    of lowercase letters, digits, `-` and `_`."""
    var b = name.as_bytes()
    var ok = len(b) >= 1 and len(b) <= MAX_GROUP
    for c in b:
        if not (
            (c >= UInt8(ord("a")) and c <= UInt8(ord("z")))
            or (c >= UInt8(ord("0")) and c <= UInt8(ord("9")))
            or c == UInt8(ord("-"))
            or c == UInt8(ord("_"))
        ):
            ok = False
    if not ok:
        raise Error(
            "bad worker group name '",
            name,
            "': it takes 1 to 32 bytes of lowercase letters, digits, - and _",
        )


comptime StatePtr = Pointer[NoneType, MutUnsafeUntrackedOrigin]
"""An actor's state on its worker, with its type erased."""


trait TaskLike:
    """What the runtime needs from a task, an actor or a method, without
    knowing its function. Each implements the part that applies to it."""

    comptime A: Movable & Deinitable
    """The argument type."""
    comptime R: Movable & Deinitable
    """The result type."""

    @staticmethod
    def name() -> StaticString:
        """The function's linkage name."""
        ...

    @staticmethod
    def id() -> UInt64:
        """The task's wire ID."""
        ...

    @staticmethod
    def run(args: Span[UInt8, _], mut out: List[UInt8]) raises:
        """Decodes the argument, calls the function, appends the encoded result.
        """
        raise Error(Self.name(), " is not a task")

    @staticmethod
    def group_name() -> StaticString:
        """The worker group it runs in, its `group=`; "" for none. A method
        has none: it runs where its actor is."""
        return ""

    @staticmethod
    def arity() -> Int:
        """How many arguments it takes: 2 for a `Task2`, 3 for a `Task3`."""
        return 1

    @staticmethod
    def is_actor() -> Bool:
        return False

    @staticmethod
    def is_many() -> Bool:
        """Whether its result is several objects (`TaskMany`)."""
        return False

    @staticmethod
    def is_stream() -> Bool:
        """Whether it streams its results (`TaskStream`)."""
        return False

    @staticmethod
    def owner() -> UInt64:
        """For a method, its actor's ID; 0 for anything else."""
        return 0

    @staticmethod
    def create(args: Span[UInt8, _]) raises -> StatePtr:
        """An actor: decodes the argument and builds the state."""
        raise Error(Self.name(), " is not an actor")

    @staticmethod
    def destroy(state: StatePtr):
        """An actor: destroys the state `create` built."""
        pass

    @staticmethod
    def save(state: StatePtr, mut out: List[UInt8]) raises:
        """An actor: appends its state's encoding, a checkpoint."""
        raise Error(Self.name(), " is not an actor")

    @staticmethod
    def restore(bytes: Span[UInt8, _]) raises -> StatePtr:
        """An actor: builds the state again from a checkpoint `save` wrote."""
        raise Error(Self.name(), " is not an actor")

    @staticmethod
    def call(
        state: StatePtr, args: Span[UInt8, _], mut out: List[UInt8]
    ) raises:
        """A method: runs on the actor's state, appends the encoded result."""
        raise Error(Self.name(), " is not a method")


trait Task2Like(TaskLike):
    comptime B: Movable
    """The second argument's type; `A` is the first's."""


trait Task3Like(Task2Like):
    comptime C: Movable
    """The third argument's type."""


trait ManyLike(TaskLike):
    comptime Part: Movable & Deinitable
    """The type of each of its results."""


trait WithLike(TaskLike):
    comptime Elem: Copyable & Deinitable
    """The type of the results it is given beside its value, `A`: it takes
    them as a `Seq[Elem]`."""


trait ActorLike(TaskLike):
    comptime S: Movable
    """The actor's state type."""


trait MethodLike(TaskLike):
    comptime Act: ActorLike
    """The actor whose method this is."""


def _decode_all[
    T: Movable & Deinitable
](name: StaticString, args: Span[UInt8, _]) raises -> T:
    var pos = 0
    var a = decode[T](args, pos)
    if pos != len(args):
        raise Error(name, ": ", len(args) - pos, " argument bytes left over")
    return a^


struct Task[
    A_: Movable & Deinitable,
    R_: Movable & Deinitable,
    f: def(A_) thin raises -> R_,
    group: StaticString = "",
](TaskLike):
    """A remote function taking one `A_` and returning an `R_`."""

    comptime A = Self.A_
    comptime R = Self.R_

    @staticmethod
    def name() -> StaticString:
        return reflect_fn[Self.f].linkage_name()

    @staticmethod
    def id() -> UInt64:
        return fnv1a64(Self.name())

    @staticmethod
    def group_name() -> StaticString:
        return Self.group

    @staticmethod
    def run(args: Span[UInt8, _], mut out: List[UInt8]) raises:
        var a = _decode_all[Self.A](Self.name(), args)
        var r = Self.f(a)
        encode(r, out)


struct Task2[
    A_: Movable & Deinitable,
    B_: Movable & Deinitable,
    R_: Movable & Deinitable,
    f: def(A_, B_) thin raises -> R_,
    group: StaticString = "",
](Task2Like):
    """A remote function taking two arguments: `rt.remote[T](a, b)`.

    One type per argument count, as Mojo's own library does it until its
    variadic type parameters settle, when `Task` can take any number
    (https://github.com/magmalake/dista.mojo/issues/71). On the wire the arguments are encoded one after the other.
    """

    comptime A = Self.A_
    comptime B = Self.B_
    comptime R = Self.R_

    @staticmethod
    def name() -> StaticString:
        return reflect_fn[Self.f].linkage_name()

    @staticmethod
    def id() -> UInt64:
        return fnv1a64(Self.name())

    @staticmethod
    def group_name() -> StaticString:
        return Self.group

    @staticmethod
    def arity() -> Int:
        return 2

    @staticmethod
    def run(args: Span[UInt8, _], mut out: List[UInt8]) raises:
        var pos = 0
        var a = decode[Self.A](args, pos)
        var b = decode[Self.B](args, pos)
        _all_read(Self.name(), args, pos)
        encode(Self.f(a, b), out)


struct Task3[
    A_: Movable & Deinitable,
    B_: Movable & Deinitable,
    C_: Movable & Deinitable,
    R_: Movable & Deinitable,
    f: def(A_, B_, C_) thin raises -> R_,
    group: StaticString = "",
](Task3Like):
    """A remote function taking three arguments: `rt.remote[T](a, b, c)`.
    See `Task2`."""

    comptime A = Self.A_
    comptime B = Self.B_
    comptime C = Self.C_
    comptime R = Self.R_

    @staticmethod
    def name() -> StaticString:
        return reflect_fn[Self.f].linkage_name()

    @staticmethod
    def id() -> UInt64:
        return fnv1a64(Self.name())

    @staticmethod
    def group_name() -> StaticString:
        return Self.group

    @staticmethod
    def arity() -> Int:
        return 3

    @staticmethod
    def run(args: Span[UInt8, _], mut out: List[UInt8]) raises:
        var pos = 0
        var a = decode[Self.A](args, pos)
        var b = decode[Self.B](args, pos)
        var c = decode[Self.C](args, pos)
        _all_read(Self.name(), args, pos)
        encode(Self.f(a, b, c), out)


def _all_read(name: StaticString, args: Span[UInt8, _], pos: Int) raises:
    if pos != len(args):
        raise Error(name, ": ", len(args) - pos, " argument bytes left over")


struct TaskWith[
    A_: Movable & Deinitable,
    X: Copyable & Deinitable,
    R_: Movable & Deinitable,
    f: def(A_, Seq[X]) thin raises -> R_,
    group: StaticString = "",
](WithLike):
    """A task taking a value and other tasks' results, gathered in order:
    `f(a, xs)`, submitted as `rt.remote[T](a, refs)`. A shuffle's reducer is
    one: its partition number, and the map outputs holding that partition.
    """

    comptime A = Self.A_
    comptime Elem = Self.X
    comptime R = Self.R_

    @staticmethod
    def name() -> StaticString:
        return reflect_fn[Self.f].linkage_name()

    @staticmethod
    def id() -> UInt64:
        return fnv1a64(Self.name())

    @staticmethod
    def group_name() -> StaticString:
        return Self.group

    @staticmethod
    def run(args: Span[UInt8, _], mut out: List[UInt8]) raises:
        var pos = 0
        var a = decode[Self.A](args, pos)
        var xs = decode[Seq[Self.X]](args, pos)
        if pos != len(args):
            raise Error(
                Self.name(), ": ", len(args) - pos, " argument bytes left over"
            )
        var r = Self.f(a, xs)
        encode(r, out)


struct TaskMany[
    A_: Movable & Deinitable,
    X: Copyable & Deinitable,
    f: def(A_) thin raises -> Seq[X],
    group: StaticString = "",
](ManyLike):
    """A task with several results, each its own object: `rt.remote_many[T](a,
    n)` returns `n` `ObjectRef[X]`s, and `f` must return a `Seq` of exactly
    `n`. Each is stored, fetched and freed on its own, so a shuffle's map
    task can make one partition per reducer.

    On the wire its result is a count, then each part as a length and its
    encoding, so the worker splits it without knowing `X`.
    """

    comptime A = Self.A_
    comptime R = Seq[Self.X]
    comptime Part = Self.X

    @staticmethod
    def name() -> StaticString:
        return reflect_fn[Self.f].linkage_name()

    @staticmethod
    def id() -> UInt64:
        return fnv1a64(Self.name())

    @staticmethod
    def group_name() -> StaticString:
        return Self.group

    @staticmethod
    def is_many() -> Bool:
        return True

    @staticmethod
    def run(args: Span[UInt8, _], mut out: List[UInt8]) raises:
        var a = _decode_all[Self.A](Self.name(), args)
        var xs = Self.f(a)
        put_scalar[DType.uint64](out, UInt64(len(xs)))
        for i in range(len(xs)):
            var part = List[UInt8]()
            encode(xs.items[i], part)
            put_scalar[DType.uint64](out, UInt64(len(part)))
            out.extend(part^)


def split_parts(result: Span[UInt8, _]) raises -> List[List[UInt8]]:
    """A `TaskMany` result's parts, each as its own encoded object."""
    var pos = 0
    var n = Int(get_scalar[DType.uint64](result, pos))
    if n < 0 or n > (len(result) - pos) // 8:
        raise Error("a task's parts are malformed: count ", n)
    var parts = List[List[UInt8]](capacity=n)
    for _ in range(n):
        var size = Int(get_scalar[DType.uint64](result, pos))
        if size < 0 or size > len(result) - pos:
            raise Error("a task's parts are malformed: size ", size)
        parts.append(List[UInt8](result[pos : pos + size]))
        pos += size
    return parts^


struct Actor[
    S_: Movable & Deinitable,
    A_: Movable & Deinitable,
    new: def(A_) thin raises -> S_,
    group: StaticString = "",
](ActorLike):
    """An actor whose state is an `S_`, built by `new` from an `A_`."""

    comptime S = Self.S_
    comptime A = Self.A_
    comptime R = NoneType

    @staticmethod
    def name() -> StaticString:
        return reflect_fn[Self.new].linkage_name()

    @staticmethod
    def id() -> UInt64:
        return fnv1a64(Self.name())

    @staticmethod
    def group_name() -> StaticString:
        return Self.group

    @staticmethod
    def is_actor() -> Bool:
        return True

    @staticmethod
    def create(args: Span[UInt8, _]) raises -> StatePtr:
        var a = _decode_all[Self.A](Self.name(), args)
        var p = unsafe_alloc[Self.S](1)
        try:
            p.unsafe_write(Self.new(a))
        except e:
            p.unsafe_free()
            raise e^
        return p.unsafe_bitcast[NoneType]()

    @staticmethod
    def destroy(state: StatePtr):
        var p = state.unsafe_bitcast[Self.S]()
        _ = p.unsafe_take_pointee()
        p.unsafe_free()

    @staticmethod
    def save(state: StatePtr, mut out: List[UInt8]) raises:
        encode(state.unsafe_bitcast[Self.S]()[], out)

    @staticmethod
    def restore(bytes: Span[UInt8, _]) raises -> StatePtr:
        var p = unsafe_alloc[Self.S](1)
        try:
            p.unsafe_write(_decode_all[Self.S](Self.name(), bytes))
        except e:
            p.unsafe_free()
            raise e^
        return p.unsafe_bitcast[NoneType]()


struct Method[
    Act_: ActorLike,
    A_: Movable & Deinitable,
    R_: Movable & Deinitable,
    f: def(mut Act_.S, A_) thin raises -> R_,
](MethodLike):
    """A method of actor `Act_`: `f` on its state and an `A_`, returning `R_`.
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
        var a = _decode_all[Self.A](Self.name(), args)
        var r = Self.f(state.unsafe_bitcast[Self.Act.S]()[], a)
        encode(r, out)


trait StatefulLike(TaskLike):
    """A task with a state on each worker (`StatefulTask`)."""

    comptime S: Movable & Deinitable
    """The state's type."""

    @staticmethod
    def run_with(
        states: StatesPtr, args: Span[UInt8, _], mut out: List[UInt8]
    ) raises:
        """Runs the function on this worker's state, built first if it isn't
        yet, and appends the encoded result."""
        ...


struct _Held(Movable):
    """One task type's state on a worker, and the lock its calls take."""

    var lock: Mutex
    var state: Optional[StatePtr]
    """The state, once `new` has built it."""
    var destroy: def(StatePtr) thin
    """Destroys it, as its task type's `destroy` does."""

    def __init__(out self, destroy: def(StatePtr) thin) raises:
        self.lock = Mutex()
        self.state = None
        self.destroy = destroy


comptime HeldPtr = Pointer[_Held, MutUnsafeUntrackedOrigin]


struct WorkerStates(Movable):
    """A worker's stateful tasks' states, one per task type, shared by its
    slots. The table's lock guards only the table; each state has its own,
    which a call holds while it runs. An entry, once made, stays at its
    address until the table is destroyed."""

    var _lock: Mutex
    var _held: Dict[UInt64, HeldPtr]

    def __init__(out self) raises:
        self._lock = Mutex()
        self._held = Dict[UInt64, HeldPtr]()

    @staticmethod
    def held(
        states: Pointer[Self, MutUnsafeUntrackedOrigin],
        id: UInt64,
        destroy: def(StatePtr) thin,
    ) raises -> HeldPtr:
        """Task type `id`'s entry in `states`, made empty the first time it's
        asked for.

        It takes the table by pointer, not as `mut self`: a `mut` argument
        is taken to be the only reference to its value, so the compiler may
        read the table before the lock is held, and two threads would each
        find it empty."""
        states[]._lock.lock()
        var p = states[]._held.get(id)
        if not p:
            try:
                var h = unsafe_alloc[_Held](1)
                h.unsafe_write(_Held(destroy))
                states[]._held[id] = h
                p = h
            except e:
                states[]._lock.unlock()
                raise e^
        states[]._lock.unlock()
        return p.value()

    def __deinit__(deinit self):
        """Destroys every state. Only once no call can be running."""
        for entry in self._held.items():
            var h = entry.value
            if h[].state:
                h[].destroy(h[].state.value())
            _ = h.unsafe_take_pointee()
            h.unsafe_free()


comptime StatesPtr = Pointer[WorkerStates, MutUnsafeUntrackedOrigin]
"""A worker's `WorkerStates`, which its slots share."""


struct StatefulTask[
    S_: Movable & Deinitable,
    A_: Movable & Deinitable,
    R_: Movable & Deinitable,
    new: def() thin raises -> S_,
    f: def(mut S_, A_) thin raises -> R_,
    group: StaticString = "",
](StatefulLike):
    """A task taking one `A_` and returning an `R_`, whose function also gets
    its worker's `S_`: `new` builds it on the worker before the first call
    the worker runs, and the worker keeps it until it exits. A worker runs
    one call at a time; if `new` raises, the call fails with its error and
    the next call tries again. It isn't an actor: any worker of its group
    runs it, and nothing saves the state."""

    comptime S = Self.S_
    comptime A = Self.A_
    comptime R = Self.R_

    @staticmethod
    def name() -> StaticString:
        return reflect_fn[Self.f].linkage_name()

    @staticmethod
    def id() -> UInt64:
        return fnv1a64(Self.name())

    @staticmethod
    def group_name() -> StaticString:
        return Self.group

    @staticmethod
    def run(args: Span[UInt8, _], mut out: List[UInt8]) raises:
        raise Error(Self.name(), " has a state: it runs only on a worker")

    @staticmethod
    def create(args: Span[UInt8, _]) raises -> StatePtr:
        var p = unsafe_alloc[Self.S](1)
        try:
            p.unsafe_write(Self.new())
        except e:
            p.unsafe_free()
            raise e^
        return p.unsafe_bitcast[NoneType]()

    @staticmethod
    def destroy(state: StatePtr):
        var p = state.unsafe_bitcast[Self.S]()
        _ = p.unsafe_take_pointee()
        p.unsafe_free()

    @staticmethod
    def run_with(
        states: StatesPtr, args: Span[UInt8, _], mut out: List[UInt8]
    ) raises:
        var a = _decode_all[Self.A](Self.name(), args)
        var h = WorkerStates.held(states, Self.id(), Self.destroy)
        var none = List[UInt8]()
        h[].lock.lock()
        try:
            if not h[].state:
                h[].state = Self.create(none)
            var r = Self.f(h[].state.value().unsafe_bitcast[Self.S]()[], a)
            encode(r, out)
        except e:
            h[].lock.unlock()
            raise e^
        h[].lock.unlock()
