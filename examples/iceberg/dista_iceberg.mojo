"""Distributed Iceberg scans: one table's files read across dista's workers.

The driver plans the scan with iceberg.mojo (`plan_files()`: the data files
and the deletes that apply to each, after partition and statistics pruning),
groups the file tasks into splits of similar size, and runs each split as a
`TaskStream` that reads its files and puts their record batches one at a
time. A batch over 64 KiB stays in its worker's store, so the driver reads
the batches as refs, one at a time, and either takes each (`rt.take`) or
hands it to a next task (`rt.remote[T](ref)`) without fetching it:

```mojo
var spec = ScanSpec(metadata, filter='[">","id",3]', columns=["id", "v"])
var splits = plan_splits(spec, target_bytes=64 << 20, max_splits=64)
var scan = start_scan(rt, splits^)
while True:
    var r = scan.next(rt)
    if not r:
        break
    use(rt.take(r.value()))
```

`rt` must register `ScanSplitStream`. This module lives with the examples,
not in dista: dista itself doesn't depend on iceberg.mojo, and the data
environment (`pixi run -e data ...`) compiles iceberg.mojo from a checkout
next to this one.

Placement: `rendezvous_owner` picks, for a file path, the worker that should
read it, by rendezvous (highest random weight) hashing, so the same worker
reads the same file every time and losing or adding a worker moves only the
files it owned. `start_scan` asks the head for the workers (`rt.workers`)
and submits each split preferring its `split_owner`
(`rt.stream(..., prefer=...)`): the head runs it there while that worker has
a slot free, and on another worker otherwise.
"""

from arrow_mlake import RecordBatch
from iceberg import FileIO, FileScanTask, TableScan
from iceberg.catalog.filesystem import read_metadata_file
from iceberg.manifest import DataFile

from dista import Emit, ObjectRef, Runtime, StreamRef, TaskStream
from dista.codec import Codec, decode, encode, get_scalar, put_scalar
from dista.task import TaskLike, fnv1a64


def _put_strings(xs: List[String], mut out: List[UInt8]):
    put_scalar[DType.int64](out, Int64(len(xs)))
    for x in xs:
        encode(x, out)


def _get_strings(buf: Span[UInt8, _], mut pos: Int) raises -> List[String]:
    var n = Int(get_scalar[DType.int64](buf, pos))
    if n < 0 or n > len(buf) - pos:
        raise Error("dista_iceberg: a list of ", n, " strings can't fit")
    var out = List[String](capacity=n)
    for _ in range(n):
        out.append(decode[String](buf, pos))
    return out^


def encode_task(t: FileScanTask, mut out: List[UInt8]):
    """Appends a planned file task's bytes: its data file and delete files
    in iceberg's own wire form (`DataFile.encode`), then the rest."""
    t.data_file.encode(out)
    put_scalar[DType.int64](out, Int64(len(t.delete_files)))
    for d in t.delete_files:
        d.encode(out)
    encode(t.residual, out)
    put_scalar[DType.int64](out, t.start)
    put_scalar[DType.int64](out, t.length)
    put_scalar[DType.int64](out, Int64(t.spec_id))
    put_scalar[DType.int64](out, t.data_sequence_number)


def decode_task(buf: Span[UInt8, _], mut pos: Int) raises -> FileScanTask:
    """Reads a file task `encode_task` wrote."""
    var data_file = DataFile.decode(buf, pos)
    var n = Int(get_scalar[DType.int64](buf, pos))
    if n < 0 or n > len(buf) - pos:
        raise Error("dista_iceberg: ", n, " delete files can't fit")
    var deletes = List[DataFile](capacity=n)
    for _ in range(n):
        deletes.append(DataFile.decode(buf, pos))
    var residual = decode[String](buf, pos)
    var start = get_scalar[DType.int64](buf, pos)
    var length = get_scalar[DType.int64](buf, pos)
    var spec_id = Int(get_scalar[DType.int64](buf, pos))
    var seq = get_scalar[DType.int64](buf, pos)
    return FileScanTask(
        data_file^, deletes^, residual^, start, length, spec_id, seq
    )


struct ScanSpec(Codec, Copyable, Movable):
    """What a worker needs to read a planned task as the driver's scan
    would: the table's metadata file, the filter and the projection."""

    var metadata: String
    """The table's metadata file, as every worker can read it."""
    var filter: String
    """The row filter in iceberg.mojo's JSON DSL; "" for none."""
    var columns: List[String]
    """The projection; empty for every column."""
    var rebase_from: String
    """A path prefix to read from `rebase_to` instead (`FileIO.rebase`),
    for a table whose metadata names its files where they no longer are;
    "" for none."""
    var rebase_to: String

    def __init__(
        out self,
        var metadata: String,
        var filter: String = "",
        var columns: List[String] = [],
        var rebase_from: String = "",
        var rebase_to: String = "",
    ):
        self.metadata = metadata^
        self.filter = filter^
        self.columns = columns^
        self.rebase_from = rebase_from^
        self.rebase_to = rebase_to^

    def io(self) -> FileIO:
        var io = FileIO.local()
        if self.rebase_from != "":
            io.rebase(self.rebase_from.copy(), self.rebase_to.copy())
        return io^

    def scan(self) raises -> TableScan:
        """The table scan this spec describes, for planning or reading."""
        var io = self.io()
        var scan = TableScan(read_metadata_file(io, self.metadata), io^)
        if self.filter != "":
            scan = scan.filter(self.filter)
        if len(self.columns) > 0:
            scan = scan.select(self.columns.copy())
        return scan^

    def encode(self, mut out: List[UInt8]):
        encode(self.metadata, out)
        encode(self.filter, out)
        _put_strings(self.columns, out)
        encode(self.rebase_from, out)
        encode(self.rebase_to, out)

    @staticmethod
    def decode(buf: Span[UInt8, _], mut pos: Int) raises -> Self:
        var metadata = decode[String](buf, pos)
        var filter = decode[String](buf, pos)
        var columns = _get_strings(buf, pos)
        var rebase_from = decode[String](buf, pos)
        var rebase_to = decode[String](buf, pos)
        return Self(metadata^, filter^, columns^, rebase_from^, rebase_to^)


struct ScanSplit(Codec, Copyable, Movable):
    """Some of a scan's planned file tasks, read by one dista task."""

    var spec: ScanSpec
    var tasks: List[FileScanTask]

    def __init__(out self, var spec: ScanSpec, var tasks: List[FileScanTask]):
        self.spec = spec^
        self.tasks = tasks^

    def bytes(self) -> Int:
        """About how many bytes it reads (`task_bytes`)."""
        var n = 0
        for t in self.tasks:
            n += task_bytes(t)
        return n

    def encode(self, mut out: List[UInt8]):
        self.spec.encode(out)
        put_scalar[DType.int64](out, Int64(len(self.tasks)))
        for t in self.tasks:
            encode_task(t, out)

    @staticmethod
    def decode(buf: Span[UInt8, _], mut pos: Int) raises -> Self:
        var spec = ScanSpec.decode(buf, pos)
        var n = Int(get_scalar[DType.int64](buf, pos))
        if n < 0 or n > len(buf) - pos:
            raise Error("dista_iceberg: ", n, " file tasks can't fit")
        var tasks = List[FileScanTask](capacity=n)
        for _ in range(n):
            tasks.append(decode_task(buf, pos))
        return Self(spec^, tasks^)


def task_bytes(t: FileScanTask) -> Int:
    """About how many bytes reading `t` costs: its byte range of the data
    file (the whole file when it has none) and its delete files."""
    var n = Int(t.length) if t.length > 0 else Int(
        t.data_file.file_size_in_bytes
    )
    for d in t.delete_files:
        n += Int(d.file_size_in_bytes)
    return max(n, 1)


def group_by_size(
    sizes: List[Int], target_bytes: Int, max_splits: Int
) -> List[List[Int]]:
    """Groups items of these sizes into splits of similar total size, and
    returns each split's item positions, in ascending order.

    The number of splits is the total over `target_bytes`, rounded up, but
    at least 1 and at most `max_splits` and the number of items. Items go
    largest first to the split with the fewest bytes so far (the LPT rule),
    so no split ends up more than one item above the mean. No items, no
    splits.
    """
    var out = List[List[Int]]()
    if len(sizes) == 0:
        return out^
    var total = 0
    for s in sizes:
        total += s
    var target = max(target_bytes, 1)
    var n = (total + target - 1) // target
    n = max(1, min(n, max(max_splits, 1), len(sizes)))
    var order = List[Int](capacity=len(sizes))
    for k in range(len(sizes)):
        order.append(k)
    # Largest first; equal sizes in plan order, so the grouping is the same
    # on every run.
    for i in range(1, len(order)):
        var j = i
        while j > 0 and (
            sizes[order[j - 1]] < sizes[order[j]]
            or (
                sizes[order[j - 1]] == sizes[order[j]]
                and order[j - 1] > order[j]
            )
        ):
            order.swap_elements(j - 1, j)
            j -= 1
    var load = List[Int](capacity=n)
    for _ in range(n):
        out.append(List[Int]())
        load.append(0)
    for k in order:
        var best = 0
        for b in range(1, n):
            if load[b] < load[best]:
                best = b
        out[best].append(k)
        load[best] += sizes[k]
    for ref split in out:
        sort(split)
    return out^


def plan_splits(
    spec: ScanSpec, target_bytes: Int = 128 << 20, max_splits: Int = 256
) raises -> List[ScanSplit]:
    """Plans `spec`'s scan on the driver and groups its file tasks into
    splits of about `target_bytes` each, at most `max_splits` of them
    (`group_by_size`). An empty plan has no splits."""
    var tasks = spec.scan().plan_files()
    var sizes = List[Int](capacity=len(tasks))
    for t in tasks:
        sizes.append(task_bytes(t))
    var out = List[ScanSplit]()
    for group in group_by_size(sizes, target_bytes, max_splits):
        var mine = List[FileScanTask](capacity=len(group))
        for k in group:
            mine.append(tasks[k].copy())
        out.append(ScanSplit(spec.copy(), mine^))
    return out^


def _mix64(x: UInt64) -> UInt64:
    """splitmix64's finalizer: spreads FNV's bits over the whole word."""
    var z = x ^ (x >> 30)
    z = z * 0xBF58476D1CE4E5B9
    z = z ^ (z >> 27)
    z = z * 0x94D049BB133111EB
    return z ^ (z >> 31)


def rendezvous_score(key: String, worker: String) -> UInt64:
    """The weight of `worker` for `key` in rendezvous hashing."""
    return _mix64(fnv1a64(key) ^ _mix64(fnv1a64(worker)))


def rendezvous_owner(key: String, workers: List[String]) -> Int:
    """The position in `workers` of the one that owns `key`: the highest
    `rendezvous_score`, the earlier worker on a tie; -1 with no workers.

    The owner depends only on the key and the set of workers, not their
    order or count: removing a worker moves only the keys it owned, and
    adding one moves to it only the keys it now wins.
    """
    var best = -1
    var best_score: UInt64 = 0
    for w in range(len(workers)):
        var s = rendezvous_score(key, workers[w])
        if best < 0 or s > best_score:
            best = w
            best_score = s
    return best


def split_owner(split: ScanSplit, workers: List[String]) -> Int:
    """The worker that owns most of `split`'s bytes, each data file owned by
    `rendezvous_owner` of its path; -1 with no workers or no files."""
    if len(workers) == 0 or len(split.tasks) == 0:
        return -1
    var bytes = List[Int](length=len(workers), fill=0)
    for t in split.tasks:
        bytes[rendezvous_owner(t.data_file.file_path, workers)] += task_bytes(t)
    var best = 0
    for w in range(1, len(workers)):
        if bytes[w] > bytes[best]:
            best = w
    return best


def scan_split(s: ScanSplit, mut out: Emit[RecordBatch]) raises:
    """Reads the split's file tasks one at a time, without planning again,
    and puts each record batch as it comes: the rows the whole scan returns
    for those files, their deletes and the filter's residual applied."""
    var scan = s.spec.scan()
    for t in s.tasks:
        var one: List[FileScanTask] = [t.copy()]
        for b in scan.to_batches_for_tasks(one^):
            out.put(b)


comptime ScanSplitStream = TaskStream[ScanSplit, RecordBatch, scan_split]
"""The dista task that reads one split, putting its batches one by one."""


struct DistributedScan(Movable):
    """A running distributed scan: one stream per split. `next` returns the
    batches as refs, in no fixed order, as their workers put them."""

    var streams: List[StreamRef[RecordBatch]]
    """The splits' streams that haven't ended."""
    var batches: Int
    """How many batch refs `next` has returned."""
    var ids: List[UInt64]
    """Each split's stream ID, in the order of the splits given."""
    var owners: List[String]
    """Each split's preferred worker (`split_owner`), as `ip:port`, in the
    order of the splits given; "" where it had none."""

    def __init__(
        out self,
        var streams: List[StreamRef[RecordBatch]],
        var owners: List[String],
    ):
        self.ids = List[UInt64](capacity=len(streams))
        for s in streams:
            self.ids.append(s.id)
        self.streams = streams^
        self.batches = 0
        self.owners = owners^

    def next[
        *Ts: TaskLike
    ](mut self, mut rt: Runtime[*Ts]) raises -> Optional[
        ObjectRef[RecordBatch]
    ]:
        """Waits for any split's next batch and returns its ref, or None
        once every split has ended. A split's error raises here, after the
        batches it put before it. The caller owns the ref: `rt.take` it, or
        hand it to a task and `rt.release` it."""
        while len(self.streams) > 0:
            var ids = List[UInt64](capacity=2 * len(self.streams))
            for s in self.streams:
                ids.append(s.next_id())
                ids.append(s.id)
            var ready = rt.wait(ids, 1)
            var k = ready[0] // 2
            var r = rt.next(self.streams[k])
            if r:
                self.batches += 1
                return r^
            _ = self.streams.pop(k)
        return None

    def cancel[*Ts: TaskLike](mut self, mut rt: Runtime[*Ts]) raises:
        """Stops every split still running; their batches not yet returned
        are dropped."""
        for s in self.streams:
            rt.cancel(s)
        self.streams.clear()


def start_scan[
    *Ts: TaskLike
](
    mut rt: Runtime[*Ts],
    var splits: List[ScanSplit],
    window: Int = 4,
    place: Bool = True,
) raises -> DistributedScan:
    """Starts one `ScanSplitStream` per split and returns the scan to read
    with `next`. Each split may put `window` batches its reader hasn't
    taken before it waits, so the batches in flight are about `window`
    times the splits running, however large the table.

    With `place`, each split prefers its `split_owner` among the workers
    the head has now (`rt.workers`), so the same worker reads the same
    files on every scan while the workers stay the same. A preference,
    not a pin: a split whose owner has no slot free, or is gone, runs on
    another worker. Without it, or from a head too old to list its
    workers, the scheduler places the splits on whichever worker is free.
    """
    var workers = List[String]()
    if place:
        workers = rt.workers(String(ScanSplitStream.group_name()))
    var streams = List[StreamRef[RecordBatch]](capacity=len(splits))
    var owners = List[String](capacity=len(splits))
    for s in splits:
        var w = split_owner(s, workers)
        var owner = workers[w] if w >= 0 else String()
        streams.append(rt.stream[ScanSplitStream](s, window, prefer=owner))
        owners.append(owner^)
    return DistributedScan(streams^, owners^)
