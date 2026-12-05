"""Distributed Iceberg scans: wall time against the number of workers.

    pixi run -e data bench-iceberg-scan

It writes a table of `ICEBERG_FILES` data files (default 64) of
`ICEBERG_ROWS` rows each (default 250,000; four columns) under
build/bench-iceberg, unless it's there already, then scans it:

- in one process, `TableScan.to_batches` on one thread, and on a thread
  per core (`ScanOptions.num_workers` 0), as the baselines;
- by splits (examples/iceberg/dista_iceberg.mojo) on `ICEBERG_WORKERS`
  workers (default "1 2 4 8"), two splits per worker, every batch streamed
  to the driver and taken there;
- the same, with every batch handed to a task that counts its rows, so the
  driver fetches none.

`ICEBERG_COLUMNS` (such as `id,grp`) reads only those columns. `ICEBERG_TIMELINE=<path>` writes each worker count's
task timeline to `<path>-<workers>.json` (`Runtime.timeline`). Each row is
the best of `ICEBERG_RUNS` (default 3) scans, after one to warm
up. Local mode: every worker is a process forked on this machine, reading
the same local files, so the numbers say how a scan spreads over cores, not
over a network.
"""

from std.os import getenv
from std.os.path import exists
from std.time import perf_counter_ns

from arrow_mlake import RecordBatch
from iceberg.read import ScanOptions

from dista import ObjectRef, Runtime, Task
from demo_table import absolute, write_demo_table
from dista_iceberg import ScanSpec, ScanSplitStream, plan_splits, start_scan


def count_rows(b: RecordBatch) -> Int:
    return b.num_rows


comptime CountRows = Task[RecordBatch, Int, count_rows]


def _ms(t0: Int) -> Float64:
    return Float64(perf_counter_ns() - t0) / 1e6


def _table(files: Int, rows: Int) raises -> String:
    """The benchmark table's metadata file, written if it isn't there."""
    var name = String("t", files, "x", rows)
    var stamp = absolute(String("build/bench-iceberg/", name, ".metadata"))
    if exists(stamp):
        with open(stamp, "r") as f:
            return f.read()
    print("writing", files, "files of", rows, "rows ...")
    var metadata = write_demo_table("build/bench-iceberg", name, files, rows)
    with open(stamp, "w") as f:
        f.write(metadata)
    return metadata


def _to_driver(
    mut rt: Runtime[ScanSplitStream, CountRows], spec: ScanSpec, splits: Int
) raises -> Int:
    var scan = start_scan(rt, plan_splits(spec, 1, splits))
    var rows = 0
    while True:
        var r = scan.next(rt)
        if not r:
            break
        rows += rt.take(r.value()).num_rows
    return rows


def _to_tasks(
    mut rt: Runtime[ScanSplitStream, CountRows], spec: ScanSpec, splits: Int
) raises -> Int:
    var scan = start_scan(rt, plan_splits(spec, 1, splits))
    var counts = List[ObjectRef[Int]]()
    while True:
        var r = scan.next(rt)
        if not r:
            break
        counts.append(rt.remote[CountRows](r.value()))
        rt.release(r.value())
    var rows = 0
    for c in counts:
        rows += rt.take(c)
    return rows


def main() raises:
    var files = Int(getenv("ICEBERG_FILES", "64"))
    var rows_per_file = Int(getenv("ICEBERG_ROWS", "250000"))
    var runs = Int(getenv("ICEBERG_RUNS", "3"))
    var spec = ScanSpec(_table(files, rows_per_file))
    var columns = getenv("ICEBERG_COLUMNS")
    if columns != "":
        for c in columns.split(","):
            spec.columns.append(String(c))
    var bytes = plan_splits(spec, 1 << 62, 1)[0].bytes()
    var want = files * rows_per_file
    print(
        "table:",
        files,
        "files,",
        want,
        "rows,",
        Float64(bytes) / 1e6,
        "MB of Parquet",
    )

    for threads in [1, 0]:
        var options = ScanOptions()
        options.num_workers = threads
        var best = 1e18
        for i in range(runs + 1):
            var t = perf_counter_ns()
            var n = 0
            for b in spec.scan().to_batches(options):
                n += b.num_rows
            if n != want:
                raise Error("one process read ", n, " rows, not ", want)
            if i > 0:
                best = min(best, _ms(t))
        print(
            "one process,",
            "one thread:" if threads == 1 else "a thread per core:",
            best,
            "ms",
        )

    print("workers | splits | to the driver (ms) | to tasks (ms)")
    for w in getenv("ICEBERG_WORKERS", "1 2 4 8").split(" "):
        if w == "":
            continue
        var workers = Int(w)
        var splits = 2 * workers
        var rt = Runtime[ScanSplitStream, CountRows](workers=workers)
        var driver = 1e18
        var tasks = 1e18
        for i in range(runs + 1):
            var t = perf_counter_ns()
            var n = _to_driver(rt, spec, splits)
            var ms = _ms(t)
            if n != want:
                raise Error("the driver got ", n, " rows, not ", want)
            if i > 0:
                driver = min(driver, ms)
            t = perf_counter_ns()
            n = _to_tasks(rt, spec, splits)
            ms = _ms(t)
            if n != want:
                raise Error("the tasks counted ", n, " rows, not ", want)
            if i > 0:
                tasks = min(tasks, ms)
        print(workers, "|", splits, "|", driver, "|", tasks)
        var trace = getenv("ICEBERG_TIMELINE")
        if trace != "":
            _ = rt.timeline(String(trace, "-", workers, ".json"))
