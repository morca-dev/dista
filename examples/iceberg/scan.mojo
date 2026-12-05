"""A distributed Iceberg scan: one table's files read across dista's workers
(dista_iceberg.mojo).

    pixi run -e data example-iceberg-scan

With no table given, it writes one first, 16 files with deletion vectors,
under build/iceberg-example. Settings are environment variables:

- `ICEBERG_METADATA`: a table's metadata file to scan instead;
- `ICEBERG_FILTER`: a row filter in iceberg.mojo's JSON DSL, such as
  `[">=","id",100000]`;
- `SCAN_WORKERS` (default 4) and `SCAN_SPLIT_MB` (default 1, small for the
  example table).

The driver plans, then reads the table twice: its batches streamed to the
driver one at a time, then handed to a `CountRows` task each without the
driver fetching them. Both counts must equal the scan's in one process.
"""

from std.os import getenv

from arrow_mlake import RecordBatch

from dista import ObjectRef, Runtime, Task
from demo_table import write_demo_table
from dista_iceberg import ScanSpec, ScanSplitStream, plan_splits, start_scan


def count_rows(b: RecordBatch) -> Int:
    return b.num_rows


comptime CountRows = Task[RecordBatch, Int, count_rows]


def main() raises:
    var rt = Runtime[ScanSplitStream, CountRows](
        workers=Int(getenv("SCAN_WORKERS", "4"))
    )
    var metadata = getenv("ICEBERG_METADATA")
    if metadata == "":
        metadata = write_demo_table(
            "build/iceberg-example",
            "events",
            files=16,
            rows=50_000,
            delete_grp=7,
            format_version=3,
        )
    var spec = ScanSpec(metadata^, filter=getenv("ICEBERG_FILTER"))
    var splits = plan_splits(
        spec, target_bytes=Int(getenv("SCAN_SPLIT_MB", "1")) << 20
    )
    var files = 0
    for s in splits:
        files += len(s.tasks)
        print("split:", len(s.tasks), "files,", s.bytes(), "bytes")
    print(files, "files in", len(splits), "splits")

    # To the driver: one batch at a time, read and freed.
    var scan = start_scan(rt, splits.copy())
    var rows = 0
    while True:
        var r = scan.next(rt)
        if not r:
            break
        rows += rt.take(r.value()).num_rows
    print("streamed to the driver:", scan.batches, "batches,", rows, "rows")

    # To a next task: the driver holds refs, and each batch goes from the
    # worker that read it to the task that counts it.
    var counted = 0
    var counts = List[ObjectRef[Int]]()
    scan = start_scan(rt, splits^)
    while True:
        var r = scan.next(rt)
        if not r:
            break
        counts.append(rt.remote[CountRows](r.value()))
        rt.release(r.value())
    for c in counts:
        counted += rt.take(c)
    print("handed to CountRows:", len(counts), "batches,", counted, "rows")

    var local = Int(spec.scan().count())
    print("one process:", local, "rows")
    if rows != local or counted != local:
        raise Error("the distributed scan's rows differ from one process's")
