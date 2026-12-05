# Distributed Iceberg scans

One Iceberg table's files read across dista's workers, with
[iceberg.mojo](https://github.com/magmalake/iceberg.mojo) planning the scan.
It lives here, in the data environment, rather than in dista: dista itself
doesn't depend on iceberg.mojo.

- [dista_iceberg.mojo](dista_iceberg.mojo): the module.
- [scan.mojo](scan.mojo): an example that scans a table both ways below.
- [demo_table.mojo](demo_table.mojo): writes the tables the example, the
  test and the benchmark scan.
- [../../tests/test_iceberg_scan.mojo](../../tests/test_iceberg_scan.mojo):
  every scan equals one process's, deletes and filters included.
- [../../bench/iceberg_scan.mojo](../../bench/iceberg_scan.mojo): wall time
  against worker count.

```
pixi run -e data example-iceberg-scan
pixi run -e data test-iceberg
pixi run -e data bench-iceberg-scan
```

## How it works

1. **Plan on the driver.** `plan_splits(spec, target_bytes, max_splits)`
   calls iceberg.mojo's `plan_files()` with the `ScanSpec`'s filter and
   projection: the data files and the deletes that apply to each, after
   partition and statistics pruning.
2. **Group into splits.** The file tasks are grouped into splits of similar
   size: the plan's bytes over `target_bytes`, at most `max_splits`, each
   file going, largest first, to the split with the fewest bytes so far.
   A `ScanSplit` carries its file tasks as values (iceberg's own wire form
   for `DataFile`s), so a worker reads them without planning again.
3. **Read each split as a stream.** `start_scan(rt, splits)` runs one
   `ScanSplitStream` per split. Its task reads one file at a time and puts
   each record batch as it comes; a batch over 64 KiB stays in the worker's
   store. `scan.next(rt)` returns the next batch of any split as an
   `ObjectRef`, so the driver holds about `window` batches per running
   split, never the table. Take each ref (`rt.take`), or hand it to a next
   task (`rt.remote[T](ref)`) and release it: the batch then goes from the
   worker that read it to the one that runs `T`.

```mojo
from dista_iceberg import ScanSpec, ScanSplitStream, plan_splits, start_scan

var rt = Runtime[ScanSplitStream](workers=4)
var spec = ScanSpec(metadata, filter='[">=","id",100]', columns=["id", "v"])
var scan = start_scan(rt, plan_splits(spec, target_bytes=128 << 20))
while True:
    var r = scan.next(rt)
    if not r:
        break
    use(rt.take(r.value()))
```

## Placement

`rendezvous_owner(path, workers)` picks the worker that should read a file
by rendezvous hashing, so the same worker reads the same file on every scan
and a per-worker cache stays warm; losing or adding a worker moves only the
files it owned. `split_owner(split, workers)` is the worker owning most of a
split's bytes.

`start_scan` places the splits with it: it asks the head for the workers
(`rt.workers()`) and submits each split with `prefer=` its owner, so the
head runs the split there while that worker has a slot free. A preference,
not a pin: a split whose owner is busy, or gone, runs on another worker,
and with the workers unchanged the same split runs on the same worker on
every scan. `scan.owners` and `scan.ids` give each split's owner and stream
ID; `start_scan(rt, splits, place=False)` leaves placement to the
scheduler. A worker counts only once it has said hello, so in local mode a
scan started at once may see fewer workers than were forked.
`tests/test_iceberg_scan.mojo` checks it on 4 workers of 12 slots: 12
splits run on their owners, the same on three scans, and once one owner is
killed only its splits move.

## Numbers

`pixi run -e data bench-iceberg-scan` on one Mac (Apple M4, 10 cores, 24 GB)
on 2026-12-05, local mode: every worker a process forked on that machine,
reading the same local files, so these say how a scan spreads over cores, not
over a network. 64 files of 250,000 rows (30 MB of Parquet, 480 MB as Arrow),
two splits per worker, best of 3, ms. "To the driver" takes every batch in
the driver; "to tasks" hands each to a task counting its rows.

| | all 4 columns, to the driver | to tasks | `id` only, to the driver | to tasks |
|---|---:|---:|---:|---:|
| one process, one thread | 218 | | 88 | |
| one process, a thread per core | 45 | | 20 | |
| 1 worker | 517 | 554 | 124 | 137 |
| 2 workers | 287 | 318 | 76 | 81 |
| 4 workers | 270 | 288 | 74 | 74 |
| 8 workers | 270 | 273 | 74 | 74 |

Two workers halve one worker's time; past that it stays flat. The split
tasks spend most of their time handing batches over, not reading: with four
workers each was busy about 330 ms per scan, reading a quarter of the
table, which one thread reads in about 55 ms (`ICEBERG_TIMELINE`). Encoding the batches as Arrow takes about 46 ms for
all 480 MB in one process, so the rest is in storing and handing them over,
which this benchmark doesn't break down. The fewer columns, the less there
is to hand over.
