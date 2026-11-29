# The shuffle benchmark

The taxi benchmark (`deploy/taxi.mojo`) spends most of its time reading Parquet from S3. This one spends it in the frameworks' own code and in moving data between tasks: per-trip features computed in each framework's language, a group-by with too many groups to send to the driver, done as a shuffle, then a top-k. It runs on dista ([deploy/shuffle.mojo](../../deploy/shuffle.mojo)) and Ray ([bench/ray/shuffle_ray.py](../ray/shuffle_ray.py)), over the same NYC taxi Iceberg table, 79.5 million trips in 24 monthly files.

## The query: trips by zone pair and hour

**Columns read:** `PULocationID`, `DOLocationID`, `tpep_pickup_datetime`, `tpep_dropoff_datetime` (timestamps, microseconds), `trip_distance`, `fare_amount`, `tip_amount`.

**A trip counts** when none of those is null, both zones are in 1..265, `trip_distance > 0`, `fare_amount > 0`, and its duration, dropoff minus pickup, is more than 0 and at most 4 hours.

**Per trip:**
- `hour = floor(pickup_us / 3_600_000_000) mod 24`, the pickup's hour of day;
- `speed = trip_distance / (duration_us / 3_600_000_000)`, in miles per hour;
- `tip_ratio = tip_amount / fare_amount`.

**Group key:** `key = (PULocationID * 266 + DOLocationID) * 24 + hour`. There are 266 × 266 × 24 = 1,698,144 possible keys; the table's 76.8 million counted trips fall in 589,165 of them.

**Per group:** the trips `n`, and the sums of `speed`, `tip_ratio` and `fare_amount`.

**The shuffle.** One map task per data file computes its trips' groups and splits them into `R` partitions, partition `key mod R`. Reducer `j` takes partition `j` from every map task and merges them. Each reducer returns its totals (groups, trips, and the three sums over every group) and its 10 groups with the most trips, ties broken by the smaller key. The driver adds the totals and merges the top-10s. `R` is `SHUFFLE_REDUCERS`, default 16. Partitions stay where their map task made them, and each reducer fetches its partitions from there; nothing but the reducers' small answers reaches the driver.

**The answer**, printed by each framework:

```
ANSWER zone_hours <groups> <trips> <sum_speed> <sum_tip_ratio> <sum_fare>
TOP <rank> <key> <pu> <do> <hour> <n> <mean_speed> <mean_tip_ratio>
```

Groups, trips, and the top 10's keys and counts must match exactly between frameworks and against one process; sums and means to 1e-9 relative, since the order sums are added in differs.

## As a flow

[deploy/shuffle_flow.mojo](../../deploy/shuffle_flow.mojo) is the same group-by written as a dista flow, `Flow[Read[ScanGroups], Partition[SplitZones, PARTS], Reduce[MergeZones]]`, with the hand-written version's row code (`deploy/zone_hours.mojo`, which both import). Each data file is an input. Its stream reads the file a batch at a time into running totals per key and puts one item per batch, the groups of that batch's keys with the file's totals so far. Once a file's items are all read, its partition task keeps each key's last totals, which are the file's, and splits them into `PARTS` pieces by `key mod PARTS`. Reducer `j` is the hand-written reducer, on piece `j` of every file in file order. Running totals keep the sums added in the hand-written map task's order, so the flow's answer is the hand-written version's to the last bit.

On the local table a file is 3 or 4 batches, and its items, which its partition task gathers, are 12.2 to 17.2 MB (14.7 MB on average, 352 MB over the 24 files). The pieces are 166 MB in all, about 10.4 MB per partition with `PARTS` 16.

`PARTS` is fixed when the program is built, `-D SHUFFLE_PARTS=<n>` (default 16), since a `Partition`'s part count is a compile-time parameter its split function shares. `pixi run -e data build-shuffle` builds `build/shuffle-flow-16` and `build/shuffle-flow-64`, and `build/shuffle`; `SHUFFLE_PARTS="16 32" pixi run -e data build-shuffle` builds other sizes. `SHUFFLE_REDUCERS`, if set, must equal the binary's `PARTS`.

It takes the same variables and prints the same `ANSWER`, `TOP` and `TIME zone_hours <pass> <ms>` lines. With `TAXI_MODE=both` it checks its first pass against one process and also against the hand-written shuffle, run on the same workers with `PARTS` reducers (`TIME zone_hours_by_hand 1 <ms>`), printing for each a `DIFF` line: the largest relative difference of the sums, and whether they are bit-identical. After the last pass it prints the flow's stats, as `STATS zone_hours ...`: per operator (the read, the partition tasks, the reducers) the tasks submitted and finished, a read's finished being the items read, and the inputs read again, then the encoded bytes of each partition's pieces.

The read opens a stream on every slot, since its next operator is the `Partition`, whose tasks start only once a file's stream has ended (until PR 5 of the plan a flow's read always left one slot free). The `Partition`'s budget, its tasks in flight and the files waiting for one, is 64, `-D SHUFFLE_SPLITS=<n>` when building: while it is full the read opens no stream, and the operator's default of 4 left slots idle ("Results" below).

## Running it

| Variable | Meaning | Default |
|---|---|---|
| `TAXI_METADATA` | the table's metadata location, `file://` or `s3://` | required |
| `SHUFFLE_REDUCERS` | reduce tasks, `R`; for the flow, its built `PARTS` or unset | 16 |
| `TAXI_PASSES` | distributed runs; each prints `TIME zone_hours <pass> <ms>`, and later passes are checked against the first | 1 |
| `TAXI_MODE` | `both`: pass 1 is checked against the same query in one process; `distributed`; `local`: one process only | `both` |
| `SHUFFLE_WORKERS` | dista's local workers; a local Ray's CPUs | 4; Ray: one per core |
| `TAXI_THREADS` | threads for the one-process run. dista: with more than one, each thread reads whole files into its own arrays, which are added up at the end; Ray: pyarrow's CPU threads | one per core |

dista's also takes `TAXI_PREFIX` and `TAXI_ROOT`, as `deploy/taxi.mojo` does.

```
pixi run -e data build-shuffle                       # build/shuffle, build/shuffle-flow-16 and -64
TAXI_METADATA=... pixi run -e data ./build/shuffle    # dista, 4 local workers
TAXI_METADATA=... pixi run -e data ./build/shuffle-flow-16   # the flow, 16 partitions
TAXI_METADATA=... python bench/ray/shuffle_ray.py    # Ray, a local Ray; PYTHONPATH has taxibench and bench/ray
tests/kind_taxi.sh                                   # dista on kind: the taxi queries, then this
RAY_SCRIPT=shuffle_ray.py bench/ray/run_kind.sh      # Ray on kind
JOB=shuffle bench/cloud/bench matrix                 # both on AWS, 3, 6 and 12 nodes
JOB=shuffle bench/cloud/bench local                  # both in one process on AWS
```

Both give the same answer on the local table: 589,165 groups, 76,833,462 trips, the same top 10, and sums equal to about 1e-15. There's no Rust version: its reference has no way for workers to fetch from each other, and a shuffle through the driver wouldn't measure the same thing.

## Results: the flow, the hand-written version and Ray on `sai` (2026-11-29)

The gate of the plan "Keyed partitions in flows" (DESIGN.md, PR 5): the same group-by three ways on one machine, `sai` (AMD Threadripper 1900X, 8 cores and 16 threads, 63 GiB, Ubuntu 24.04), over the local taxi table, 24 files. Every row, with its command, commit and load average, is in [results/2026-11-29-sai/runs.tsv](results/2026-11-29-sai/runs.tsv), each run's output and memory samples in `logs/`, the machine and versions in `meta.txt`. `python bench/shuffle/summarize.py results/2026-11-29-sai/runs.tsv` prints the tables below from it.

**Time**, in ms, the bench's three passes in one process (`TIME zone_hours`), then the best and the median. One slot per worker; Ray has as many CPUs as dista has workers. The flow is the bench as built now: the read on every slot and a `Partition` budget of 64 (the `both` runs below).

| Workers | PARTS | flow, 3 passes | best | median | hand-written, 3 passes | best | median | Ray, 3 passes | best | median |
|---|---|---|---|---|---|---|---|---|---|---|
| 8 | 16 | 2507 2171 2094 | 2094 | 2171 | 1933 1741 1728 | 1728 | 1741 | 7064 6451 6444 | 6444 | 6451 |
| 8 | 64 | 2302 2088 2106 | 2088 | 2106 | 1938 1711 1691 | 1691 | 1711 | 7415 6895 6827 | 6827 | 6895 |
| 16 | 16 | 2053 1863 1871 | 1863 | 1871 | 1759 1545 1547 | 1545 | 1547 | 7490 6564 6615 | 6564 | 6615 |
| 16 | 64 | 2034 1880 1833 | 1833 | 1880 | 1763 1527 1556 | 1527 | 1556 | 7899 7002 6874 | 6874 | 7002 |

**Peak memory**, in MB: the largest sum of PSS over the job's processes (the driver, and the head and workers it forks, or Ray's driver, raylet, GCS and workers), sampled every 0.1 s over the whole run; and the largest growth of `/dev/shm`, where dista's node store and Ray's object store live.

| Workers | PARTS | flow PSS | hand-written PSS | Ray PSS | flow / hand-written | flow `/dev/shm` | hand-written `/dev/shm` | Ray `/dev/shm` |
|---|---|---|---|---|---|---|---|---|
| 8 | 16 | 3,209 | 3,057 | 4,346 | 1.05 | 263 | 154 | 166 |
| 8 | 64 | 3,193 | 3,054 | 4,540 | 1.05 | 268 | 156 | 107 |
| 16 | 16 | 6,091 | 5,695 | 7,495 | 1.07 | 253 | 167 | 166 |
| 16 | 64 | 6,073 | 5,749 | 7,608 | 1.06 | 260 | 150 | 107 |

A dista worker peaks at about 400 to 430 MB, the flow's and the hand-written version's alike, and keeps it to the end (freed memory stays resident), so the sum grows with the workers. The flow's store holds more than the hand-written version's at its peak: the streams' items (14.7 MB a file) wait there for their partition task as well as the pieces.

### The bars

| Bar | Verdict |
|---|---|
| Every answer exact | **Passed.** Every run's `ANSWER` and `TOP` lines are within 1e-9 of one process's (largest difference 9.4e-14 at 16 partitions, 9.9e-14 at 64; Ray's 9.7e-14 and 9.8e-14), and every flow run's are the hand-written version's to the last bit, at both partition counts. |
| The flow within 15% of the hand-written time | **Failed**, in both configurations. As built now, the flow's median pass is 1.21 to 1.25 times the hand-written version's (best passes 1.20 to 1.24). With dista's defaults (the operator's budget of 4) it is 1.23 to 1.40 times; before PR 5's change, 1.30 to 1.34. |
| No slower than Ray | **Passed.** The flow takes 0.27 to 0.34 of Ray's median time. |
| Peak memory within 10% of the hand-written version's | **Passed.** 1.05 to 1.07 times as built; 1.02 to 1.05 before. |
| Memory bounded with a small store | **Passed** (below). |

### What the gap was, and what closed part of it

Four builds of the flow, each at 8 and 16 workers, PARTS 16 and 64: as merged in PR 4 (`before`), with the read on every slot (`cap`, the change to `dista.flow` in this PR), with a `Partition` budget of 64 and the old read (`budget`, built from the earlier `src`), and both (`both`, the bench now). The flow's median pass in ms, its ratio to the hand-written version's median from the same set of runs (for `budget`, which ran no hand-written speed runs, from `before`'s), and its peak PSS in MB:

| Workers | PARTS | before | cap | budget | both | hand-written (before / cap / both) |
|---|---|---|---|---|---|---|
| 8 | 16 | 2317 (1.34), 3,187 | 2180 (1.25), 3,157 | 2231 (1.29), 3,152 | 2171 (1.25), 3,209 | 1724 / 1750 / 1741 |
| 8 | 64 | 2255 (1.30), 3,127 | 2144 (1.23), 3,194 | 2231 (1.29), 3,109 | 2106 (1.23), 3,193 | 1736 / 1743 / 1711 |
| 16 | 16 | 2045 (1.30), 5,752 | 2140 (1.36), 5,516 | 1889 (1.20), 5,909 | 1871 (1.21), 6,091 | 1575 / 1575 / 1547 |
| 16 | 64 | 2075 (1.34), 5,811 | 2142 (1.40), 5,535 | 1867 (1.21), 5,961 | 1880 (1.21), 6,073 | 1548 / 1531 / 1556 |

The timelines (`TAXI_TIMELINE`, summarised by `timeline.py` in `results/2026-11-29-sai/timelines-*.tsv`, second pass) show why:

- **The reserved slot.** Before, the read ran at most 7 streams on 8 workers and 15 on 16, where the hand-written version ran 8 and 16 map tasks. At 8 workers that is an extra wave of reads, and giving the slot back (`cap`) saves 5 to 6%.
- **The `Partition`'s budget of 4.** While 4 files are being split or waiting to be, the read opens no stream. The streams of the first wave end close together, so the next wave waits on the partition tasks: at 16 workers, before, the first 15 streams ended between 790 and 1185 ms, 4 new streams had opened by 1030 ms and the next 5 opened only at 1292 ms, with slots idle in between. On average 10.75 streams ran at once, against 12.56 map tasks. A budget of 64 (`budget`, `both`) lets the slots decide: 12.92 at once, and 16 workers 8 to 10% faster. With the budget of 4, giving the slot back makes 16 workers slower (`cap`, 1.36 and 1.40): a partition task then waits for a stream to end before it runs, and the read waits for it longer.
- **What is left**, about 20%, is the flow's own work. Its streams take 10 to 13% more slot time than the hand-written map tasks (13.6 s against 12.3 s at 8 workers, 22.3 s against 19.6 s at 16, `both`), since each batch's groups are built, encoded and stored as an item, and the partition tasks add 1.3 to 1.9 s of slot time, 53 to 78 ms a file, decoding a file's items and encoding its pieces. That is the gather the plan's bars name: a stream that put one item per file, as the map task returns one result, would separate it from the executor's cost; it isn't measured here.

### The small store

The flow at PARTS 16 on 8 workers with `DISTA_STORE_BYTES=5000000` (5 MB per worker, a quarter of a worker's share of the pieces), one run of 3 passes per build:

| Build | Passes, ms | Peak PSS, MB | Largest worker, MB | Store at its peak | Spilled at the peak | Left afterwards |
|---|---|---|---|---|---|---|
| before | 2537 2243 2289 | 3,122 | 425 | 71 files, 36.7 MB | 308 files, 190.1 MB | none |
| both | 2348 2070 2083 | 3,197 | 419 | 50 files, 37.7 MB | 334 files, 211.2 MB | none |

Each is exact, and bit-identical to the hand-written version. The store stays under its limit (8 workers × 5 MB = 40 MB), against 230 to 263 MB with no limit; most pieces and items go to the spill directory; the largest worker is no bigger than with no limit (416 to 427 MB) or than the hand-written version's (391 to 422 MB at 8 workers, PARTS 16); and the store and spill directories are empty after the run. The `cap` and `budget` builds' small-store runs are in `runs.tsv` too, with the same picture.

### How the runs were made

- `sh bench/shuffle/runs.sh RESULTS [part...]` ran them one after another, each through `bench/shuffle/run.py`, which runs one program, samples its process tree (`bench/runlib.py`, shared with `bench/embed/run.py`) and appends a row to `runs.tsv`. The parts: `ref` (one process's answer, `build/shuffle` with `TAXI_MODE=local`), `check` (`TAXI_MODE=both`, one pass of each system: the programs' own checks against one process, and the flow's against the hand-written shuffle), `speed`, `timeline` and `small`, then again for each later build with `TAG` and `FLOW_EXE` set.
- Speed runs are `TAXI_MODE=distributed`, so no one-process scan is in their time or memory. The runner checks each run's answer lines against one process's by the bench's rules, and the dista runs' against the hand-written version's text (each prints a `Float64` as its shortest round trip, so equal text is equal bits).
- Before each run the script waited for the 1-minute load average to fall below 1; every run started below 1.00. Nothing else ran on `sai`: `uptime.txt` has its load and busiest processes at each sequence's start and end. Nothing was pinned, as the hand-written bench pins nothing.
- dista: the CI data job's sibling checkouts at its revisions, Mojo 1.3.0.dev2026112605. Each run had a store of its own in `/dev/shm` and a spill directory of its own; no run left a file in either, or a process behind.
- Ray: a venv with the versions of `bench/ray/Dockerfile` (Ray 2.59.0, PyIceberg 0.11.1, NumPy 2.3.4, pyarrow 26.0.1), a local Ray with `num_cpus` the workers (`SHUFFLE_WORKERS`), and `TAXI_THREADS=1`, one pyarrow thread per task, as the cloud bench runs Ray's workers and as a dista task reads.
- The table was built on `sai` by taxibench's `scripts/load.sh`, not copied, so its files are named by paths there; its answer is the Mac's (589,165 groups, 76,833,462 trips).
- The `commit` column says `+dirty` for every row because the runner counted the untracked results folder it was writing; the only changes were those files (`runlib.commit` now ignores untracked files). The `budget` rows' commit is 7294421, but their binaries were built from d9067a1's `src/`, as their command's `--exe` path (`build/shuffle-flow-<n>-budget`) says.

### Like for like, and not

- The three run the same query on the same files, with the same workers and partitions, and each worker reads one file at a time.
- The row code is not the same: dista's is Mojo over Arrow batches, Ray's NumPy over pyarrow, so the 3 to 4 times between dista and Ray is mostly the language and libraries, not the frameworks' shuffles.
- Memory is PSS for every process, so shared pages count once. Ray's object store is a shared mapping that counts in PSS only as far as its pages are mapped, and dista's node store files count only while a process maps them; the `/dev/shm` column shows both stores' size beside it.
- Ray's first pass includes starting its worker processes, which dista does before the first pass; its best pass leaves that out.

### Not measured

- One machine only: no run across hosts or on a cluster. Pieces are mapped on the same host. Across hosts a reducer fetches each of its pieces from the worker that made it: on AWS's table (416 files) that is about 416 small fetches per reducer, which PR 3 flagged and this gate doesn't measure.
- The 64-partition runs make 1,536 pieces; the AWS size's 39,936 aren't tried.
- A flow with a budget of 64 holds at most every file's items at once: here the store's peak grew from 230 to 263 MB at 8 workers; on a larger table it would be bounded by the read's streams plus the budget, in files.
