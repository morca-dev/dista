# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.11.1] - 2026-12-31

### Changed

- Pins objectstore-mojo 0.8.3, whose TLS comes from the
  [`tls`](https://github.com/magmalake/tls.mojo) package.

## [0.11.0] - 2026-12-29

### Added

- `Runtime(workers=4, spawn=True)` starts local mode's workers as new processes
  of the program instead of forking them, so their tasks can call
  `max.algorithm.parallelize`. In a forked worker, still the default, it hangs
  or crashes (#171). The program's `main` runs again in each spawned worker, up
  to its first `Runtime`.

## [0.10.1] - 2026-12-27

### Changed

- Calls C through the [`libc`](https://github.com/magmalake/libc.mojo) package,
  as its dependencies do. Mojo accepts one signature per C function in a
  program, and dista's are now `libc`'s: a program that also declares the
  socket functions as Mosaad-M/tcp does no longer builds.
- Pins objectstore-mojo 0.8.2, arrow-mlake-mojo 0.5.4, threads-mojo 0.8.0, memory-region-mojo 0.2.7, postgres-mojo 0.4.7, brotli-mojo 0.3.1.

## [0.10.0] - 2026-12-26

### Changed

- Pins objectstore-mojo 0.8.1, which no longer uses libcurl. `http_proxy` and
  the other proxy variables are no longer read.

## [0.9.7] - 2026-12-25

### Changed

- Pins arrow-mlake-mojo 0.5.3, brotli-mojo 0.2.6, lz4-mojo 0.2.6, memory-region-mojo 0.2.6, sqlite-mojo 0.4.6.

## [0.9.6] - 2026-12-24

### Changed

- Pins zstd-mojo 0.4.5, objectstore-mojo 0.7.2.

## [0.9.5] - 2026-12-24

### Changed

- Pins threads-mojo 0.7.6, postgres-mojo 0.4.6.

## [0.9.4] - 2026-12-21

### Changed

- Builds with pixi-build-mojo 0.3, pinned to `0.3.*`. The package stays a
  precompiled `.mojoc` (`pkg.format = "precompiled"`); 0.3 would otherwise
  ship the sources as a noarch package and reject `pkg.extra-args`.
- Pins memory-region-mojo 0.2.5, arrow-mlake-mojo 0.5.2, objectstore-mojo 0.7.1, threads-mojo 0.7.5, zstd-mojo 0.4.4, lz4-mojo 0.2.5, brotli-mojo 0.2.5, sqlite-mojo 0.4.5, postgres-mojo 0.4.5 and encoder-mojo 0.2.5, the releases that build with pixi-build-mojo 0.3.

## [0.9.3] - 2026-12-21

### Changed

- Pins objectstore-mojo 0.7.0.

## [0.9.2] - 2026-12-20

### Changed

- objectstore-mojo 0.6.2: libcurl connections stay open when their thread exits,
  and requests use HTTP/1.1 only, so a batch spreads over its connections.

## [0.9.1] - 2026-12-19

### Changed

- Pins arrow-mlake-mojo 0.5.1, brotli-mojo 0.2.4, encoder-mojo 0.2.4, lz4-mojo 0.2.4, memory-region-mojo 0.2.4, mozz_mlake 0.2.7, objectstore-mojo 0.6.1, postgres-mojo 0.4.4, sqlite-mojo 0.4.4, threads-mojo 0.7.4, zstd-mojo 0.4.3.

## [0.9.0] - 2026-12-07

### Added

- **`examples/iceberg`:** distributed Iceberg scans by splits of similar size, each read as a stream of batches, with a test and a benchmark (`pixi run -e data bench-iceberg-scan`).
- **A preferred worker or node:** `prefer=` on `rt.remote` and `rt.stream`, honoured while that worker has a slot free; the Iceberg scan example places splits with it.

## [0.8.1] - 2026-12-02

### Changed

- Pins arrow-mlake-mojo 0.4.3, brotli-mojo 0.2.3, encoder-mojo 0.2.3, lz4-mojo 0.2.3, memory-region-mojo 0.2.3, mozz_mlake 0.2.6, objectstore-mojo 0.5.3, postgres-mojo 0.4.3, sqlite-mojo 0.4.3, threads-mojo 0.7.3, zstd-mojo 0.4.2.

## [0.8.0] - 2026-11-30

### Added

- **`bench/embed`:** an embedding job as a flow, with its corpus, a stub encoder and a single-process check, in a new `embed` environment (`pixi run -e embed bench-embed`).
- **`bench/embed`:** the same job on Ray Data (`pixi run -e ray bench-embed-ray`), and `bench-embed check`, which checks any output directory.
- **Keyed partitions in flows:** `dista.flow`'s `Partition` and `Reduce` run a shuffle, such as a group-by, inside a flow, with results by partition; `partition_of` is a stable hash to split by, and `WithLike` names a `TaskWith`'s element type as `Elem`.
- **Losses in a flow's shuffle:** a worker lost before a `Partition`'s barrier reads the inputs whose pieces it held again; one lost after it fails the flow naming the operator and the partition; `FlowStats.partition_bytes` gives each partition's bytes (from the new `Client.size_of`); a restarted head keeps every result of a re-sent `TaskMany` a rejoining worker had made, not only its first.
- **A `Partition`'s pieces stay on their workers** whatever their size, in the store and spilling past it, not in the head's memory: `remote_many(..., keep_on_worker=True)`, which a flow's `Partition` sets.
- **`deploy/shuffle_flow.mojo`:** the shuffle benchmark's group-by as a flow, with the hand-written version's answer to the last bit (`pixi run -e data build-shuffle`).

### Changed

- `ManyLike.Part` is `Movable & Deinitable`.
- A flow whose read feeds its `Partition` opens a stream on every slot of the read's group, rather than leaving one free.

## [0.7.0] - 2026-11-27

### Added

- **`rt.wait(refs, count, timeout)`** returns which of several refs have finished, without reading them; `rt.wait(ids)` takes object ids, for refs of several result types.
- **`TaskStream`**, `rt.stream` and `rt.next`: a task hands over each result as it makes it, each an object of its own.
- **A stream's window and cancelling:** `put` waits while `window` items are unread, and `rt.cancel(s)`, `rt.release(s)` or a departed driver makes it raise `cancelled`.
- **Worker groups:** `group=` on a task's type runs it only on workers with that `DISTA_GROUP`; local mode forks them with `Runtime(groups="gpu=1")`.
- **Actors in worker groups:** an `Actor` with `group=` is placed, restored and moved only on workers of its group, and `dista drain` refuses the last worker of a group with tasks of it queued.
- **Demand per worker group:** `dista status --json` has a `groups` list, `/metrics` has `dista_group_*` gauges labelled by group, and `dista scale --once --group NAME` decides for one group (`Demand.of`).
- **Streams under failure:** a stream whose worker is lost before any item runs again elsewhere, and after one its end fails; a head restart fails an unfinished stream; `rt.stream` takes another task's result.
- **`StatefulTask`** keeps a state, such as a model, on each worker that runs it, built once by `new`; `dista.flow`'s `MapWith` runs one.
- **Flows:** `dista.flow`'s `Flow`, `Read` and `Map` run a chain of tasks over each input's stream of batches, with a budget per operator, results per input in the read's order, and an error that cancels the flow and names its operator and input.
- **Flows rerun lost inputs:** a loss dista reports (`dista.loss.is_loss`) reads its input again, up to `retries` times, and `run.stats()` counts each operator's work and reruns.

### Fixed

- A driver resuming after a failed send first reads what the old head had sent, so no answer in it is lost.
- A driver tells the head it released a result only once the tasks it submitted on it have settled, so a head restart can't strand them on a freed input.
- The head sends no task to wait behind streams holding all of a worker's slots, and places no actor on a worker running a stream: either would wait for the stream's reader.
- A flow no longer hangs when its read's streams hold every slot the operators after it need: the read opens at most its group's slots less one streams at once, and a group of one slot fails the flow in local mode (#166).

## [0.6.2] - 2026-11-26

### Changed

- Pins arrow-mlake-mojo 0.4.2, brotli-mojo 0.2.2, lz4-mojo 0.2.2, memory-region-mojo 0.2.2, mozz_mlake 0.2.5, objectstore-mojo 0.5.2, postgres-mojo 0.4.2, sqlite-mojo 0.4.2, threads-mojo 0.7.2, zstd-mojo 0.4.0.

## [0.6.1] - 2026-11-25

### Changed

- Pins arrow-mlake-mojo 0.4.1, brotli-mojo 0.2.1, lz4-mojo 0.2.1, memory-region-mojo 0.2.1, mozz_mlake 0.2.4, objectstore-mojo 0.5.1, postgres-mojo 0.4.1, sqlite-mojo 0.4.1, threads-mojo 0.7.1, zstd-mojo 0.3.0.

## [0.6.0] - 2026-11-21

### Changed

- **dista requires Mojo 1.3.0.dev2026111805** (was 1.2.0), one pinned nightly
  for building, testing and every consumer. arrow-mlake-mojo, memory-region-mojo,
  objectstore-mojo and threads-mojo move to their revisions built with it.

## [0.5.2] - 2026-11-17

### Fixed

- dista declares libc's `send`, `recv`, `connect`, `close`, `setsockopt`, `getsockopt`, `poll` and `getaddrinfo` as Mosaad-M/tcp and tls do, so a binary can import both ([#134](https://github.com/morca-dev/dista/issues/134)).

## [0.5.1] - 2026-11-14

### Changed

- arrow-mlake-mojo 0.3.0 (was 0.2.1).

## [0.5.0] - 2026-11-13

### Added

- **Adaptive in flight under `DISTA_WORKER_SLOTS=auto`** ([#123](https://github.com/morca-dev/dista/issues/123)):
  a slow start from one task, back-off on PSI memory pressure, spills or
  slower tasks, and task sizes learned from tasks run alone.
- **`DISTA_WORKER_SLOTS=auto`** ([#123](https://github.com/morca-dev/dista/issues/123)):
  slots and a memory budget from the run's grant (`MORCA_GRANT_CPUS`,
  `MORCA_GRANT_MEMORY_MB`); past the budget, tasks wait at the head.

### Changed

- The head breaks dispatch ties by the most room, then by connection order.

## [0.4.0] - 2026-11-11

### Added

- **A cluster token** ([#124](https://github.com/magmalake/dista.mojo/issues/124)):
  with `DISTA_TOKEN` (or `DISTA_TOKEN_FILE`) set, the head and every worker
  refuse a connection that doesn't open with it. Unset, nothing changes.

## [0.3.0] - 2026-11-05

### Added

- **`DISTA_WORKER_SLOTS`: a worker runs several tasks at once**
  ([#120](https://github.com/magmalake/dista.mojo/issues/120)). With N above
  1 (0 for one per core) a worker runs up to N tasks on threads of its own
  while its event loop keeps serving fetches, inputs and results; the head
  sends it N plus `pipeline - 1` tasks. Default 1: no threads, and the same
  behaviour and hello as before. A dead worker's running tasks all run
  again, cancel, timeouts and drain hold per task, and an actor's calls
  still run one at a time. `/metrics` shows `dista_worker_slots`,
  `dista_worker_tasks_running` and the head's `dista_slots`;
  `dista status --json` each worker's `slots`. N slots hold N tasks' inputs.
  dista now depends on threads-mojo (0.6.1).

## [0.2.2] - 2026-11-04

The merge trains #106 and #109 (#107 large results in part frames, #108
keepalive and `DISTA_TASK_TIMEOUT`, and the purge/cancel fixes), #110 (one
copy per hop on the fetch path), and the S3 multipart fix.

### Changed

- Built against objectstore-mojo 0.4.2 (objectstore-shim 0.2.1), the S3
  multipart fix. The stable, nightly and data environments and the CI
  checkouts pin the same revision.

### Fixed

- **A task fetching an input from a worker that dies fails** with
  `input lost: the worker holding it (<ip:port>) went away`, instead of
  waiting forever. The fetching worker drops the dead connection: it used to
  poll it at 100% CPU, or die of the reset itself
  ([#89](https://github.com/magmalake/dista.mojo/issues/89)).
  `tests/peer_loss.sh` kills a worker while two others fetch from it.
### Added

- **Silent peers are noticed.** Every socket has TCP keepalive: a worker,
  head or driver whose host froze or dropped off the network fails its
  connections after about 25 s (`DISTA_KEEPALIVE_SECONDS`, default 10 s of
  silence, then 3 probes; 0 turns it off). The head then drops the worker
  and runs its tasks again, and a worker rejoins `DISTA_HEAD`, a
  replacement head included. **`DISTA_TASK_TIMEOUT`** (seconds; unset, no
  limit) fails a task still running that long after it was sent, and
  `/metrics` counts them in `dista_tasks_timed_out_total`
  ([#90](https://github.com/magmalake/dista.mojo/issues/90)).
- **`rt.take(ref)`**: `get`, then `release`, for a result read once. A
  small result is decoded from the bytes it drops rather than a copy;
  `rt.take(refs)` takes a list in order. `get` and `release` are unchanged
  ([#98](https://github.com/magmalake/dista.mojo/issues/98)).
- **What each driver holds.** `dista status` prints the objects each driver
  holds, `--json` adds `driver_objects` (driver, held, client), `/metrics`
  adds `dista_driver_held_objects_max`, and the head logs a driver holding
  `DISTA_WARN_HELD` objects (default 100,000; 0, never), and again at each
  doubling.

### Changed

- **Large results are copied once per hop, and served a window at a time.**
  A frame's payload is read straight into a buffer of its own, and the
  driver keeps it as the result instead of copying it. A worker serving a
  fetch sends from its node-store file's mapping, or from memory, 1 MiB at a
  time, instead of copying the whole result into each fetcher's buffer, so
  N fetchers of one result no longer cost N copies. A task's inputs are
  copied once into its arguments, as it starts; a lone fetched input
  becomes them without a copy. `/metrics` adds
  `dista_worker_bytes_copied_total` and `dista_worker_fetch_buffer_bytes`.
  `bench/fetch.mojo` (`pixi run bench-fetch`): 12 readers of a 256 MB
  result over sockets take about half as long, and the largest worker's
  peak memory drops by a third
  ([#95](https://github.com/magmalake/dista.mojo/issues/95)).
- The README, `examples/mapreduce.mojo` and the docstrings read results with
  `take`: the README's loop of `get`s kept every result in the driver and the
  head until the program ended.
### Added

- **`rt.cancel(ref)`** (and a list overload): a task that hasn't run never
  does, and a running one's result is dropped; `get` raises `cancelled`, as
  do tasks waiting on it. An actor call is answered `cancelled` but still
  runs. A new frame, `KIND_CANCEL` (32), carries it.
- **`rt.get(ref, timeout=seconds)`** raises an error starting with `timed
  out` once the timeout passes; the ref stays valid. `get(ref)` is
  unchanged.

### Fixed

- A driver that disconnects no longer leaves its queued and waiting tasks
  to run on the workers: the head drops them (#97).
- **Driver numbers no longer restart at 1 when the head does** (#91). A head
  numbers new drivers from a random start and sends an epoch in its welcome;
  only a driver resuming under its old number claims results the workers
  report, so a new driver can't be handed another job's results. A resuming
  driver whose number this head gave someone else is refused with a reason,
  and its `Client` raises instead of retrying for ever; one that comes back
  before the head noticed its old connection drop replaces it. Results no
  driver comes back for are freed after `DISTA_ORPHAN_SECONDS` (default
  120).
- **The head's ready queue holds only what's queued.** It cleared its list
  only once every task in it had been handed out, so under backpressure,
  with the queue full for a whole job, every task dispatched stayed in
  memory with its arguments, uncounted by `dista_queued_bytes`. A task
  handed out now moves into the running set, and the queue compacts once
  half its list is spent. Dispatch no longer copies a task's arguments
  twice. `bench/fanout.mojo` gains a backpressure run: the head's peak
  memory there went from 176 MB to about 95 MB.
- **Connects time out, and a worker's peer connects don't block it.** A
  worker connects to the peers it fetches from inside its event loop, and
  keeps running tasks and serving fetches meanwhile. After
  `DISTA_PEER_CONNECT_TIMEOUT` seconds (new, default 5) it fails the tasks
  waiting on that peer, as unreachable. Before, a black-holed address
  stalled the whole worker for the kernel's two minutes. A driver's fetch
  waits the same time, `dista status` and the other observers wait
  `DISTA_CONNECT_TIMEOUT`, and each try of `connect_head` waits only for
  what is left of that budget
  ([#94](https://github.com/magmalake/dista.mojo/issues/94)).
  `tests/peer_connect.sh` fills a stopped worker's backlog and fetches from
  it.
- **Results larger than 1 GiB cross hosts.** A fetched result over 64 MiB
  now comes in part frames (new kind 33), which the fetcher assembles into
  one buffer. Before, a result between 1 and 4 GiB was refused as a `bad
  frame length`, and past 4 GiB its u32 length wrapped and garbled the
  connection. A fetch says it takes parts, so an older fetcher still gets
  one result frame, or a clear error if the result doesn't fit. Writing any
  frame too large for the receiver raises at the sender: a task argument
  past 1 GiB fails at `remote`
  ([#93](https://github.com/magmalake/dista.mojo/issues/93)).
### Changed

- **The head loop's cost follows its events.** Waiting tasks are indexed by
  their inputs, so an iteration looks only at the tasks whose inputs just
  settled instead of checking and copying every waiting task: 384 reducers
  gathering 2,000 map outputs finish in 0.07 s instead of 1.1 s
  (`bench/fanout.mojo`, which gains this run). A closed connection's slot
  and buffers are reused and freed, so a long-lived head polled by
  `dista status` no longer scans every connection it ever had. Each
  worker's held bytes are counted as results come and go, not recomputed
  for every `dista status --json`.

## [0.2.1] - 2026-11-03

### Changed

- Built against objectstore-mojo 0.4.1, whose shim is found without
  `CONDA_PREFIX` and raises an Error instead of aborting when missing. The
  stable, nightly and data environments (and the CI checkouts) pin the same
  release revisions of objectstore, zstd, lz4, brotli, sqlite and postgres.

## [0.2.0] - 2026-11-03

Autoscaling: the head reports its demand, a policy decides, and whatever
owns the machines starts and drains workers.

### Added

- **Demand, for autoscaling.** `dista status --json` prints the head's tasks
  ready, waiting for inputs and running, its actors waiting for a worker,
  and each worker's tasks in flight, seconds idle and bytes held. `/metrics`
  adds `dista_tasks_ready`, `dista_tasks_waiting`, `dista_tasks_running` and
  `dista_workers_idle`.
- **`dista.scale`**: `decide(demand, policy, now, pending, short_since)`
  says how many workers to start and which to drain, from
  `Demand.parse(status_json)` and a `Policy` (`min_workers`, which may be 0,
  `max_workers`, `tasks_per_worker`, `up_after`, `idle_before_down`,
  `max_step`). It has no clock or I/O of its own.
- **`dista scale --once`** prints the decision for the head's current
  demand; `tests/autoscale.sh` drives a job from 0 workers to 6 and back to
  0 with it.
- **`dista drain <ip:port>`** drains one worker from an observer, the same
  drain as SIGTERM's, for a provider that can't signal the worker's process.

## [0.1.0] - 2026-11-03

The first release: phases 1 to 4 of [VISION.md](VISION.md). Mojo 1.2.0, and
the 1.3 nightly in CI.

### Added

- **Tasks.** `Task[A, R, f]`, `Task2` and `Task3` declare a function's
  argument and result types; `rt.remote[T](...)` runs it and returns an
  `ObjectRef`, and `rt.get` waits for it. A task can take another's
  `ObjectRef`, gather a list of them into a `Seq`, or take a value beside
  them (`TaskWith`); a `TaskMany` returns several results, each its own
  object. Arguments and results are scalars, strings, plain structs of
  those, `Seq`s, `Codec` types, and arrow-mlake `RecordBatch`es as Arrow IPC.
- **One binary, three roles.** Run alone, a program forks a head and
  workers; with `DISTA_ROLE` and `DISTA_HEAD` it's a cluster's head, worker
  or driver. The `dista` command is a head for any program, and shows
  `status`, writes a `timeline` and `stop`s a cluster.
- **Data on the workers.** Large results stay where they were made: mapped
  from shared memory on the same host, fetched from the worker across
  hosts, and spilled to `DISTA_SPILL_DIR` past `DISTA_STORE_BYTES`. A task
  goes to the node holding most of its inputs' bytes.
- **Actors.** State on a worker of its own, with ordered method calls from
  drivers, tasks and other actors; checkpoints to `DISTA_CHECKPOINT_URI`, a
  directory or `s3://`; restarts from the last checkpoint when their worker
  dies, and restores across a head restart.
- **Failures.** A dead worker's tasks run again elsewhere, up to
  `DISTA_TASK_RETRIES`. A head that restarts gets its state back from its
  workers and drivers. Results lost with a worker aren't rebuilt: the job
  fails, naming them, and an orchestrator such as orca runs it again.
- **Draining.** A worker sent SIGTERM, as Kubernetes stops a pod, finishes
  its tasks while the others adopt its results and its actor, restored from
  a checkpoint, then leaves: nothing fails or runs twice.
- **Backpressure.** Past `DISTA_MAX_QUEUED` tasks or
  `DISTA_MAX_QUEUED_BYTES` of arguments, `remote` blocks until workers catch
  up; past `DISTA_MAX_DRIVER_BUFFER` bytes waiting for a driver that isn't
  reading, its tasks wait.
- **Operations.** Prometheus metrics with `DISTA_METRICS_PORT`, a Chrome
  trace timeline, one container image for every role, and Kubernetes
  manifests for a head StatefulSet and a worker Deployment.
- **Tests** of each: a fuzzer for the head's frames and the codec, chaos
  runs that kill the head at random, and on kind, the NYC taxi queries and a
  shuffle on 3 nodes against one process, with a worker killed and with one
  drained.

[Unreleased]: https://github.com/magmalake/dista.mojo/compare/v0.2.0...HEAD
[0.2.0]: https://github.com/magmalake/dista.mojo/compare/v0.1.0...v0.2.0
[0.1.0]: https://github.com/magmalake/dista.mojo/releases/tag/v0.1.0
