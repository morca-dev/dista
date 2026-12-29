# dista

[![Used by](https://mojourney.dev/badge/morca-dev/dista/used-by.svg)](https://mojourney.dev/repos/morca-dev/dista#used-by) [![Mojo version](https://mojourney.dev/badge/morca-dev/dista/mojo.svg)](https://mojourney.dev/repos/morca-dev/dista)

A distributed task framework for Mojo: mark a function remote, call it, and the work runs across a cluster. Every node runs the same compiled binary, and data moves between tasks as Arrow.

```mojo
from dista import ObjectRef, Runtime, Task

def square(x: Int) -> Int:
    return x * x

comptime Square = Task[Int, Int, square]

def main() raises:
    var rt = Runtime[Square](workers=4)
    var refs = List[ObjectRef[Int]]()
    for i in range(1000):
        refs.append(rt.remote[Square](i))
    var total = 0
    for r in refs:
        total += rt.take(r)  # get and release: read once, then freed
    print(total)  # 332833500
```

**Status: phase 4's gate passes.** The taxi queries on a 3-node kind cluster finish exact with a worker pod killed mid-run, its tasks run again elsewhere ([tests/kind_taxi.sh](tests/kind_taxi.sh)). A worker that Kubernetes stops drains instead of dying, so a cluster can shrink mid-job. dista creates no pods: Kubernetes or [orca](https://github.com/magmalake/orca.mojo) does ([DESIGN.md](DESIGN.md#kubernetes-dista-and-orca)). One binary runs as driver, head or worker, chosen by environment. Run it on its own and it forks a head and workers on one machine; point it at a head and it joins a cluster:

```
DISTA_ROLE=head DISTA_PORT=6390 ./app                  # the head
DISTA_ROLE=worker DISTA_HEAD=headhost:6390 ./app       # once per worker
DISTA_HEAD=headhost:6390 ./app                         # the driver
```

What works today:
- **Up to three arguments:** `Task2` and `Task3` take two and three, as `rt.remote[T](a, b)` and `rt.remote[T](a, b, c)` ([tests/test_arity.mojo](tests/test_arity.mojo)); more travel as a struct.
- **Arguments and results:** scalars, `String`, plain structs of those, `Seq[T]` lists, types that implement `Codec`, and arrow-mlake `RecordBatch`es, which travel as Arrow IPC streams.
- **Results feeding tasks:** a task can take another task's `ObjectRef`, or gather a list of them into a `Seq`, as in [examples/mapreduce.mojo](examples/mapreduce.mojo).
- **Freeing results:** a result stays in the driver, at the head and on its worker until its ref is released. `rt.take(r)` reads it and releases it, the way to read a result used once; `rt.get(r)` keeps it, for reading again, until `rt.release(r)`. `dista status` shows how many objects each driver holds, and the head logs a driver holding more than `DISTA_WARN_HELD` (default 100,000) ([tests/test_take.mojo](tests/test_take.mojo)).
- **Giving up on work:** `rt.cancel(ref)` drops a task that hasn't run and discards the result of one that's running; `get` then raises `cancelled`. `rt.get(ref, timeout=s)` raises an error starting `timed out` after `s` seconds, leaving the ref valid. A driver that disconnects takes its queued and waiting tasks with it ([tests/test_cancel.mojo](tests/test_cancel.mojo)).
- **Waiting for any:** `rt.wait(refs, count=1, timeout=s)` returns the positions of the refs whose tasks have finished, as soon as `count` have or the timeout passes, without reading or releasing anything. `rt.wait(ids)` takes object ids (`ref.id`), for refs of several result types ([tests/test_wait.mojo](tests/test_wait.mojo)).
- **Streams:** a `TaskStream` hands over each item as it makes it: its function calls `out.put(x)` on an `Emit[X]`, and `rt.stream[T](arg)` returns a `StreamRef` that `rt.next(s)` reads in order, each item an object of its own, until it returns None or raises the task's error after the items made before it. `rt.wait` on `s.next_id()` picks the stream that has an item. `put` blocks while `window` items (default 16; 0, never) are unread, so a stream nobody reads stops there; a one-slot worker keeps serving its results meanwhile. `rt.cancel(s)`, `rt.release(s)` before the end, or the driver leaving makes the task's next `put` raise `cancelled` ([tests/test_stream.mojo](tests/test_stream.mojo)). `rt.stream[T](ref)` runs one on another task's result. A stream whose worker goes away before any item was answered runs again elsewhere; after one, its end fails, as does a stream cut by a head restart, which the driver doesn't resubmit ([tests/stream_loss.sh](tests/stream_loss.sh), [tests/head_restart.sh](tests/head_restart.sh)).
- **Flows:** `dista.flow` runs a chain of operators over batches from the driver, `Flow[Read[ScanFile], Map[Tokenize], Map[Append]]`: each input is read by a stream and each item goes through every `Map` as a task, with a budget per operator that stops the read when the operators are full. `Flow.run(rt, inputs)` returns every result by input and in the read's order, and `Flow.start` returns a run whose `next` hands out each input as it finishes. A task's or a stream's error cancels the flow, frees what it held and names the operator and the input ([tests/test_flow.mojo](tests/test_flow.mojo)). A `Partition` and a `Reduce` after it make a keyed shuffle such as a group-by: each input's batches are split into `parts` pieces by key in one task, and once every input's pieces exist, reducer `j` merges piece `j` of every input in input order, so the results come by partition and their sums are the same on every run ([tests/test_flow_partition.mojo](tests/test_flow_partition.mojo)). A worker lost before that barrier reads the inputs whose pieces it held again; one lost after it fails the flow with a message naming the operator and the partition, and `run.stats()` gives each partition's bytes ([tests/flow_loss.sh](tests/flow_loss.sh)).
- **Errors:** a task that raises re-raises in `get` and `take`. A worker that dies has its tasks run again elsewhere, up to `DISTA_TASK_RETRIES` times; the results it held are lost, and a task that needs one fails, naming it. A worker whose host freezes or drops off the network is noticed by TCP keepalive within about 25 s (`DISTA_KEEPALIVE_SECONDS`), and `DISTA_TASK_TIMEOUT` fails a task that runs too long, however its worker stalls.
- **Draining:** a worker sent SIGTERM, as Kubernetes stops a pod, finishes its tasks while the others adopt its results and its actor, restored from a checkpoint, then leaves: nothing fails or runs again ([tests/drain.sh](tests/drain.sh)). `DISTA_DRAIN_SECONDS` (default 25) bounds it.
- **State on a worker:** a `StatefulTask[S, A, R, new, f]` is a task whose function also gets a state that each worker builds once with `new`, such as a model, and keeps for every call it runs; its calls on one worker run one at a time, and a flow runs one as `MapWith` ([tests/test_stateful.mojo](tests/test_stateful.mojo)).
- **Several tasks per worker:** `DISTA_WORKER_SLOTS=N` (0 for one per core) runs up to N tasks at once on a worker's threads, while it keeps serving its results; the default, 1, runs one at a time. N slots hold N tasks' inputs and results, and tasks must be thread-safe ([tests/test_slots.mojo](tests/test_slots.mojo)).
- **Threads in tasks:** local mode forks its workers, and a task that calls `max.algorithm.parallelize` hangs or crashes in a forked process. `Runtime(workers=4, spawn=True)` starts them as new processes of the program instead, where it works. `main` then runs again in each worker, up to its first `Runtime`, as it does in a cluster, and the program has to be built (`mojo build`) ([tests/test_spawn.mojo](tests/test_spawn.mojo)).
- **Worker groups:** a task type with `group="gpu"` (`Task`, `Task2`, `Task3`, `TaskWith`, `TaskMany`, `TaskStream`, `StatefulTask`) runs only on workers started with `DISTA_GROUP=gpu`, and a task without one only on workers without one. In local mode, `Runtime(workers=4, groups="gpu=1")` forks a worker of group `gpu` beside the four; a task of a group with no worker fails there at once, and waits in a cluster. `dista status` shows each worker's group ([tests/test_groups.mojo](tests/test_groups.mojo)). An `Actor` with `group=` is placed, restored and moved only on workers of its group, and `dista drain` refuses the last worker of a group while tasks of it are queued. `dista status --json` and the head's `/metrics` count each group's workers, slots and tasks (`groups`, `dista_group_*{group=...}`), and `dista scale --once --group gpu` decides for one group alone ([tests/autoscale.sh](tests/autoscale.sh) `groups`).
- **Sizing from the grant:** `DISTA_WORKER_SLOTS=auto` takes a worker's slots from the run's grant (`MORCA_GRANT_CPUS`, shared by a local run's workers) and runs only the tasks that fit the grant's `MORCA_GRANT_MEMORY_MB` (each at `DISTA_TASK_MEMORY_MB`, or what its footprint shows): the rest wait at the head for a worker with room, and the store spills at half of it. It starts at one task in flight and raises the count while throughput rises, backing off on memory pressure, spills or slower tasks, and learns what a task takes from the ones that ran alone, so no size need be given ([tests/test_sizing.mojo](tests/test_sizing.mojo)).
- **Large results stay on the worker that made them.** On the same host other processes map them from shared memory; across hosts they fetch them directly from that worker. Small ones come back through the head, except a `TaskMany`'s with `rt.remote_many(..., keep_on_worker=True)`, as a flow's `Partition` submits its own: those stay on their worker too, and spill, so a shuffle's many small pieces aren't held by the head ([tests/test_partition_keep.mojo](tests/test_partition_keep.mojo)).
- **Spilling:** past `DISTA_STORE_BYTES` of results, or when the store is full, a worker writes the rest to `DISTA_SPILL_DIR` on disk, and readers map or fetch them as before ([tests/test_spill.mojo](tests/test_spill.mojo)).
- **Data-aware scheduling:** a task goes to the node holding most of its inputs' bytes, unless that node has no worker free ([tests/locality.sh](tests/locality.sh)).
- **A preferred worker or node:** `rt.remote[T](arg, prefer=w)` and `rt.stream[T](arg, prefer=w)` ask for worker `w`, an `ip:port` from `rt.workers()`, or a node by its name. The head runs the task there while that worker has a slot free, and places it as usual when it hasn't, or is gone or unknown: a preference, never a pin, so the task never waits or fails for it. It ranks above the inputs' node. A head older than this ignores it ([tests/test_prefer.mojo](tests/test_prefer.mojo)).
- **Speed:** small tasks cost about 6 µs each.
- **Backpressure:** past `DISTA_MAX_QUEUED` tasks (default 100,000) or `DISTA_MAX_QUEUED_BYTES` of arguments (default 1 GiB) waiting at the head, `remote` blocks until workers catch up; past `DISTA_MAX_DRIVER_BUFFER` bytes of results waiting for a driver that isn't reading, its tasks wait ([tests/test_admission.mojo](tests/test_admission.mojo)).
- **Kubernetes:** one image for every role, and manifests for a head and workers, in [deploy/](deploy). CI runs a smoke test on a 3-node kind cluster.
- **Parquet:** tasks can read row groups with parquet.mojo and hand them to other tasks as batches ([tests/test_parquet_tasks.mojo](tests/test_parquet_tasks.mojo)).
- **Iceberg:** a scan planned by iceberg.mojo runs as one task per data file, deletes and filters included, and returns what a local scan returns ([tests/test_iceberg_scan.mojo](tests/test_iceberg_scan.mojo)). [examples/iceberg](examples/iceberg/README.md) groups the planned files into splits of similar size, reads each split as a stream of record batches, and hands the batches to the driver or to next tasks one at a time.
- **Actors:** state on a worker of its own, with methods called in order, from the driver, from tasks or from other actors ([tests/test_actors.mojo](tests/test_actors.mojo)). An actor whose worker dies comes back on another one, from its last checkpoint if it has one (`checkpoint_every`, `rt.checkpoint`, written to `DISTA_CHECKPOINT_URI`, a directory or `s3://`), with the calls since run again. On kind, deleting the actor's pod mid-run leaves the count exact. Actors survive a head restart too: the new head restores them from their newest checkpoint, and their callers resend the calls since.
- **Shuffles:** a `TaskMany` returns several results, each its own object (`rt.remote_many[T](arg, n)`, or on other tasks' results, `rt.remote_many[T](refs, n)`), and a `TaskWith` takes a value beside a list of results (`rt.remote[T](j, refs)`): a map task's partitions and a reducer's inputs ([tests/test_shuffle.mojo](tests/test_shuffle.mojo)).
- **The `dista` command:** `dista head` is a head for any program, serving several at once; `dista status` (`--json` for an autoscaler), `dista drain <ip:port>`, `dista scale --once`, `dista timeline -o trace.json` and `dista stop` look at, shrink or shut down a running cluster. Build it with `pixi run cli`.
- **Metrics:** with `DISTA_METRICS_PORT` set, the head and every worker serve Prometheus metrics at `/metrics`: tasks by outcome, task durations, queue depth, objects held, actors and checkpoints. The kind manifests turn it on at 9090.

## Install

dista is on [Mojo Forge](https://forge.mojolang.org), for macOS (Apple
silicon) and Linux (x86-64):

```sh
pixi init app -c conda-forge -c https://conda.modular.com/max -c https://forge.mojolang.org && cd app
pixi add "mojo-compiler==1.3.0" "https://forge.mojolang.org::dista"
```

Then `from dista import Runtime, Task` as above. Build your program once and
run the same binary as the head, the workers and the driver.

## More

- [CHANGELOG.md](CHANGELOG.md): what each release changed.
- [VISION.md](VISION.md): what dista is for, its principles and phases.
- [DESIGN.md](DESIGN.md): how it works, and what was verified while writing it.

```
pixi run test               # codec, frame, runtime and cluster tests, Mojo 1.3.0
pixi run -e data test-data    # tasks over Parquet and Iceberg; needs those tins and their siblings checked out next door
pixi run bench              # task throughput
pixi run test-kind          # the smoke test on a kind cluster (needs docker, kind, kubectl)
pixi run -e fmt fmt         # mojo format
```

Part of [magmalake](https://github.com/magmalake). Apache-2.0.
