# dista: design

October 31, 2026 · targets stable Mojo 1.2.0

This turns [VISION.md](VISION.md) into a buildable design. It covers phases 1 and 2 in detail and sketches 3 and 4. Everything marked *verified* was compiled and run on Mojo 1.2.0 while writing this.

## Programming model

A remote function is a plain top-level `def`. It's declared once as a task, with its argument and result types spelled out, then called through the task:

```mojo
from dista import Task, Runtime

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
        total += rt.take(r)
```

- **Why declare tasks instead of `remote[square](7)`.** Mojo 1.2 can't infer a function's result type from the function value, so `R` must be written somewhere. The declaration is that place. It's also Ray's shape: `@ray.remote` once, `.remote()` at each call. *Verified.*
- **The function type is `def(A) thin -> R`.** A top-level `def` is a `thin` function; without `thin` the parameter doesn't bind. Argument and result types need `Movable & Deinitable` (1.2 makes destruction explicit for generic types). *Verified.*
- **Up to three arguments.** `Task[A, R, f]` takes one, `Task2[A, B, R, f]` two and `Task3[A, B, C, R, f]` three, called as `rt.remote[T](a, b)` and `rt.remote[T](a, b, c)`: one type per argument count, as Mojo's standard library does it, encoded one after the other on the wire. More than three travel as a struct, which the codec handles by reflection. A `Task2` called with one argument raises at the call. They take values only, not refs. Once Mojo's variadic type parameters settle, a variadic `Task` replaces them ([#71](https://github.com/magmalake/dista.mojo/issues/71)).
- **A task with state.** `StatefulTask[S, A, R, new, f]` is a `Task` whose function `def(mut S, A) thin raises -> R` also gets a state, which each worker builds with `new: def() thin raises -> S` before the first call it runs and keeps until it exits. It is submitted, routed by group, retried and released as a `Task` is, and nothing about it reaches the head or the wire. A worker runs one call of it at a time, behind the state's lock, while its other slots run other tasks. If `new` raises, the call fails with that error and the next call tries again. It suits a cache, such as a model: nothing saves the state, and a call may land on any worker ([tests/test_stateful.mojo](tests/test_stateful.mojo)).
- **Results as arguments.** `rt.remote[T](ref)` takes an `ObjectRef[T.A]` in place of a `T.A`. `rt.remote[T](refs)` takes a `List[ObjectRef[X]]` when `T` takes a `Seq[X]`. Either way the task waits until every input exists. Its argument is then assembled from the inputs' encoded bytes, without decoding them. If an input failed, the task fails with that error and never runs.
- **`ObjectRef[R]`** is a typed handle to a result that may not exist yet. `rt.get(ref)` blocks until it does and returns an `R`. Getting the same ref twice decodes it twice. A result is kept, in the driver, at the head and on its worker, until `rt.release(ref)`; `rt.take(ref)` is `get` then `release`, for the common case of a result read once (see "Freeing results" below).
- **Errors.** A task that raises sends its message back; `get` re-raises it in the driver, and the worker carries on. Raising and non-raising functions both bind to `def(A) thin raises -> R`, so one `Task` type covers both. *Verified.*

## Function registry and dispatch

Every node runs the same binary, so every task already exists everywhere. A task message carries a **task ID**, not code.

- **Task ID** = a 64-bit hash of the function's linkage name, `reflect_fn[f].linkage_name()`, e.g. `app::square(::SIMD[DType.int, 1])`. Linkage names include the module and the argument types, so overloads differ. *Verified.*
- **The registry is the runtime's parameter list:** `Runtime[Square, Shout, ...]`. A worker dispatches with a `comptime for` over that list, comparing IDs, decoding the argument, calling the function and encoding the result. Everything is resolved at compile time, so there's no table to build or keep in sync. *Verified*, with `Ts.length` to iterate a variadic type pack.
- **Collisions.** At startup the runtime checks that no two registered tasks share an ID and raises if they do.
- **Version skew** is impossible within one image. Across a rolling upgrade (phase 2), the head refuses a worker whose registry hash differs from its own.

## Serialization

`encode(value, out)` and `decode[T](buf, pos)` are generic functions over any `T`, chosen at compile time:

| Type | Encoding |
|---|---|
| `Int`, `IntN`, `UIntN` | little-endian, fixed width (8 bytes for `Int`) |
| `Float32`, `Float64` | IEEE bits, little-endian |
| `Bool` | 1 byte |
| `String` | 8-byte length, then UTF-8 bytes |
| a type conforming to `Codec` | its own `encode` / `decode` |
| any other struct | each field in declaration order, recursively, by reflection |

- **Built-ins are recognised by `reflect[T].name()`**, because `Int` or `String` can't adopt a dista trait. Note `Int` reports as `SIMD[DType.int, 1]`. *Verified.*
- **User types opt in with `comptime assert conforms_to(T, Codec)`**, which makes `T`'s methods callable inside that branch. *Verified.*
- **Reflection decoding builds the struct field by field** into allocated storage, at `reflect[T].field_offset[index=i]()`, then takes it out. No `Defaultable` needed. *Verified:* a struct of `Int` plus a `Codec` type round-trips.
- **`List[T]` isn't encodable; `Seq[T]` is.** Reflection can't recover a `List`'s element type, but `Seq[T]` carries `T` as a parameter and implements `Codec`: an 8-byte count, then each element. Use it for list-valued arguments and results, including as a struct field. Arrow is for anything large.
- **No schema evolution.** Both ends are the same binary.

## Data plane: columnar results

Columnar data does **not** go through `Serializable`. The one columnar type is arrow-mlake's `RecordBatch`, which is what parquet.mojo's `read_batch()` returns, and it travels as **Arrow IPC** everywhere:

| Where | How | Phase |
|---|---|---|
| Same node | IPC stream written once into the node's shared-memory store; readers map it | 2 |
| Between nodes | the same bytes, fetched from the worker's object server | 2 |
| Spill to object storage | the same bytes as `.arrow` files, readable by pyarrow, DuckDB, Polars | 4 |
| Phase 1 (one machine) | IPC bytes over the task socket | 1 |

- **One object per batch**, roughly one per Parquet row group, so a scan task returns one `ObjectRef` per batch.
- **How it's built:** the codec recognises `RecordBatch` by its reflected name, `arrow_mlake.batch.RecordBatch`, and writes an 8-byte length, then one IPC stream: the schema and the batch, written by arrow-mlake's `IpcWriter` (arrow-mlake 0.2.0). So a batch is an argument or a result like any other: inline when small, in the node store or fetched from its worker when large, and gathered into a `Seq[RecordBatch]`. Every process is the same binary, so a lighter encoding without the schema would work too, but IPC is what other tools read, and phase 4's spill files need it anyway.
- **Verified:** `tests/test_batches.mojo`, and the PR-8 gate in `tests/test_parquet_tasks.mojo`: one task per row group of parquet.mojo's 100,000-row fixture returns the group as a batch, other tasks sum a column and count rows, and the answers match a local read. It runs in the `data` environment, which compiles parquet.mojo and its siblings from source (`pixi run -e data test-parquet`, and the CI `parquet` job), because parquet-mojo's package pins an older arrow-mlake.
- **The Iceberg scan** (the PR-9 gate) is `tests/test_iceberg_scan.mojo`. The driver plans the scan with iceberg.mojo and sends one task per data file. Each task reopens the table from its metadata file and reads its file with `TableScan.to_batches_for_paths`, so partition pruning, the residual filter and the attached delete files all still apply. Each task returns a `Seq[RecordBatch]`. On nine of iceberg.mojo's fixture tables (identity, bucket, day and truncate partitions, schema evolution, position deletes, deletion vectors, equality deletes), and with two filters, the sorted rows equal a local `to_batches`. Getting there needed memory-region to stop declaring `lseek` itself: the standard library declares it too, for `FileHandle.seek`, with other argument types, and one binary can't hold both (memory-region.mojo#7, released as 0.1.1).
- **Work still needed in the tins:**
  - Replace `export_shared`'s JSON manifest with IPC framing, so shared memory and Flight use one encoder. This changes a published tin's format.
  - Zero-copy reads need `ArrayData` buffers that borrow from a mapped region. Until then, reading a batch copies it once. That's accepted for phases 1 and 2.
- **Compression** (IPC's per-buffer LZ4/ZSTD) applies between nodes only.

## Processes and transport

### Roles and the head

Since phase 2's PR 3, scheduling lives in one place: a head process. Every program is one binary, and `Runtime(...)` picks its role from the environment:

| Environment | Role |
|---|---|
| `DISTA_ROLE=head` | runs the head on `DISTA_PORT` (default 6390; 0 lets the OS pick, and the head prints it) |
| `DISTA_ROLE=worker` | serves the head at `DISTA_HEAD=host:port` |
| `DISTA_HEAD=host:port` | a driver that submits to that head |
| neither | local mode: fork a head and `workers` workers, then drive them over loopback |

- **Local mode runs the cluster path.** The forked head is the same code a cluster runs, so every test exercises it. The extra hop costs about 1.4 µs per task.
- **Forked or spawned workers.** `fork` copies only the calling thread, and the Mojo runtime starts its CPU pool with the process, so `max.algorithm.parallelize` in a forked worker hangs (Linux) or crashes (macOS) unless its worker count is 1 (#171). `Runtime(spawn=True)` forks and at once `exec`s the program again for each worker (`dista.spawn`), which then has threads of its own. It isn't the default, because `main` runs again in each worker up to its first `Runtime`: whatever it does before that happens once per worker, and a program whose first `Runtime` has other tasks can't use it. Each worker writes a byte to a pipe when it reaches its `Runtime`; if one exits first, the driver stops them all and raises. The head is still forked, as it runs no tasks.
- **Hello and registry hash.** Every driver and worker opens with a hello carrying its role and a hash of its registry, the task names in order. The head refuses a mismatch, so a cluster can't mix builds. Drivers get a number, which fills the top 24 bits of every object ID they create. That tells the head which driver owns a result.
- **The head's event loop** `poll`s the listener and every connection. Each connection is a `Conn`: reads and writes never block, input accumulates until frames are whole, and output queues until the socket takes it. A slow peer never blocks anyone else, so the phase-1 rule limiting pipelined argument size is gone.
- **Every connected socket is `O_NONBLOCK`**, and `Stream`'s `write_all` and `read_into` wait in `poll` when it would block, so to the code that wants to wait they still do. Until 2026-11-02 dista used per-call `MSG_DONTWAIT` instead, because `fcntl` is variadic: Apple's arm64 ABI passes variadic arguments on the stack, a plain `external_call` puts them in registers, and `F_SETFL` silently set nothing. But macOS blocks a send with `MSG_DONTWAIT` once the socket's buffer is full, so a driver that stopped reading stalled the whole head: with 2,000 tasks of 60 KB results, 20 ran while the driver slept and the rest waited. `external_call[..., num_fixed_args=2]` declares the variadic split, as memory-region's `open` does, and now sets the flag; `tests/test_frame.mojo` fills a socket and checks the send returns.
- **Scheduling:** tasks queue in arrival order. Tasks waiting on inputs are held aside until every input exists. Queued tasks go to workers round-robin, up to `pipeline` in flight each (default 2); a worker with `DISTA_WORKER_SLOTS` above 1 takes its slots plus `pipeline - 1` (see "Worker slots"). Each result or error goes back to the driver that owns it.
- **Small results go through the head; large ones stay on their worker.** A result of 64 KiB or less comes back inline. The head keeps it, because a later task may take it as input, and forwards it to the owning driver. A larger result stays on the worker that computed it. The worker reports only its size; the head records where it lives and tells the owner, using located frames. The driver's `get` fetches it straight from that worker. A `TaskMany` submitted with `keep_on_worker=True`, as a flow's `Partition` is, keeps all its results on its worker whatever their size (`KEEP_ON_WORKER`, the top bit of its result count in the frames).
- **Every worker is also an object server.** Its loop `poll`s the head, its listener, the drivers and workers fetching from it, and the workers it fetches from. A task whose inputs live elsewhere arrives as task-inputs, with each input either inline or as an address. It waits, parked, until every input has arrived, and the worker keeps serving fetches meanwhile. No worker waits on another synchronously, so two workers that need each other's results can't deadlock. With one slot, the default, running a task blocks the loop, so a fetch from a busy worker waits until its current task ends; with more, tasks run on threads and the loop keeps serving (see "Worker slots").
- **On one host, large results go through shared memory.** A worker writes each large result into a file in the node store, through memory-region's `MappedRegion`. The store is `/dev/shm` on Linux, `$TMPDIR` on macOS, or `DISTA_STORE_DIR`. Files are named `dista-<token>-<object>`, where the token is random per worker. The location the worker reports holds its address, its host name (for diagnostics), the file's path and the exact size. A reader that can see that file maps it read-only instead of fetching it. With a random token in the name, a visible file is the right one. Host names would have been the obvious test, but on GitHub's macOS runners processes on one machine reported different ones. A worker copies the bytes into the task's argument, once, from its mapping; the driver's `get` decodes straight from the mapping. A reader on another host fetches over a socket. Workers delete their files when they exit. `DISTA_SHM=0` turns the store off. In Kubernetes each pod has its own `/dev/shm`, so pods use sockets unless they share a volume for `DISTA_STORE_DIR`. Measured: a 100 MB result goes from one worker to a second worker and to the driver in about 0.2 s, with no socket bytes.
- **A cluster token** ([#124](https://github.com/magmalake/dista.mojo/issues/124), `src/dista/auth.mojo`). dista has no other authentication: anything that reached a head or a worker's object server could join, submit or fetch. With `DISTA_TOKEN` (or `DISTA_TOKEN_FILE`, its first line) set, every connection a process opens to a head or a worker starts with an `auth` frame (kind 34) carrying it, and the head and every worker's object server hand out nothing from a connection they accepted until that frame has come with the token. A missing or wrong one, or more than 8 KiB sent before it (no large frame gets a buffer of its own first), closes the connection unanswered. The comparison takes the same time wherever the bytes differ, and the token is never printed. As in Ray's token mode (`RAY_AUTH_MODE=token`), it authenticates and doesn't encrypt: a cluster still belongs on a private network, and the token keeps anything else there out. Unset, nothing changes, and an `auth` frame that arrives anyway is dropped. orca gives each run start a token of its own when one run spans machines (orca.mojo#268).
- **A worker advertises the address it reaches the head from** (`getsockname` on that connection), or `DISTA_ADVERTISE` if set. The Kubernetes manifests set it to the pod IP.
- **Workers and drivers retry connecting to the head** for `DISTA_CONNECT_TIMEOUT` seconds (default 60), because in a cluster processes start in any order. Each try waits only for what is left of that budget.
- **Connects time out.** Every socket is non-blocking before `connect`, which waits in `poll`. A closed port fails at once, but an address that drops SYNs (a vanished node, a pod IP that no longer routes, a security group) would otherwise hold a connect for the kernel's retries, about two minutes on Linux. A worker connects to the peers it fetches from inside its event loop: it keeps running tasks and serving fetches while a connect is pending, and after `DISTA_PEER_CONNECT_TIMEOUT` seconds (default 5, fractions allowed) the inputs it asked of that peer are lost (`input lost: cannot reach the worker holding it (<ip:port>): connect timed out`). A driver's fetch waits the same time, blocking ([#94](https://github.com/magmalake/dista.mojo/issues/94)).
- **Copies on the fetch path** (#95). A large result is copied once on each side of a socket, and a worker serving it holds a window, not a copy, per fetcher. A frame's payload is read straight from the socket into a buffer of its own, of the size its header gives, and handed out as the frame's: `read_frame` reads the header first, and a `Conn` that sees a frame of 256 KiB or more coming moves what has arrived of it out of its input buffer and reads the rest in place, handing out the frames before it first. The driver keeps that buffer as the result. A worker serving a fetch sends a result from where it lies, a mapping of its node-store file or its own memory, adding up to 1 MiB at a time to the fetcher's buffer as the socket drains: twelve reducers fetching one 1 GB partition used to make the worker hold twelve copies until each socket drained, plus the file read into memory. A task's inputs are copied once into its arguments, from a mapping of a file on this node or from the copy fetched; the one input fetched for one task alone becomes its arguments, without a copy. Arguments are built as the task starts, not when its inputs arrive, so tasks queued on a worker don't each hold their inputs while they wait. `/metrics` counts the bytes a worker copies (`dista_worker_bytes_copied_total`) and holds for fetchers (`dista_worker_fetch_buffer_bytes`). `bench/fetch.mojo`, on a shared, loaded M-series Mac: 12 readers of a 256 MB result over sockets went from 1.2 to 1.8 s to 0.53 to 0.55 s, the driver's read of it from 0.31 to 0.39 s to 0.12 to 0.13 s, and the largest worker's peak memory from 1.6 to 1.9 GB to 1.08 GB; through the node store, the readers went from 0.78 to 1.14 s to 0.37 to 0.39 s (the peak there is the producing worker's, about 1.35 GB either way). Gate: `tests/test_fetch.mojo`.
- **Kubernetes** runs one image for every role (`deploy/Dockerfile`): it builds the program with pixi and copies the binary and the Mojo runtime libraries it links into a slim Debian image, about 140 MB. `deploy/k8s/cluster.yaml` runs the head as a StatefulSet behind a headless Service `dista-head`, and the workers as a Deployment spread one per node. A driver is a Job with `DISTA_HEAD=dista-head:6390` (`deploy/k8s/driver-job.yaml`). `tests/kind.sh` runs `deploy/smoke.mojo` this way on a kind cluster of three worker nodes, in CI too. Tasks reach all three nodes, and large results cross pods over sockets.
- **A worker that dies** fails the tasks it had in flight, with `worker lost while running this task`. The results it held become `result lost: its worker went away`. A task on another worker that was fetching one of them fails with `input lost: the worker holding it (<ip:port>) went away` once its connection to that worker closes or resets, and the fetching worker drops the connection and carries on; before [#89](https://github.com/magmalake/dista.mojo/issues/89) it waited forever, polling the closed socket at full speed, or died of the reset. The other workers carry on. Results are never freed yet: workers keep them until they exit.
- **Drivers use blocking sockets.** A driver talks to the head and to workers it fetches from, and both always drain their sockets.
- **Transport** is IPv4 TCP over libc in `src/dista/socket.mojo`: `getaddrinfo` for host names, and `TCP_NODELAY`. dista has no dependencies. flare's TCP works from source, but it brings native shims and its threads and json dependencies for something a few hundred lines of libc covers.

**Frames** are a 4-byte little-endian length, then a fixed 17-byte header and a payload:

| Offset | Field |
|---|---|
| 0 | kind |
| 1 | object ID, u64 |
| 9 | task ID, u64 (0 unless the kind uses it) |
| 17 | payload |

| Kind | Sent by | Payload |
|---|---|---|
| 1 task | driver to head, head to worker | the encoded argument |
| 2 result | worker to head, head to driver | the encoded result |
| 3 error | worker to head, head to driver | a UTF-8 message |
| 4 hello | driver or worker to head | role byte, then the registry hash, u64 |
| 5 welcome | head to driver | the driver's number, u64, then the head's epoch, u64 |
| 6 task-after | driver to head | gather byte, count u64, then that many object IDs |
| 7 stored | worker to head | the result's location: it stayed on the worker |
| 8 located | head to driver | the result's location |
| 9 fetch | driver or worker to a worker | none, or the largest part it takes, u64: send that object back as a result frame, or as part frames if it's larger |
| 10 task-inputs | head to worker | gather byte, count u64, then per input a tag: 0 with its bytes, or 1 with a location |

Later kinds are listed in `src/dista/frame.mojo`.

**Results past a frame cross hosts in parts.** A frame's length is a u32, and a receiver takes at most `MAX_FRAME` (1 GiB), so a larger result went over a socket as one frame and the receiver refused it; past 4 GiB the length wrapped and garbled the stream ([#93](https://github.com/magmalake/dista.mojo/issues/93)). Now a fetch carries the largest part the fetcher takes (64 MiB), and a worker sends a result larger than that as part frames (kind 33: the object's size, the part's offset, the bytes), which the fetcher appends into one buffer of the object's size. A result up to 64 MiB still travels as one result frame, as before. The change is compatible both ways: an empty fetch, from a fetcher that predates parts, still gets one result frame, or an error saying the object is too large for one, and a fetcher given a result frame by an older worker takes it as before. Writing any frame that doesn't fit raises at the sender, so a task argument past 1 GiB fails at `remote` instead of garbling the head's connection.

An address is 12 bytes: the IPv4 address, then the port as a u64. A worker's hello carries its own. A location is the holding worker's address, its host name, the node-store path ("" if the result is only in memory) and the size, each string length-prefixed.

**Measured** on an M4 MacBook, local mode with 4 workers (`pixi run bench`, 10,000 tasks of `square`): 11.0 µs per task with no pipelining, 6.2 µs at depth 2, 5.3 µs at depth 4. Worker-held results added about 1 µs per task, because each worker now polls its listener and peers between tasks. All tests pass on Mojo 1.2.0 and the 1.3 nightly. `tests/cluster.sh` runs a head, 4 workers and a driver as separate processes found by host name, and checks that a build with different tasks is refused.

### Still to come in phase 2

- **Freeing results** (done in phase 3): reference counts at the head; see the defaults table.
- **Locality** (done, see the shuffle table below): a task goes to the node that holds most of its inputs' bytes, when one does.

## Concurrency

A `poll` event loop, plus threads where work must overlap inside one process, not async: a worker's task slots are threads beside its loop (see "Worker slots"). Mojo's async is unfinished: on the 1.3 nightly, `async`/`await` were renamed `__async`/`__await` (modular `b1bb00ad53`, October 2, 2026) to mark them unstable, while the compiler's coroutine lowering is being rebuilt. Task execution stays behind dista's own interface, so coroutines can replace threads later without changing the user API.

## Failure handling

- **Tasks whose worker dies run again.** The head keeps every task it sent until it settles. When the worker goes away, each task it was running goes back in the queue for another worker, up to `DISTA_TASK_RETRIES` times (default 3, as Ray's). It fails instead, with `worker lost while running this task`, past that, if an input it read from that worker went with it, or if a `TaskMany` had answered some of its results. `dista_tasks_retried_total` counts the retries. A task may therefore run more than once, as across a head restart: tasks have to be safe to repeat.
- **Silent peers are noticed** ([#90](https://github.com/magmalake/dista.mojo/issues/90)). Every failure above is seen as a TCP close, which a host that freezes, loses its network or is hard-stopped never sends. Every dista socket has TCP keepalive: after `DISTA_KEEPALIVE_SECONDS` (default 10; 0 turns it off) of silence the kernel probes every half of that, and after 3 unanswered probes, about 25 s, the socket fails. `poll` reports that like a hang-up, so the head drops the worker and its tasks run again, a worker whose head went away rejoins `DISTA_HEAD` (a replacement head, if its name now points there), and a driver resumes with the new head. The kernel answers probes for a process that's busy, so a long task doesn't trip it. Probes go only while nothing sent is unacknowledged; with data in flight the kernel's retransmission limit applies, about 15 minutes on Linux. `TCP_USER_TIMEOUT` would shorten that, but it also fails a peer that is alive and only not reading, as a driver busy between `get`s, or one held back by admission, is. A head ping wasn't added for the same reason as a worker heartbeat: a worker runs its task on its event loop, so it couldn't answer while a task runs. **`DISTA_TASK_TIMEOUT`** (seconds, default none) bounds what keepalive can't see, such as a hung task or a stopped process: the head fails a task still running that long after it sent it, with `timed out: ran longer than DISTA_TASK_TIMEOUT`. It isn't retried, and its worker isn't stopped; a late result is dropped. `dista_tasks_timed_out_total` counts them.
- **Results lost with a worker are not rebuilt.** Ray's lineage reconstruction is out of scope (VISION.md, Non-goals; votes in [#69](https://github.com/magmalake/dista.mojo/issues/69)). A lost result fails, as `result <id> lost: its worker went away, and dista doesn't rebuild lost results; run the job again`, and so does every task waiting on it. Retrying the whole job is the orchestrator's: orca runs a failed run again.
- **Actors** restart from their checkpoint and replay their calls (phase 3).
- **A driver that leaves takes its work with it.** When a driver's connection drops, the head deletes its tasks still queued or waiting for inputs, rather than run them for nobody: an interrupted driver on a shared head left workers busy for an hour on work no one would read. They go entirely, so the same driver resuming with this head submits them afresh. Tasks already running finish, and their results are dropped.
- **Cancelling and timeouts.** `rt.cancel(ref)` sends `KIND_CANCEL`. A queued task is marked and dropped when it reaches the front of its queue; one waiting for inputs is removed; a running one finishes on its worker, which can't be interrupted, and its result is dropped as a repeat. Each fails with `cancelled`, as do the tasks waiting on it. An actor call is answered `cancelled` but still runs, since the calls after it expect its effect, and a replay depends on it. `rt.get(ref, timeout=s)` waits on the head's socket with `poll` for at most `s` seconds, then raises `timed out ...`; the ref stays valid, to wait on again, cancel or release. Gate: `tests/test_cancel.mojo`.
- **Waiting for any.** `rt.wait(refs, count=1, timeout=-1)` returns the positions in `refs` of every ref whose task has finished, once `count` of them have, or fewer once `timeout` seconds pass (negative: no timeout; 0: only look). A failed task has finished. It is the driver's alone: the head already sends each result, error or location as it settles, so `wait` reads the head's socket until enough of its refs are among them, and sends nothing. It fetches and releases nothing, so the list can be waited on again. `rt.wait(ids)` takes object ids, `ref.id`, since a `List` holds refs of one result type and a driver that runs several kinds of task waits on all of them at once. This is Ray's `ray.wait`, and what an executor that drives several operators needs (morca's [docs/layers.md](https://github.com/morca-dev/morca/blob/main/docs/layers.md)). Gate: `tests/test_wait.mojo`.

## Testing

ThreadSanitizer fails on allocating threaded Mojo programs today, so the runtime is tested without it:

- **Deterministic unit tests** for the codec, the dispatcher and frame parsing.
- **Process tests:** fan-out and gather across real forked workers, with checked totals.
- **Fault injection:** a task that kills its worker, a task that raises, a frame cut short.
- **AddressSanitizer** on the test suite. Mojo's startup supports `SanitizeAddress`.

## Phase 1 deliverable

`remote` and `get` across forked workers on one machine. The vision's gate, a fan-out and gather of 1,000 tasks across 4 workers, passes. Layout:

| File | Holds |
|---|---|
| `src/dista/codec.mojo` | `encode`, `decode`, the `Codec` trait |
| `src/dista/task.mojo` | `Task`, `TaskLike`, task IDs, `dispatch` |
| `src/dista/frame.mojo` | frame encoding and decoding |
| `src/dista/socket.mojo` | loopback TCP, `fork`, `waitpid`, `_exit` over libc |
| `src/dista/runtime.mojo` | `Runtime`, `ObjectRef`, roles, the driver and worker loops |
| `src/dista/head.mojo` | the head's event loop and scheduler (phase 2) |
| `src/dista/conn.mojo` | non-blocking framed connections for the head (phase 2) |
| `src/dista/seq.mojo` | `Seq[T]` (phase 2) |
| `src/dista/worker.mojo` | the worker's event loop and object server (phase 2) |
| `src/dista/store.mojo` | the node-local shared-memory store and locations (phase 2) |
| `tests/` | codec, dispatch, and process tests |

## Phase 2 plan

Phase 2 takes dista from one machine to a cluster. Its gate, from the vision: a distributed Iceberg scan of the taxi data on a 3-node cluster returns the same answer as one machine.

**The gate passed on 2026-10-31.** `tests/kind_taxi.sh` runs `deploy/taxi.mojo` on a kind cluster of three worker nodes (colima on Apple silicon, arm64), with the 1.3 GB taxibench table copied to each node. All eight taxibench queries over 77.9 million trips, run one task per data file, equal the same scans run in one process: counts exactly, sums to 1e-9 relative. A ninth run returns the quarter's `total_amount` as Arrow batches, and 86.6 MB of them crossed nodes over sockets. Tasks ran on all three nodes. The distributed run took 2.0 s in total and the single process 3.9 s; it's one VM, so that measures parallelism, not a network. The table is too big for CI, so the script is run by hand. It lands as stacked PRs of at most about 2,000 lines, each with its own gate, in two tracks that can run in parallel.

**Runtime track** (dista.mojo, in order):

| # | PR | Gate | Size |
|---|---|---|---|
| 1 | **Event loop and pipelining.** `poll` over worker sockets, several tasks in flight per worker, results taken in any order. | A fast task's `get` returns while a slow task is still running. | ~400 |
| 2 | **Object refs as arguments, and `Seq[T]`.** A task can take another task's `ObjectRef`; it runs once its input exists. `Seq[T]` carries a list through the codec, since `List` can't be reflected. | A map-reduce: 100 maps feed one reduce. | ~500 |
| 3 | **A separate head, and roles.** One binary runs as head, worker or driver, chosen by environment. Workers and drivers reach the head over TCP by host name. A handshake checks that both sides share a registry. Local mode still forks everything. | Head, driver and 4 workers started as separate processes run the fan-out. | ~700 |
| 4 | **Results stay on workers.** A result stays where it was computed; the head records where it is. A consumer fetches it straight from that worker. | Map outputs reach the reduce without passing through the head. | ~700 |
| 5 | **A shared-memory store per node.** Workers on one node share results through memory-region instead of sockets. | Two workers on one node pass a 100 MB result without a socket copy. | ~600 |
| 6 | **Kubernetes.** A container image, manifests (a head StatefulSet, a worker Deployment) and a smoke test on a kind cluster in CI. | The fan-out runs on a 3-node kind cluster. | ~400 |

**Data track** (arrow-mlake.mojo, then dista.mojo):

| # | PR | Gate | Size |
|---|---|---|---|
| 7 | **Arrow IPC in arrow-mlake.** Move the writer from flight.mojo, add a reader, and cover every `ArrayData` type, nested ones included. | pyarrow reads what it writes, and it reads what pyarrow writes. | ~1,500 |
| 8 | **`RecordBatch` results in dista.** Columnar results travel as IPC, in the node store and between nodes. | A task returns a batch read by parquet.mojo, and another task consumes it. | ~500 |
| 9 | **The Iceberg scan.** One task per data file, results gathered as Arrow. | Phase 2's gate. | ~400 |

PR 7 changes a published tin, and needs your sign-off before it's merged.

## Phase 3 plan

Phase 3 adds actors: long-lived structs that keep state between calls. Its gate, from the vision: a long-lived actor survives its worker restarting, with its state restored.

It starts with two things the cluster runs need before they're measured again: results are freed, and the head can restart. Both sit on the hot path, so the next AWS runs should include them.

### The head, version 0

Today the head is one process holding everything: the queue, where each result lives, which workers exist. If it dies, the job dies with it.

**Version 0 makes the head's state rebuildable instead of durable.** Nothing it holds is written to disk. When Kubernetes restarts it:
- **Workers rebuild the directory.** Each worker reconnects (they already retry for `DISTA_CONNECT_TIMEOUT`) and reports the results it holds and, once actors exist, the actor it hosts with its last call number. The head rebuilds the directory from those reports.
- **The driver rebuilds the queue.** It reconnects and resubmits every task it hasn't got a result for. Tasks with a result on a worker aren't run again.
- **Driver numbers don't repeat across heads.** A head numbers new drivers from a random point in the 24 bits an object ID gives them, and says its epoch, a random u64, in each welcome. Only a driver resuming under its old number claims what the workers reported; a new driver never does, so it can't be handed another job's results even when its number matches (#91). A resuming driver says the epoch of the head that numbered it, so a head can refuse an old driver whose number it gave a new one, and replace the stale connection of a driver that came back before its hang-up was noticed. Results no driver comes back for are freed after `DISTA_ORPHAN_SECONDS` (default 120).
- **Running tasks may run twice.** A task that was running when the head died can be resubmitted and run again, so tasks have to be safe to repeat, which they are for a pure function.

That covers a head restart, not a head that's lost for good with the driver. Replicating the head is later work.

**Throughput** (done, #33). The head is a single-threaded `poll()` loop. `bench/fanout.mojo` measures tasks per second through it: about 160,000 empty tasks a second, flat from 4 to 192 workers, so the head doesn't limit the 12-node runs.

**What an iteration costs** (#96). The loop's work per iteration has to follow the events, not everything the head holds. Three things didn't:
- **Waiting tasks.** Every iteration checked every input of every task waiting on inputs, and copied each one still waiting into a new list. Now the head indexes them by input: an input settling (a result, a location, an error) counts down the tasks that take it, and only a task whose inputs have all settled, or one failed, is looked at. 384 reducers gathering 2,000 map outputs went from 1.1 s to 0.07 s in `bench/fanout.mojo`.
- **Connections.** A connection that closed kept its slot, with its buffers, for good, and every per-connection scan went over them: a head polled by `dista status` every second gathers 86,000 a day. A new connection now takes a closed one's slot, and closing frees its buffers. Spans name their worker through an address book that only grows by a worker joining, so a reused slot can't rename a finished task's worker.
- **Held bytes.** `dista status --json` decoded every stored result's location once per worker. The head now keeps each worker's held bytes as results are stored, moved and freed.

Gate: `tests/test_head_loop.mojo`. 1,000 observers connecting and leaving leave at most 3 slots; 2,000 iterations with 400 reducers waiting on 1,000 inputs each take 15 ms, against 1.7 s before.

### How actors work

**Declared at compile time, like tasks.** dista can't load code at runtime, so an actor is a state type and its constructor, and each method is declared once:

```mojo
comptime Counter = Actor[CounterState, CounterArgs, new_counter]
comptime Add = Method[Counter, Int, Int, add]           # def add(mut s: CounterState, n: Int) raises -> Int

var c = rt.create[Counter](CounterArgs(start=0))        # an ActorHandle
var r = rt.call[Add](c, 5)                               # an ObjectRef[Int], as for a task
```

Actors and methods go in `Runtime[...]` with the tasks, so the registry hash still proves every process runs the same code.

**One actor, one worker process.** The head places an actor on a worker that hosts no other, the one with the fewest tasks in flight, and that worker serves only that actor until the actor is killed. An actor created when every worker hosts one waits for a worker to join or another actor to be killed. This is Ray's model. It keeps a single-threaded worker simple: the actor's state is owned by one process, and nothing else runs beside it. A worker with several slots runs an actor's frames on its loop's thread, never on a slot, so its calls still run one at a time, in order.

**Calls run one at a time, in order.** The head sends each actor's calls to its worker as they arrive, on one connection, so they keep the driver's order. The worker runs them one after another. A method's result is an `ObjectRef` like a task's: it stays on the worker if it's large, and it can be another task's argument.

**Handles are values.** An `ActorHandle` goes through the codec, so a task or another actor can call methods. Calls from workers go through the head, which keeps the order.

**Restart.** When an actor's worker goes away, the head marks the actor restarting and places it on another worker. Kubernetes restarts the pod, which rejoins as a new worker. The actor comes back from its last checkpoint, or from its constructor if it has none, and the calls since then are replayed.

**Checkpoints.** A checkpoint is the actor's state encoded by the codec, with the number of the last call it reflects. A state type can implement `Codec` itself to save only what it can't rebuild: a cache can save nothing, and a loaded model can save its path. Checkpoints are written through objectstore to `DISTA_CHECKPOINT_URI`, a local directory or `s3://`, so they outlive the node. The head keeps each call's arguments until a checkpoint covers it.

### Defaults to confirm

| Question | Default | Alternative |
|---|---|---|
| When to checkpoint | Every N calls (per actor, `checkpoint_every`), plus an explicit `rt.checkpoint(handle)` | Only explicit, or only on a timer |
| Calls in flight when the worker dies | Replayed after the restore: at-least-once, so a method should be safe to run twice | Failed with an error: at-most-once |
| Concurrency | One call at a time per actor | Concurrent read-only methods |
| Freeing results | Reference counts at the head: the driver's hold plus the pending tasks that take a result. `rt.release(ref)` drops the driver's hold. | Free on `ObjectRef` destruction, which needs a non-copyable ref |

### PRs

Stacked, at most about 2,000 lines each, in order. A worker's death doesn't lose an actor from PR 6, and a head restart doesn't from PR 7b. Surviving a head restart needed more than the head's call log, which goes with the head: a checkpoint in object storage, with the calls since it, which every caller keeps until a checkpoint includes them. Calls from tasks and other actors are resent when their client next reaches the head:

| # | PR | Gate | Size |
|---|---|---|---|
| 1 | **Freeing results.** Reference counts at the head; `rt.release`; workers delete a freed result from memory or the node store. | A loop of 10,000 tasks with 1 MB results finishes with the stores empty. | ~500 |
| 2 | **Head restart, version 0.** Workers re-register what they hold; the driver resubmits what it hasn't got; head throughput in `bench/fanout.mojo`. | The head is killed mid-fan-out on kind; the job finishes with every answer right. Tasks per second with 16, 64 and 192 workers are recorded. | ~600 |
| — | **Fuzzing and a chaos test** (#35, done). mozz harnesses for frames, the codec, payloads and the head's protocol; `tests/chaos.sh` kills the head at random under a random task graph. Five parser bugs and four restart races found and fixed. | — | ~1,300 |
| 3 | **A task timeline.** Head and worker timestamps per task; `rt.timeline(path)` writes Chrome's trace format. | A fan-out's trace opens in Perfetto with one track per worker, and every task's span sits inside its submit and settle. | ~400 |
| 4 | **Actors: declare, place, call.** `Actor`, `Method`, `rt.create`, `rt.call`, `rt.kill`; one worker per actor; ordered calls; results as `ObjectRef`s. | A counter actor takes 1,000 calls from the driver and returns 1,000 in order; a task uses a method's result. | ~900 |
| 5 | **Handles as values** (done). `ActorHandle` through the codec; `CtxTask` and `CtxMethod` get a `Client`, the driver's side of the protocol, which a worker opens to the head as `ROLE_CLIENT`; calls from tasks and other actors go through the head like a driver's. | 100 tasks each call one shared actor; the actor sees every call once. | ~400 |
| 6 | **Restart from the constructor** (done). The head keeps every call made to an actor; when its worker goes away it places the actor elsewhere, builds it again and replays every call in order. Each call is answered once: a second answer is dropped. | The counter's worker is killed after 500 of 1,000 calls; the final count is still 1,000. | ~600 |
| 7 | **Checkpoints** (done). `checkpoint_every` on `rt.create`, and `rt.checkpoint`, whose result is the calls covered; state through the codec, through objectstore to `DISTA_CHECKPOINT_URI`; a restart restores from the last checkpoint and replays the calls since; the head drops calls a checkpoint covers, which bounds the call log. The worker hosting an actor deletes the checkpoints behind the one the head would restore from. | Phase 3's gate: on kind, the counter's pod is deleted mid-run; the actor restores from its checkpoint on another node and the count is exact. | ~700 |
| 7b | **Actors across a head restart** (done). Callers keep each call to an actor until the head says a checkpoint includes it (covered). A resuming driver creates its actors again and resends every call it keeps, answered ones too; the new head lists `DISTA_CHECKPOINT_URI` and restores each actor from its newest checkpoint, written whole (local files through a rename). A checkpoint records, per caller, the newest call it includes, and the answers since the checkpoint before it, so a resent call it already includes is answered from it, not run twice. A rejoining worker destroys its actor: its state may hold calls nobody would resend. | `tests/head_restart.sh`: the head is killed once the counter has a checkpoint, during its 300 calls; the new head restores it from that checkpoint and the count is exact. | ~500 |
| 8 | **Prometheus metrics** (done). `/metrics` on the head and every worker, with `DISTA_METRICS_PORT` set: tasks submitted and finished by outcome, a task-duration histogram, queue depth, objects and the bytes held, workers, drivers, actors, actor restarts and checkpoints. Also SIGTERM: the head and workers install a handler, since the kernel drops it for a container's PID 1 without one; the head's exits, and a worker's starts a drain (see "Draining a stopped worker"). | `tests/metrics.sh` scrapes a head and two workers and SIGTERMs them; on kind, every pod's `/metrics` answers through the API proxy, the head's finished count climbs across the two jobs, and a plain delete of the counter's pod ends its worker. | ~500 |

### Telemetry

Ray exports Prometheus metrics from every node, runs a dashboard on the head, and dumps a task timeline in Chrome's trace format (`ray timeline`). dista has stdout and `Runtime.stats`. Two pieces, in the order they pay off:

- **A task timeline** (PR 3), before the actor work, so the next AWS runs have it. The head stamps each task's submit, dispatch and settle times, worker and node; the worker adds its start and end, split into fetching inputs and running. `rt.timeline(path)` writes Chrome's trace format, which Perfetto and the browser's trace viewer open. It shows where a slow run spends its time: dispatch at the head, waiting on inputs, S3 reads inside a task, or stragglers.
- **Prometheus metrics** (PR 8), once actors exist. A `/metrics` endpoint on the head and each worker. Counters: tasks submitted, done and failed; bytes fetched. Gauges: queue depth, objects held, node-store bytes, actors. A histogram: task duration. It's plain text over a minimal HTTP responder on dista's sockets, and Kubernetes monitoring scrapes it as it is.

OpenTelemetry tracing waits for the pipeline work, where one trace should cover the orchestrator, the driver and its tasks. OTLP over HTTP with JSON needs no gRPC, and can go out through objectstore's libcurl client.

Restate stays out of phase 3. It's the candidate for durable workflows built on actors later, and for phase 4's recovery.

## Order of work, from 2026-11-01

1. **Measure on one host and on many**, to check the performance is where it should be. The one-process references run on 16 threads and on 1 thread with best settings (each framework one decoding thread with 8 files' reads in flight). Then the 3, 6 and 12 node matrix. Every number goes into `bench/cloud/results/NUMBERS.md`.
2. **Fix what those runs turn up**: bugs and performance regressions.
3. **Finish the actors** (PRs 5 to 7 above) and metrics (PR 8), then the remaining phases.

### To do: what a shuffle needs

The taxi benchmark is mostly reading Parquet from S3. A second benchmark should spend its time in user code and in moving data between tasks: per-trip features in each framework's own code, a group-by on pickup zone × dropoff zone × hour (about 1.7 million groups, too many to send to the driver) as map tasks partitioning by key and reduce tasks taking their partition from every map task, then a top-k. dista doesn't have what that needs yet. Ray has all of it:

| | What's missing | Why a shuffle needs it |
|---|---|---|
| 1 | **Several results from one task** (done: `TaskMany`, `rt.remote_many[T](arg, n)`). A task that returns a `Seq` of N values; `remote_many` returns N `ObjectRef`s, each stored, fetched and freed on its own (Ray's `num_returns`). | A map task makes one partition per reducer. With one result per task, each reducer fetches every map task's whole output, or each partition is a separate task that re-reads its input. |
| 2 | **Fetching part of an object** (dropped). A reducer fetches element *j* of a stored `Seq` without the rest. | Only an alternative to 1, which is done; nothing needs it now. |
| 3 | **A value beside refs** (done: `TaskWith`, `rt.remote[T](value, refs)`). A task takes a value and a list of `ObjectRef`s, which resolve, in order, into a `Seq` before it runs. Refs nested anywhere in an argument are out of scope: the codec makes an `ObjectRef` inside a value a compile error naming the three shapes that work (`tests/compile_fail.sh`), and [#68](https://github.com/magmalake/dista.mojo/issues/68) collects votes for Ray-style borrowing. | "Reduce partition *j* over these map outputs" is a number and a list of refs. |
| 4 | **Placement by data location** (done). A task whose inputs live on workers prefers the node holding more than half of their bytes, and a free worker takes the first queued task that prefers its node. | For tasks whose input sits on one node, such as a step after a map, it saves the whole fetch. An all-to-all shuffle gains little: each reducer's inputs are spread evenly, so no node holds most of them, and those tasks are placed as before. |
| 5 | **Spilling** (done). A worker keeps up to `DISTA_STORE_BYTES` of results in the node store and writes the rest to `DISTA_SPILL_DIR` on disk, where they're mapped or fetched as before; a store write that fails spills too, and one that can't spill stays in memory. Results go to local disk, not object storage. | A shuffle's intermediate data can be larger than memory. |

1 and 3 come first, before the second benchmark; 4 and 5 once it shows they matter. The second benchmark is [bench/shuffle](bench/shuffle/README.md), on dista (`deploy/shuffle.mojo`) and Ray (`bench/ray/shuffle_ray.py`) only: the Rust reference's workers can't fetch from each other. `JOB=shuffle bench/cloud/bench matrix` runs it on AWS. `tests/test_shuffle.mojo` runs a group-by as 8 map tasks partitioning their rows by key for 4 reducers, each reducer taking its partition from every map task, and checks the sums against one process's. A `TaskMany` can also wait on refs: `rt.remote_many[T](ref, n)` on one result, or `rt.remote_many[T](refs, n)` when it takes a `Seq`, so a later stage can partition again what earlier tasks made. The task-after and task-inputs frames carry a `MANY` flag and the number of results for it.

### The `dista` command (done)

The head and the command line are a generic `dista` binary (`cli/main.mojo`) that depends on dista's core alone, while the user's binary stays the driver and the worker. Only the workers and drivers run the user's code; the head routes frames. So one head serves jobs built from different code, told apart by their registry hashes: a generic head (registry hash 0) keeps each peer's hash, queues tasks by the hash of the program that submitted them, and hands a driver's tasks and actors only to workers with the same hash. A head built into a program still refuses any peer whose hash isn't its own.

| Command | What it does |
|---|---|
| `dista head [--port] [--pipeline]` | A generic head. The kind manifests run it from the image, where the program is `/opt/dista/bin/app` and the command `/opt/dista/bin/dista`. |
| `dista status` | The head's view: workers with their registry and what they run or host, drivers, actors with their worker, calls and checkpoint. |
| `dista status --json` | The head's demand, for an autoscaler, on one line: tasks ready, waiting for inputs and running, actors waiting for a worker, the pipeline depth, whether there's a checkpoint store, and per worker its address, node, tasks in flight, seconds idle, bytes of results held, actor and whether it's draining. |
| `dista scale --once` | Reads the demand and prints `dista.scale.decide`'s decision, a line each (`want`, `start`, `drain <address>`, `short_since`), for a provider loop; the policy's flags are `--min`, `--max`, `--per`, `--up-after`, `--idle`, `--step`, and the loop passes `--pending` and `--short-since`. |
| `dista drain <ip:port>` | Drains the worker at that address, exactly as SIGTERM does; the head refuses the last worker while tasks are queued or running. |
| `dista timeline -o trace.json` | Every driver's finished tasks, departed drivers' included (up to `MAX_SPANS` of theirs), without taking them from the drivers. Tasks are named by wire ID, since the head doesn't know the names. |
| `dista stop` | Shuts the head down, and its workers: they exit instead of rejoining. |

`status`, `timeline` and `stop` connect as observers (`ROLE_OBSERVER`): a peer that says hello without a registry hash, owns no objects, and isn't counted as a driver. Gate: `tests/cli.sh` runs the smoke test and the head-restart driver, each with two workers of its own, against one `dista head` at once; both pass, `status` shows the two registries, `timeline` writes their tasks, and `stop` ends every process. On kind, `dista status` in the head pod lists the three workers. The benchmark's own command, `bench/cloud/bench`, is separate: it runs the AWS clusters and the frameworks on them.

### Placement by data location (done)

The head learns each worker's node from the locations of the results it stores: a node is a host name, or `DISTA_NODE` where it's set. When a task's inputs include results that live on workers, the head adds up their sizes by node, and if one node holds more than half the bytes, the task prefers it. A worker with a free slot looks at the next 64 queued tasks and takes the first that prefers its node; failing that, the first that prefers no node, or a node with no free worker this round. So a task waits only while a worker on its own node is free to take it, and a busy node's tasks still go elsewhere. Gate: `tests/locality.sh` runs four workers as two nodes; of 40 tasks taking one stored result each, 35 to 40 run on the node holding it on a laptop, where without placement about half did. The gate's bar is 28, since on a small CI runner the nodes' workers are busy more often and more tasks go to the other node.

### A preferred worker or node (done, #187)

`rt.remote[T](arg, prefer=w)`, every form of it, and `rt.stream[T](arg, window, prefer=w)` name where the task should run: a worker by its object server's `ip:port`, as `rt.workers(group)` lists the workers that take the program's tasks of that group (those hosting an actor or draining left out), or a node by its name. It is a preference, not a pin, so a task never waits or fails for it:

- **Room.** A worker has room for `min(admitted slots, _capacity) - tasks in flight` tasks that prefer it: slots free, not places in its pipeline. Among the next 64 queued tasks, the first that many preferring it are kept for it, and it takes them before any other; every other worker passes over them. Any further task preferring it, and one preferring a worker that is gone, hosts an actor, is draining, runs another program or group, or was never there, is placed as if it had no worker preference. A worker that has had its turn in a dispatch keeps nothing back, so nothing kept for it outlives that dispatch.
- **A node.** A preference that names no worker is a node's name. It counts as the task's node while a worker there is free (`_free_on`, the locality rule's test), and otherwise the task's node is the one holding most of its input bytes, as before. A node is known once a worker there has stored a result.
- **Ranking.** A preferred worker with room first, then a preferred node with a free worker, then the node holding more than half the task's input bytes, then any worker. A task with no preference is placed exactly as before (`tests/test_prefer.mojo` checks a placement taken on main).
- **On the wire.** A driver sends a prefer frame (kind 40, the preference as UTF-8, at most 255 bytes) just before the task's own frame, which is unchanged; the head keeps it by object ID until the task frame takes it. A task without a preference sends the bytes it sent before. `rt.workers` asks with a stats frame of object ID 1, and the head adds a count and the workers' addresses after the counts it sent before.
- **Mixed versions.** Only the driver and the head are involved: nothing new goes to a worker, so workers of any version mix. A head drops a driver for a frame kind it doesn't know, so the head's welcome now ends with a features word, `HEAD_READS_PREFER`, and a driver sends prefer frames only to a head that sent it, again checked after a head restart. Under an older head a preference is dropped at the driver and the task is placed as before, and `rt.workers()` returns an empty list, since that head's stats reply ends at the counts; an older driver reads only the two words of the welcome it knew and asks for stats with object ID 0, so it works with a newer head unchanged.
- **The Iceberg scan** (`examples/iceberg`) submits each split preferring its `split_owner` among `rt.workers()`. Gate, in `tests/test_iceberg_scan.mojo`: 12 splits on 4 workers of 12 slots run on their owners, on the same worker in three scans, and after one owner is killed only its splits move, to their new owners.

### Spilling (done)

A worker writes a large result into the node store with `write(2)`, not through a mapping, so a full store fails the write instead of killing the worker with SIGBUS on a page it can't back. It counts the bytes it holds there: past `DISTA_STORE_BYTES` (no limit when unset), or when the store write fails, the result goes to `DISTA_SPILL_DIR` (default `$TMPDIR`, or `/tmp`, which in a container is on disk). Readers don't change: one on the same host maps the file, one elsewhere fetches it from the worker, which reads it from disk. If spilling fails too, the result stays in the worker's memory, as with the store off. On Kubernetes `/dev/shm` is an in-memory volume whose size limit evicts the pod rather than failing a write, so the AWS manifests set `DISTA_STORE_BYTES` to 1 GiB per worker. The worker's metrics count the store's bytes and the results spilled. Gate: `tests/test_spill.mojo` gives two workers room for one result each; of eight, the rest spill, every one reads the same from the driver and from tasks, and releasing them removes their files.

### Phase 4's gate: a worker killed mid-run (passed 2026-11-02)

VISION.md's gate for phase 4 is the taxi suite finishing with a worker killed mid-run. `tests/kind_taxi.sh` runs it on kind after the phase-2 gate and the shuffle: the eight queries again, 20 passes each, with one of the three worker pods deleted with no grace period once the first query is done, as a node failure would. Kubernetes starts a replacement, which joins the head. Every pass must equal one process, and the head's `dista_tasks_retried_total` must be at least 1. First run: the dead worker's 2 tasks in flight ran again elsewhere, and all 160 query passes were exact. The taxi results are small, so they live at the head and nothing the dead worker held was needed; a job whose stored results die with their worker fails instead (see "Failure handling"). Not in CI, like the rest of `kind_taxi.sh`: the table is 1.3 GB.

### Admission control (done)

A driver's `remote` writes a frame and returns, and the head read every connection as frames arrived, so a driver could queue any number of tasks: ten million submissions were ten million tasks in the head's memory. Now the head admits them. While the tasks queued or waiting on inputs reach `DISTA_MAX_QUEUED` (default 100,000), or their arguments' bytes `DISTA_MAX_QUEUED_BYTES` (default 1 GiB), it stops reading drivers. Their frames wait in the socket, the driver's send buffer fills, and `remote` blocks until workers drain the queue. It's backpressure through TCP's flow control, with no frame or protocol of its own, and nothing changes in the client.

- **A driver is read 1 MiB at a time**, not until its socket is empty, so the frames past the limits wait in the kernel's buffers, not the head's. Those already read when the queue filled are handled as room comes back, before the next poll: no poll would report them.
- **Only drivers are paused.** Workers and observers are always read, and so are clients inside a task: pausing one would hold its worker, and with every worker held nothing would drain.
- **Everything else a paused driver sends waits too**, releases among them. That's safe: the queued tasks need nothing more from it to run.
- **0 turns a limit off.** The head's metrics show `dista_queued_bytes`, `dista_admission_paused` and `dista_admission_pauses_total`.

**A driver that doesn't read** what the head sends it, busy elsewhere, would grow the head's output buffer by every result. Past `DISTA_MAX_DRIVER_BUFFER` bytes waiting for it (default 256 MiB), its queued tasks aren't sent to workers until it reads; its queue then fills, and admission stops its submissions. That would deadlock a driver blocked in `remote`, which isn't reading either, so the client reads the head's frames while a write would block: results move into the driver while it waits. Tasks' clients are exempt, as above. `dista_drivers_behind` counts the drivers past the limit. Gate: a driver submits 2,000 tasks with 60 KB results and sleeps 2 s; with room for 4 MB, 1,919 tasks were still waiting, and without the limit none.

**A queue that never empties** is the normal state under backpressure, so it has to hold only what's queued. It used to clear its list only once every task in it was handed out: while a driver kept it full, every task it ever handed out stayed in the list, arguments and all, and `dista_queued_bytes` didn't count them. A task handed out is now moved out of the list into the running set, leaving an empty slot, and once the empty slots are half the list the queued tasks move down to its start. The arguments are copied neither there nor into the frame sent to the worker. Gate: `tests/test_head_queue.mojo` keeps 200 tasks queued through 2,000 rounds of dispatch; the list never passes twice that, and holds exactly the bytes `dista_queued_bytes` reports. In `bench/fanout.mojo`'s backpressure run, 200,000 tasks with 500-byte arguments through a queue capped at 10,000, the head's peak memory went from 176 MB to about 95 MB.

Not covered: small results stay at the head until their driver releases them, so a driver that never releases its refs still grows the head's memory (see "Freeing results" below). And a driver past its buffer's limit holds the first `LOOKAHEAD` (64) queued tasks of its program, so another driver of the same program waits behind them until it reads.

Gate: `tests/test_admission.mojo`. With room for 8 tasks, or for 5 MB of arguments, 200 slow tasks with 500 KB arguments (100 MB, far more than the sockets buffer, which on Linux grow to several MB) take 2.1 s to submit to 2 workers, against at least 0.77 s for the workers to run the ones that don't fit; with no limit, a moment. The first version read a driver's socket dry, which on Linux pulled most of 20 MB into the head before the limit could act, and CI caught it. A chain of 100 tasks and a gather over them, with room for 4, still finishes.

### Freeing results: `take` (done)

A result is kept until its driver releases its ref: in the driver, which keeps every result `get` returned; at the head, which keeps every small result it forwarded, since a later task may take it as input; and on the worker holding a large one. A loop that only calls `get`, as a port of a single-machine loop does, grows all three by every result, and the failure comes hours into a long job, at the head, far from its cause ([#98](https://github.com/magmalake/dista.mojo/issues/98)).

- **`rt.take(ref)`** is `get` then `release`: the result, freed everywhere once no submitted task still needs it. A small one is decoded from the bytes it drops, not from a copy. `rt.take(refs)` takes a list in order. The README and the examples read with it; `get` stays for a result read more than once.
- **Not automatic.** Releasing a ref when it goes out of scope needs an `ObjectRef` that isn't `ImplicitlyCopyable`, so every ref copied into a list, a struct or a task's argument would need an explicit copy or move: a break in every program. Releasing on first read would break the re-read `get` allows. `take` is the explicit, compatible version.
- **Visible.** The head counts the objects each driver holds. `dista status` prints it per driver, `--json` as `driver_objects`, `/metrics` the largest as `dista_driver_held_objects_max`, and the head logs a driver once it holds `DISTA_WARN_HELD` objects (default 100,000; 0 turns it off) and again each time that doubles, naming `take` and `release`.

### Kubernetes: dista and orca

dista runs in the pods it's given and creates none. orca's scheduler creates them for a pipeline's runs ([orca's K8S.md](https://github.com/magmalake/orca.mojo/blob/main/K8S.md)), so there is no dista operator: it would be a second thing creating pods, beside the one that already holds the permissions, the budgets and the cleanup.

| | dista | orca |
|---|---|---|
| Pods | The image, one for every role, and what each role needs from its environment: `DISTA_ROLE`, `DISTA_HEAD`, `DISTA_ADVERTISE`, `DISTA_NODE`, `DISTA_STORE_BYTES`, `DISTA_METRICS_PORT` | Creates a head Pod and Service, the workers and a driver Job per run, labelled `orca.run=<id>`, and deletes them when the run ends |
| Size | Uses every worker that joins, whenever it joins | Sets it from the pipeline's `workers=`, within `ORCA_VCPU_BUDGET` |
| A worker lost | Runs its tasks again elsewhere; fails a task that needed a result it held | Runs the failed step, then the run, again |
| Scaling down | Drains a stopped worker (below) | Decides when; today only at a run's end |
| Signals | `dista_queue_depth` and `dista_workers` on the head's `/metrics` | Reads them if it ever sizes a running cluster ([#76](https://github.com/magmalake/dista.mojo/issues/76)) |
| Plain manifests | `deploy/k8s/` for a long-lived cluster without orca, which a HorizontalPodAutoscaler on `dista_queue_depth` can scale | - |

### Draining a stopped worker (done)

Kubernetes stops a pod with SIGTERM, then kills it once its grace period (30 s by default) runs out. Before, a worker exited at SIGTERM, so a stopped pod was a worker lost: its running tasks ran again elsewhere, and its results were gone. Now it drains:

1. **SIGTERM wakes the worker's loop.** A signal handler can't reach a Mojo variable, so the worker makes a pipe and duplicates its write end onto a fixed descriptor, 250, which the handler writes a byte to (`signals.mojo`); the loop polls the read end. A second SIGTERM ends the worker at once. The head still exits at SIGTERM.
2. **The worker says drain**, and the head sends it no more tasks or actors. It runs what it was sent.
3. **The head moves its results.** For each result the worker holds, the head picks another worker, on the same node if there is one, else the least busy, and sends it adopt with the result's location. That worker maps the file or fetches it, stores it as its own, and answers adopted with the new location. The head records it, and sends the owning driver the new location too. A task waiting on a result that hasn't moved yet stays queued until it has.
4. **Locations are written as tasks are sent.** A task-inputs frame used to be built when its inputs settled, so one that sat in the queue could name a worker that had since left. Now the head writes it at dispatch, from where each input is then.
5. **The head lets it go** once it runs no task, holds nothing, and every task sent its old locations before it began draining has settled, since such a task may not have fetched yet. It says stop. The worker serves fetches for one second more and exits 0.
6. **A driver holding an old location** (it doesn't read the head's frames until it waits) finds the file gone or the worker unreachable, reads what the head has sent since, and tries the new location.

`DISTA_DRAIN_SECONDS` (default 25) bounds the drain; past it the worker leaves anyway, and what it still holds is lost, as before. A result no other worker could take (there's none left, or the fetch failed) goes the same way. **An actor on a draining worker moves.** The head holds its new calls, asks its worker for a checkpoint after the calls it was sent, and keeps the worker until that's written. Then it restores the actor on another worker from that checkpoint, as a restart would, and sends it the held calls: no call runs twice, and it's not counted as a restart (`dista_actors_moved_total`). Without `DISTA_CHECKPOINT_URI` the checkpoint fails; the held calls go on to the draining worker, and the actor restarts when the worker leaves, replaying its calls, as when its worker dies. `tests/drain.sh` checks it: 500 calls, SIGTERM to the actor's worker, 500 more while it drains; every answer is exact, the actor is in a new process, restored rather than built, and the head counts 1 move and no restart. The head's metrics count `dista_results_moved_total` and `dista_workers_draining`; a worker's, `dista_worker_results_adopted_total` and `dista_worker_draining`.

Gate: `tests/drain.sh` runs a head, three workers and a driver as processes. Once 30 large results are stored and six slow tasks are running, one worker gets SIGTERM. It finishes its slow tasks and leaves by itself; its 10 results move; the driver reads all 30 and 30 more tasks check them; the head counts no task failed and none run again. It runs with the node store and with it off (`DISTA_SHM=0`), where results move over sockets. On kind, `tests/kind_taxi.sh` ends with the shuffle for 20 passes and a worker pod deleted with its grace period: every pass exact, and in the first run 48 map outputs moved and no task ran again. Its crash test now kills the worker with SIGKILL from its node, since deleting the pod, even forced, sends SIGTERM first and the worker drained.

### Worker slots (done)

A worker ran one task at a time: `pipeline` only sent the next one ahead. On AWS a 4-vCPU census worker running gharchive hour tasks (download, gunzip and parse, mostly single-threaded, then a multi-threaded Parquet write) sat at about 30% CPU ([#120](https://github.com/magmalake/dista.mojo/issues/120)). `DISTA_WORKER_SLOTS` (default 1; 0 is one per core) lets a worker run that many tasks at once.

- **Threads beside the loop.** With more than one slot, a worker starts that many executor threads (`executors.mojo`, on the threads tin's mutex, condition variable and thread handles; each thread has a 64 MiB stack, reserved, not committed, since macOS gives other threads 512 KiB). The event loop stays on the main thread: it keeps reading the head, serving fetches, fetching inputs and answering `/metrics` while tasks run. With one slot nothing changes: no threads start, the hello is byte for byte the same, and the loop runs each task itself, as before.
- **The hand-off.** One job per slot under a mutex. The loop builds a task's arguments from its inputs as it starts it, as before, fills an idle slot's job and marks it started; the slot's executor runs the task, marks it done and writes a byte to a pipe the loop polls. The loop alone moves a slot from idle to started and from done to idle, so it knows the free slots without the lock. An executor touches nothing but its job and its own `TaskContext` (a `CtxTask`'s client: one per slot, so two tasks never share a connection).
- **The store stays single-threaded.** The loop takes each finished job back and stores and reports its result exactly as a worker with one slot does: the node store, spilling, `_objects` and the head connection are only ever touched on the loop's thread, so they need no lock.
- **The head counts slots.** A worker with more than one slot sends them in its hello, after its address; a worker without them (one slot, or from before slots) counts as 1, and a head from before slots still accepts a one-slot worker's hello. The head sends a worker its slots plus `pipeline - 1` tasks, so a slot that frees has the next one at hand; with one slot that's `pipeline`, as before. Dispatch rounds still go round-robin, one task per worker per round, up to the largest worker's capacity.
- **Failures are as before, per task.** Everything the head knows is per task: a worker that dies has every task it was sent run again elsewhere (up to `DISTA_TASK_RETRIES`, as before), all its running ones included; a cancelled running task's result is dropped when it comes; `DISTA_TASK_TIMEOUT` fails each task on its own. A drain waits for every running task: the head lets the worker go only once nothing is in flight there. A worker that rejoins a new head drops the results of tasks it started for the old one, since their drivers resubmit them. One leaving with tasks still running (past `DISTA_DRAIN_SECONDS`, or its head gone in local mode) can't interrupt them: it detaches its executors and exits.
- **Actors serialize.** An actor's frames (create, call, checkpoint, kill) run on the loop's thread, one at a time and in order; a worker hosting an actor is sent no tasks.
- **Memory.** N slots hold N tasks' arguments and results at once, where one slot held one: a worker's peak is roughly N times a task's, plus the `pipeline - 1` waiting (whose inputs aren't built until they start). Size `DISTA_WORKER_SLOTS` to the memory as well as the cores, and to the task: one that already uses every core (a large Parquet write) gains little from a second slot.
- **Visible.** A worker's `/metrics` has `dista_worker_slots` and `dista_worker_tasks_running`; the head's has `dista_slots` (across its workers) beside `dista_tasks_running`; `dista status` shows a worker's slots when not 1, and `--json` gives each worker's `slots`.
- **Your tasks must be thread-safe.** Two tasks run at once in one process: a task that keeps global state, or calls a library that isn't safe from several threads, needs one slot.

Gates: `tests/test_executors.mojo` (the hand-off alone: concurrency, errors, 2,000 jobs through 3 slots each back once, leaving with a job running), `tests/test_slots.mojo` (local mode: one slot runs one at a time; 8 naps of 0.5 s on 4 slots take about 1 s; CPU-bound tasks speed up; mixed small and stored results across workers stay straight; a worker killed with 4 running has all 4 run again on the other, once each, and the other's 4 once; cancelling 2 of 4 running; SIGTERM with 4 running finishes them, none again, and the worker exits 0; an actor's calls never overlap). The other suites run unchanged with one slot. `bench/slots.mojo` (`pixi run bench-slots`) measures a CPU-bound fan-out.

### Sizing from the grant

A hand-set `DISTA_WORKER_SLOTS` is right for one machine and one task mix, and wrong after a rescale: too high and the worker spills or meets the OOM killer, too low and cores sit idle ([#123](https://github.com/morca-dev/dista/issues/123)). With `DISTA_WORKER_SLOTS=auto` a worker sizes itself from the grant morca gives the run (`sizing.mojo`):

- **Slots** are the grant's CPUs (`MORCA_GRANT_CPUS`), at most its memory over `DISTA_TASK_MEMORY_MB` when a task's size is given, at least 1. A local-mode `Runtime` divides the grant among the workers it forks; a worker started on its own (`DISTA_ROLE=worker`) takes the whole grant. Without a grant, a slot per core and no budget.
- **A memory budget.** The grant's memory (`MORCA_GRANT_MEMORY_MB`, divided the same way) holds the worker's tasks beside its own memory (what's resident once its executors start): it runs as many as fit, each taken at `DISTA_TASK_MEMORY_MB`, or at what its footprint shows if more (what's resident past its own, over the most tasks it ran at once). Without a size, the first task runs alone and its footprint sizes the rest. What's resident isn't a measure of what's in use: the allocator keeps the memory a finished task freed (`malloc_trim` doesn't return it) and the next task reuses it, so a worker's resident memory is its footprint at its peak. Gating on it held back tasks that fit, and once past the budget it stayed past. One task always may run, so a task larger than the budget runs alone rather than never.
- **Tasks wait at the head.** The worker tells the head how many tasks it has room for (`KIND_CAPACITY`, between 1 and its slots), whenever that changes; the head sends it that plus `pipeline - 1`, so the rest stay queued where another worker with room takes them, and admission control upstream works as before.
- **The store** keeps to half the budget when `DISTA_STORE_BYTES` is unset, so results spill only once the grant's memory is in use.
- **Mixed versions.** Head and workers may differ mid-deploy, and either side drops a peer for a frame kind it doesn't know. So a head says it reads `KIND_CAPACITY` with a `KIND_FREE` of object 0 on each worker's hello, which names no object: a worker from before frees nothing. A worker sends `KIND_CAPACITY` only after that, and again only after a rejoined head says so; under an older head it still holds tasks past its budget, though they wait at the worker.
- **Visible.** A worker's `/metrics` adds `dista_worker_admit`, `dista_worker_memory_budget_bytes`, `dista_worker_resident_bytes` and `dista_worker_memory_holds_total`; the head's adds `dista_slots_admitted`.

- **Adaptive in flight.** A worker keeps at most a count of tasks in flight (`InFlight`): it starts at one and, over windows of at least 200 ms and as many finished tasks as are in flight (at least three), doubles while throughput rises 5% or more, then adds one at a time, holding once it's flat. It grows only in a window where the count was reached, and never past what fits the budget, which lowers it at once. It backs off by a quarter (at least one) on PSI memory pressure past 10% (`some avg10`, from the worker's cgroup v2 `memory.pressure`, else `/proc/pressure/memory`; nothing on macOS or a kernel without PSI), on results spilled, or on tasks 1.5 times slower with throughput flat. Each change is printed (`dista worker: tasks in flight 4 -> 6 (throughput rising, ...)`) and in `/metrics`: `dista_worker_inflight_limit` and `dista_worker_inflight_changes_total`.
- **Learned sizes.** A worker records, per kind of task, the resident memory a task added while it ran alone (`Learned`): alone, what it added is its own, and the slow start's first window runs at least three alone. Freed memory stays resident and is reused, so a later run may add nothing; the most seen is kept. A task is taken at the largest of `DISTA_TASK_MEMORY_MB`, the most a kind took alone, and the footprint over the most tasks run at once; a learned size fills only 85% of the budget beside the worker's own memory, for the task bigger than any seen. `dista_worker_task_memory_estimate_bytes` shows it. On `bench/sizing.sh`'s mix without a size, the worker settles at six in flight and keeps inside its 4 GB grant (3.3 GB), within 5% of hand-set 6's throughput; `pixi run bench-sizing` exits 1 if it doesn't keep inside.
- **Dispatch ties.** In each dispatch round the head offers a task to the workers with the most room first (capacity less what's in flight), and among equals in connection order, as before. Rotating where ties start was tried and left out: it made `tests/peer_loss.sh` miss its 15 s deadline about one run in fifteen on Linux, and the cause isn't found yet.

A number in `DISTA_WORKER_SLOTS` works exactly as before: no budget, no adapting.

Gates: `tests/test_sizing.mojo` (the sizing's arithmetic, a footprint larger than the size included; the head sends only what a worker has room for; a worker tells only a head that announced it reads that, a rejoined one included, and a worker with a number of slots takes the announcement as nothing; four naps on a worker over its budget run one at a time, and on one whose grant fits two, two at a time; the in-flight count's slow start, holding, caps and back-offs on synthetic windows; what a task took alone is learned and one run beside others isn't; PSI's text parsed; a 16 and 128 MB mix with no size keeps inside a 640 MB grant; a tie goes to the worker with the most room). `bench/sizing.sh` (`pixi run bench-sizing`) compares `auto` with hand-set slots on a memory-heavy mix.

### Autoscaling

A running job's workers grow while tasks wait and shrink once they're idle ([#76](https://github.com/magmalake/dista.mojo/issues/76)). dista still creates nothing ([VISION.md](VISION.md), "Not a cluster manager"): it says how many workers it wants and which ones may go, and whatever owns the machines starts and stops them. Under orca that's the scheduler, which already holds the permissions, the budget and the cleanup; for a long-lived cluster without orca, it's a small loop around `dista status --json` or a HorizontalPodAutoscaler on the head's metrics, as now. orca's first use is its `ec2` runner on on-demand instances, where an idle worker is money, so scaling down matters as much as up.

Three pieces, each usable alone:

1. **Demand, from the head.** `dista status --json` (and the observer status frame it reads) adds, beside what it shows today: tasks queued and ready, tasks waiting on inputs, tasks running, actors waiting for a worker; and per worker its address, node, tasks in flight, seconds idle (no task in flight and none queued that it could take), bytes of results it holds, actors it hosts, and whether it's draining. The head's `/metrics` gets the same as gauges (`dista_tasks_ready`, `dista_workers_idle`).
2. **Draining a worker by name.** `dista drain <worker-address>` asks the head to drain that worker, which then goes exactly as a SIGTERM'd one does ("Draining a stopped worker"): no new tasks, its results moved, its actors moved when there's a checkpoint store, then it exits 0. A provider that can't signal the worker's process (an EC2 instance seen from another machine) drains it this way and lets the instance's own script terminate it when the worker exits. The head refuses to drain the last worker while tasks are queued.
3. **A policy, as a pure function.** `dista.scale.decide(demand, policy, now, pending=0, short_since=0) -> Decision` (import it from `dista.scale`): `policy` holds `min_workers` (default 1, and it may be 0), `max_workers`, `tasks_per_worker` (default the head's pipeline depth), `up_after` (default 5 s: tasks ready that long with no free slot start workers), `idle_before_down` (default 60 s), and `max_step` (most workers started at once, default 4). The decision is how many workers to start and which ones to drain: idle ones past `idle_before_down`, fewest held bytes first, none hosting an actor without a checkpoint store, never below `min_workers`. It also counts workers asked for but not yet joined, which the provider passes in, so a slow boot isn't asked for twice. It has no clock or I/O of its own, so it's tested on tables of demand over time, and fuzzed.

A Spot interruption, where a deployment allows Spot, is the same drain: the instance's script sees the two-minute notice in the instance metadata and sends the worker SIGTERM. Nothing here depends on it.

### Autoscaling PRs

| # | PR | Gate | Size |
|---|---|---|---|
| 1 | **Demand in `status --json` and `/metrics`**, and `dista drain <worker>`. Done. | `tests/drain.sh` also drains a worker by name from an observer, with the same checks as for SIGTERM; `status --json` reports ready, waiting and running counts that match a driver's submissions, and idle seconds that grow for a worker given nothing. | ~500 |
| 2 | **`dista.scale`**: the policy and its decision. Done; `min_workers` may be 0, and the last worker drains only with no work left and nothing held. | `tests/test_scale.mojo` over tables of demand (a burst grows to `max_workers` in steps of `max_step`; idle workers drain after `idle_before_down` down to `min_workers`; a worker holding an actor with no checkpoint store isn't drained; pending workers count) and `fuzz/fuzz_scale.mojo` (a decision never goes outside the range). | ~400 |
| 3 | Done, from zero workers and back to zero. **`tests/autoscale.sh`**: a head, one worker and a provider loop in shell that starts workers as processes and drains them with `dista drain`, from `decide`'s output (`dista scale --once` prints it). | 200 tasks of 0.5 s with `max_workers=6`: the job grows to 6 workers and back to 1 after it, every result is exact, no task runs twice and no result is lost. | ~300 |

orca's side (its ec2 runner as the provider, `--workers 1..12`, the budget) is orca's DESIGN.md, phase 6.

## Streamed results (plan, 2026-11-26)

A task returns once, so everything it makes is in memory until it ends, and
nothing downstream starts before then. A `TaskMany` has several results, but
their number is fixed before it runs and they are all answered at its end.
A read of a file that can't be split (a gzip of JSON lines, say) needs
neither: it should hand over each batch as it's made, hold none of them, and
slow down when nobody reads. This is the second step of morca's
[docs/layers.md](https://github.com/morca-dev/morca/blob/main/docs/layers.md),
after `rt.wait`, and what `dista.flow`'s read operator runs on. It is Ray's
generator task.

```mojo
def read_lines(path: String, mut out: Emit[RecordBatch]) raises:
    for batch in batches_of(path):
        out.put(batch)          # an object of its own; blocks while the window is full

comptime ReadLines = TaskStream[String, RecordBatch, read_lines]

var s = rt.stream[ReadLines](path, window=16)   # a StreamRef[RecordBatch]
while True:
    var r = rt.next(s)                          # Optional[ObjectRef[RecordBatch]]
    if not r:
        break                                   # the task ended; an error raises here
    use(rt.take(r.value()))
```

### What a stream is

- **Each `put` is an object like any other.** It is small or stored, mapped
  or fetched, spilled, released and given to other tasks exactly as a task's
  result is. Nothing downstream knows it came from a stream.
- **Item IDs are the stream's own, counted up.** A stream's ID is an object
  ID from its driver, and item *k* is that ID plus 1 plus *k*. The driver
  sets aside the 2^20 IDs after the stream's, as a `TaskMany` may have at
  most 2^20 results, so nobody is asked for IDs while the task runs. A
  `put` past that fails the task, saying so.
- **The stream's own object is its end.** When the task returns, the worker
  answers the stream's ID with the number of items, as a result. If the
  task raises, it answers it with the error. So "has it ended" is `ready`
  on one more object, and nothing else is new to a driver's bookkeeping.
- **`rt.next(s, timeout=-1)`** waits until item *k* or the end has settled,
  and returns the item's ref, or nothing once the end says there are no
  more. Items made before an error are all returned before `next` raises
  it. With a timeout it raises "timed out", as `get` does.
- **Waiting on several streams** is `rt.wait` on ids: `s.next_id()` is the
  item `next` would return, and `s.id` is the end.
- **`next` releases the end when it reads it**, so a stream read to its end
  leaves nothing behind but the items still held. `rt.cancel(s)` and
  `rt.release(s)` act on `s.id`: releasing a stream not yet ended cancels it.
- **An item exists once it's answered.** A task can't be submitted on an
  item `next` hasn't returned.

### The window

`put` blocks while the items put less the items `next` has returned are
`window` or more (default 16; 0 never blocks). The driver says how many it
has taken in a credit frame, which the head passes to the stream's worker.
A stream nobody reads therefore holds `window` items and stops. Releasing
an item is separate, and frees it as it does any result.

The window counts items, not bytes, because a reader's budget is in batches
(a flow's operator has so many in flight). A window in bytes can be added
beside it.

### On the worker

A task's function runs on the worker's loop thread with one slot, and on a
slot's thread with more. Storing a result and talking to the head belong to
the loop thread alone. So `Emit` has two ways to hand over an item, chosen
by the worker, and the function sees one `put`:

| | One slot | Several slots |
|---|---|---|
| Handing over | `put` stores and reports the item itself: it is on the loop's thread. | `put` leaves the encoded item in its slot's mailbox (a mutex and a condition, as a job's hand-off) and wakes the loop, which stores and reports it. |
| A full window | `put` runs the loop's I/O (the head, fetches, `/metrics`) until a credit comes. It starts no other task. | `put` waits on the mailbox's condition; the loop signals it when a credit comes. |

So a one-slot worker keeps serving its results while its stream waits, and
memory in the mailbox is bounded by the window too: at most one item waits
there per `put`.

### On the wire

| Kind | Sent by | Payload |
|---|---|---|
| 36 task-stream | driver to head, head to worker | the window, u64, then the encoded argument |
| 37 credit | driver to head, head to the stream's worker | how many items the driver has taken, u64 |

| 38 stream-stop | head to the stream's worker | none: the task's next `put` raises `cancelled` |

Items and the end travel as the result, stored and error frames there are.
An item's frame carries its stream's ID in the task-ID field, which is how
the head knows whose it is.
A stream on other tasks' results is a task-after with a `STREAM` flag (8),
the window following the flags byte as a `TaskMany`'s count does. A head
from before streams drops a peer that sends kind 36, as it does for any
kind it doesn't know: a generic `dista head` must be as new as the program.

### Failures

| What happens | What the driver sees |
|---|---|
| The task raises after *k* items | The *k* items, then the error from `next`. |
| Its worker goes away before any item was answered | Nothing: the task runs again elsewhere, within `DISTA_TASK_RETRIES`. |
| Its worker goes away after an item was answered | The end fails with `worker lost while running this stream, after some of its items were answered`, the rule a `TaskMany` has. Stored items it held are lost with it, as any result is. |
| `rt.cancel(s)`, or its driver leaves | The task's next `put` raises `cancelled`, so a stream stops where a task can't be stopped. Items already answered stay until released. |
| Its worker drains | The drain waits for the task, as for any running task; its items move with the worker's other results. |
| The head restarts | A stream that had not ended fails with `stream interrupted: the head restarted`. Its driver doesn't resubmit it, since items it already took would come again. The driver's replay skips a stream's item IDs rather than walking 2^20 of them. |

Running a failed stream again is its caller's: a flow re-runs the read, and
morca the step.

PR 3 found the retry rule already in place from PR 1, and a rejoining worker
already stopping its streams from PR 2; both are tested now
(`tests/stream_loss.sh`, `tests/drain.sh`, `tests/head_restart.sh`, and a
stream in `tests/chaos.sh`'s workload). What differs from the plan:

- **The driver's replay** gives back only the items it still holds,
  collected from its own tables, and fails an unended stream there. It keeps
  every stream's ID it submitted for its whole life, to know which ranges to
  skip.
- **A stream on other results** takes one ref, `rt.stream[T](ref)`. A list
  of refs, as `remote` takes for a `Seq`, isn't there yet: the wire carries
  it, the API doesn't.
- **A resume after a failed send** lost the answers still readable on the
  old connection, since the driver closed it unread. The head-restart test
  hit this once its stream sent credit first; the driver now reads what's
  left before it reconnects.
- **A released input** stayed held at the driver for its unsettled tasks, but
  the head was told at once, and freed it as soon as those tasks ran. If the
  head then died before their answers came, the resumed driver claimed an
  input no worker had, and the tasks waited for ever. Reading what's left
  made that likely: `chaos.sh` seed 2 hung on Linux. The driver now sends
  the release once those tasks have settled on its side.
- **A stream holds its slot until it's read**, unlike a task, which ends by
  itself. The head pipelined tasks onto a worker whose one slot a blocked
  stream held, and placed an actor on such a worker when it was the only one
  yet: both waited for a driver that might be waiting on them (the
  head-restart test's actor never checkpointed when its workers started
  late). A worker whose slots all hold streams is now sent no more tasks,
  and an actor waits for a worker that runs no stream.
- **A stream parked for its inputs** on a worker now starts halted if the
  head stops it meanwhile, as one waiting to start already did.

### Not in this plan

- **A stream as a task's input.** Its items are refs, and go to tasks one
  at a time or in a list, as today.
- **Streams from actors' methods.** A method's result stays one object.
- **A window in bytes**, and credit that follows `release` rather than
  `next`.

### PRs

| # | PR | Gate | Size |
|---|---|---|---|
| 1 | **`TaskStream`, `Emit`, `rt.stream`, `rt.next`**, with one slot and with several, no window yet: task-stream, the item IDs, the end object, the head counting a running stream's items. | `tests/test_stream.mojo`: 1,000 small items and 20 stored ones arrive in order and exact, on 1 and on 4 slots; the first item is read while the task still runs; an error after 5 items gives 5 items and then the error; an empty stream ends at once; items feed other tasks; `rt.wait` picks the stream with an item among three. | ~900 |
| 2 | **The window and cancelling**: credit, `put` blocking both ways, `rt.cancel(s)` and a departed driver raising in `put`. | A stream of 10,000 items of 1 MB read at 50 a second keeps its worker under a fixed size; an unread stream stops at `window` items; a one-slot worker serves a fetch while its stream is blocked; a cancelled stream's task ends within a second. | ~600 |
| 3 | **Failures**: the retry rule, drain, head restart, the `STREAM` flag on task-after, the fuzzers' and `chaos.sh`'s share. Done. | A worker killed before the first item: the stream completes elsewhere. Killed after: the end fails as above. `tests/drain.sh` with a stream running. | ~500 |

### Defaults (confirmed 2026-11-26)

| Default | Chosen | Alternative |
|---|---|---|
| Window | 16 items | Ray's is unbounded unless set |
| What gives credit | `next` returning the item | releasing it, which bounds what's held and not only what's unread |
| Most items | 2^20 a stream | a second ID range asked of the head when the first runs out |
| A stream cut by a head restart | fails | the driver resubmits and skips the items it took, which needs tasks to emit the same items in the same order |

## Worker groups (plan, 2026-11-26)

Every worker of a job is the same to the head: a task goes to whichever has
room. A job with a model on a GPU can't say that the model runs on the GPU
workers and the decoding on the others. This is the third step of morca's
[docs/layers.md](https://github.com/morca-dev/morca/blob/main/docs/layers.md),
and what `dista.flow` needs to put an operator on the machines it was sized
for.

```mojo
comptime Tokenize = Task[String, Tokens, tokenize]                   # no group
comptime Encoder = Actor[Model, String, load_model, group="gpu"]     # only on gpu workers
comptime Embed = Method[Encoder, Tokens, Vectors, embed]             # runs where its actor is
```

```sh
DISTA_ROLE=worker DISTA_GROUP=gpu DISTA_HEAD=head:7100 ./job    # a worker of group gpu
```

Ray counts CPUs, GPUs and custom resources per task and per node. Here
whatever started a worker already sized it (its slots and memory come from
its grant), so the head only routes by a name.

### What a group is

- **A name, one per worker.** `DISTA_GROUP` names a worker's group: 1 to 32
  bytes of lowercase letters, digits, `-` and `_`. A worker without one is
  in the group with the empty name. The head only compares names: what
  `gpu` means is between the job and whatever starts its workers.
- **A task's group is part of its type.** `Task`, `Task2`, `Task3`,
  `TaskWith`, `TaskMany`, `TaskStream` and `Actor` take `group=`, and
  `TaskLike` gets `group()`. So a task's group is fixed where it's declared,
  like its function, and the same function can't be in two groups (its wire
  ID is its function's name; the registry check refuses the second).
- **Exact match.** A task runs only on a worker of its group, and an actor
  is placed only on one. A task with no group runs only on workers with no
  group, so it never takes a GPU worker's slot. A method runs where its
  actor is and has no group of its own.
- **Everything else is as before, within the group**: slots, capacity,
  the pipeline, placement by data location, retries after a lost worker
  (on another worker of the group). Results are not grouped: any worker
  fetches from any other, and a draining worker's results move to any
  worker.

### On the wire

- **The hello.** A worker with a group sends its slots (even when 1) and
  then its group: a length byte and the name. A worker without one sends
  the hello it sends today, so a head from before groups still takes it.
- **A table, not a field per task.** The head is generic and doesn't know a
  program's tasks, so a driver whose registry has a group sends one frame
  after its welcome: kind 39, groups, a count and per task its ID and its
  group's name. The head keeps it per driver and looks a task's group up
  when it queues it. Task frames don't change. A resuming driver sends it
  again before its replay. A task's own client (`CtxTask`) sends it too.
- **Mixed versions.** A program with no group sends nothing new. One with
  groups needs a head that knows kind 39 and the longer hello; an older
  head drops the peer, as for any kind it doesn't know.

### With no worker of the group

- **A cluster waits.** The task stays queued and shows as demand for its
  group, which is how a pool learns to grow it. `dista status` shows a
  group with tasks and no workers.
- **Local mode fails at once**, with `no worker of group gpu`, since nobody
  will add one. `Runtime(workers=4, groups="gpu=1")` forks one more worker
  in group `gpu` beside the four with none, so a job with groups runs and
  is tested on one machine.
- **Draining.** The head refuses to drain the last worker of a group while
  tasks of that group are queued, as it does today for the last worker. An
  actor moves only to a worker of its group.

### Demand per group

- **`dista status --json`** gives each worker's `group`, and a `groups`
  list: per group its workers, slots, tasks ready, tasks running and actors
  waiting. The counts at the top stay, as totals. The head's `/metrics`
  gets the same gauges with a `group` label.
- **`dista.scale`**: `demand.of(group)` is the demand of one group, in the
  shape `decide` takes today, so a provider calls `decide` once per group
  with that group's policy. `dista scale --once --group gpu` prints one.
  `decide` itself doesn't change.

### Not in this plan

- **Several groups per worker**, or labels matched by expressions.
- **A group chosen per call** (`rt.remote[T](x, group=...)`).
- **Counted resources** (half a GPU, 4 CPUs a task).
- **Tasks that run anywhere** when they name no group.

### PRs

| # | PR | Gate | Size |
|---|---|---|---|
| 1 | **Groups for tasks**: `DISTA_GROUP` and the hello, `group=` on the task types, the groups frame, dispatch by group, local mode's `groups=`, the group in `dista status`. Done; see "PR 1 against the plan" below. | `tests/test_groups.mojo`: of 200 tasks in two groups, each runs on a worker of its group (it returns its worker's group); tasks with no group never run on a grouped worker; a `TaskMany` and a stream keep to their group; a task of a group with no worker fails at once in local mode; a worker killed mid-run has its tasks run again inside the group. A program without groups sends the bytes it sent before. | ~600 |
| 2 | **Actors and failures**: placement by group, restore and move on a drain inside the group, the drain refusals, a head restart (workers rejoin with their group, the table is sent again), the fuzzers' share. Done; see "PR 2 against the plan" below. | An actor with `group="gpu"` is built on the gpu worker with three others idle; with two gpu workers, a drained one's actor moves to the other; `tests/head_restart.sh` with a grouped task and actor. | ~400 |
| 3 | **Demand per group**: `status --json`, `/metrics`, `demand.of`, `dista scale --group`. Done; see "PR 3 against the plan" below. | `tests/autoscale.sh` with two groups: tasks of group `b` queued grow `b` alone, and it drains back alone. | ~400 |

### PR 1 against the plan

- **`group_name()`, not `group()`.** `Task[Int, Int, square, group="gpu"]` and `Actor[Model, String, load_model, group="gpu"]` compile as written (a defaulted `StaticString` parameter after the function), but Mojo refuses a member with a parameter's name, so `TaskLike`'s method is `group_name()`. `CtxTask` and `CtxMethod` take no group.
- **The groups frame** is a count (u64), then per task its ID (u64), a length byte and the name. The head checks every name, as it does a hello's.
- **Queues.** A task's queue was its program's; now it's its program's and its group's (`queue_key`: the registry hash for no group, else the hash mixed with the group's), and a worker takes from the queue of its program and group. Locality and `_wanted` (idle seconds) compare that key.
- **Local mode** also fails a group's queued tasks once every forked worker of that group has gone, as it already failed every queued task once all had: `no worker of group gpu left`. A task with no group and no worker without one (`Runtime(workers=0, groups="gpu=1")`, which is allowed) fails with `no worker without a group`.
- **Actors were still placed by program alone**, with `group=` in the registry check and the groups frame but ignored by the head; PR 2 places them by it.
- **`dista status --json`** gives each worker's `"group"` ("" for none) now; the `groups` list is PR 3's (done).

### PR 2 against the plan

- **An actor's group** is looked up in its driver's groups frame when it's created, and kept with it. It's placed, restored after its worker is lost, and moved off a draining worker only onto a worker of its program and group, so these three were one change in `_place`.
- **Local mode** fails an actor of a group no forked worker is in, or whose every one has gone, with the message its tasks get: its create, its calls and its checkpoints. This holds for actors of no group too, which before waited for ever once every local worker had gone.
- **The drain refusal** counts the group's tasks queued, waiting for inputs and running, as the refusal for the last worker counted all of them. The message names the group (`the last worker of group gpu`), or says `the last worker without a group` when grouped workers remain; a program with no groups gets the message it got before.
- **The last worker of a group hosting an actor** drains, as the last worker hosting an actor did before: an actor never held a drain back. The actor moves through its checkpoint and, with no worker of its group left, waits, its calls held, until one joins and it's restored there. Without a checkpoint store it restarts from its constructor when one joins, replaying its calls. Refusing would keep an idle pool from shrinking to zero; an autoscaler already drains an actor's worker only with a checkpoint store (`dista.scale`).
- **Tests.** `tests/test_groups.mojo` checks placement with three workers of no group idle (and that an actor of no group waits rather than take a free gpu worker), the move and the restore on two gpu workers beside three of none (the restore from an explicit checkpoint, so it can't race the kill), local mode's failure, a `CtxTask` submitting a grouped task through its client, and the refusals. `tests/head_restart.sh` adds two gpu workers, 100 gpu tasks and a gpu actor with 200 calls, each raising off a gpu worker; both actors must be restored from checkpoints. `fuzz_head` puts task 3 in a group no worker is in and checks every placed actor is on a worker of its group.

### PR 3 against the plan

- **`groups` in `status --json`** is a list of objects with `group` (the name, "" for none), `workers`, `slots`, `tasks_ready`, `tasks_waiting`, `tasks_running` and `actors_waiting`, sorted by name. A group is listed while it has a worker, a task or an actor waiting, so one with tasks and no workers shows, and one that's done and drained goes. `tasks_waiting` (tasks waiting for inputs) is there too: the head knows each waiting task's group.
- **A group's running count is its workers'**: the tasks and calls in flight on them, so an actor's calls count in the actor's group, though a method has no group of its own.
- **The gauges have their own names**, `dista_group_workers`, `dista_group_slots`, `dista_group_tasks_ready`, `dista_group_tasks_waiting`, `dista_group_tasks_running` and `dista_group_actors_waiting`, each with a `group` label. Labelled series under the totals' names (`dista_tasks_ready{group="b"}` beside `dista_tasks_ready`) would make a sum over that name count every task twice, and a query that reads one series, an HPA's, find several.
- **The text status** adds a `groups:` section, a line per group, only once a group has a name.
- **`Demand.of`** keeps the pipeline and the checkpoint flag. From a status without `groups` (a head before them), the group with no name is the whole demand and any other is empty. `WorkerDemand` gains `group`, defaulted, so its six-argument constructor still works.
- **`tests/autoscale.sh groups`** (`pixi run test-autoscale-groups`) is the two-group scenario; the script without an argument runs the old one unchanged. Group `a` (min 1, max 3) runs 16 half-second tasks one at a time and its one worker is started by hand, so the counts can be checked with a's task running and b's 60 queued; group `b` (min 0, max 4) gets 60 at once. It checks `status --json`, the text status and `/metrics` before b has a worker, that b grows to 4 and drains to 0 while a stays at exactly 1, every result, and no retry or failure.
- **`tests/cli.sh` hung** before this PR, since the restart driver it runs got a stream (streamed results, PR 3) and gpu tasks (PR 2): with no restart coming the stream ran for ever, and no worker was in group `gpu`. The driver now cancels its stream when `RESTART_GATE` isn't set, and cli.sh starts two gpu workers and a third without a group, and expects the gpu results.

### Defaults to confirm

| Default | Proposed | Alternative |
|---|---|---|
| Where a task's group is given | on its type (`group=`) | per call, or both |
| A task with no group | runs only on workers with no group | runs on any worker, as Ray's tasks without a GPU do |
| Groups per worker | one | several, or labels |
| No worker of the group | a cluster waits, local mode fails | a cluster fails after a timeout |

## Flows (plan, 2026-11-26)

A job that puts a dataset through several stages is written by hand today:
the taxi and shuffle jobs submit every task and hold every ref themselves,
and nothing bounds what is in flight. `dista.flow` is a library for that: a
chain of operators over batches, run by an executor in the driver, in
memory that doesn't grow with the dataset. This is step 3 of morca's
[docs/layers.md](https://github.com/morca-dev/morca/blob/main/docs/layers.md),
and it is built on what steps 1 and 2 added: `rt.wait`, streams and groups.

```mojo
from dista import Runtime, StatefulTask, Task, TaskStream
from dista.flow import Flow, Map, MapWith, Read

comptime ScanFile = TaskStream[String, RecordBatch, scan_file]       # one file, batch by batch
comptime Tokenize = Task[RecordBatch, RecordBatch, tokenize]
comptime Encode = StatefulTask[Model, RecordBatch, RecordBatch, load_model, encode, group="gpu"]
comptime Append = Task[RecordBatch, String, append_file]             # returns the file it wrote

comptime Embed = Flow[Read[ScanFile], Map[Tokenize], MapWith[Encode], Map[Append]]

var rt = Runtime[ScanFile, Tokenize, Encode, Append](workers=6, groups="gpu=1")
var files = Embed.run(rt, paths)        # a List[String]: every file written
```

### What a flow is

- **Operators are task types.** `Read[T]` takes a `TaskStream`, `Map[T]` a
  `Task` and `MapWith[T]` a `StatefulTask` (below). The tasks are declared
  as any task is, and listed in `Runtime[...]` as well: a flow whose task
  isn't registered raises when it starts. morca's sketch gave operators
  bare functions (`Map[tokenize]`), which Mojo can't type: a task's
  declaration is where its result type is written.
- **The chain is checked at compile time.** Each operator has an input and
  an output type, and `Flow` asserts that each one's input is the output of
  the one before: a chain out of order fails to compile with `an operator's
  input must be the output of the one before it`. The first operator is a
  `Read`.
- **A flow takes a list of inputs**, the first operator's arguments: file
  names, key ranges, partitions. Each input is read by one stream, and
  everything made from it is tracked as that input's.
- **The last operator's results are the flow's.** `Flow.run(rt, inputs)`
  returns them all as values, by input and then in the read's order.
  `Flow.start(rt, inputs)` returns a `FlowRun`, and `run.next(rt)` returns
  one finished input at a time, its position and the refs of its results,
  or nothing once every input is done.
- **A sink is a `Map`** whose task writes and returns what it wrote. A
  flow's results are held until their input is done (see "Failures"), so
  the last operator should return something small.

*Verified* on the 1.3 nightly: a `Flow[*Ops]` over a pack of operator
types, the compile-time check between neighbours with its message, an
operator chosen by a runtime index through a `comptime for`, and tasks and
streams submitted on object IDs, since refs of several result types can't
share a `List`.

### The executor

It runs in the driver, on its one thread, inside `run` and `next`. It keeps
only object IDs: per operator, the tasks in flight and the results finished
but not yet taken by the next operator.

- **Each operator has a budget** (`Map[T, budget=16]`): its tasks in flight
  plus its finished results the next operator hasn't taken. An operator at
  its budget is given nothing more.
- **A step of the loop** goes from the last operator to the first: while an
  operator has room and the one before it has a finished result, it submits
  its task on that ref. It then waits, with `rt.wait` on IDs, for any task
  in flight or any stream's next item or end.
- **A full operator stops the one before it, back to the read.** A `Read`
  runs up to `streams` inputs at once (default 4), each a stream with a
  `window` (default 16), and fewer when the operators after it share its
  group's slots (see "Streams that hold every slot"). The executor calls
  `rt.next` on a stream only when the next operator has room, so the
  stream's `put` blocks on its window, which is the backpressure streams
  were built to give.
- **Peak objects** are therefore `streams × window` plus the sum of the
  budgets, whatever the dataset's size. Budgets count batches, not bytes,
  as the window does: a read that makes batches of a bounded size bounds
  the memory.
- **An input is released as soon as its consumer is submitted.** The head
  keeps it while that task needs it, a retry included (the driver already
  holds back a release its own unsettled task depends on).
- **Batches are processed in any order**, whichever finishes first. Each
  carries its input's position and its item's, so an input's results are
  handed out in the read's order.
- **Nothing moves between calls.** Workers finish what they were sent while
  the caller is busy between two `next`s, and the executor submits more at
  the next one.

### State on a worker

The model is loaded once per worker and used by every batch. morca's
document proposed a pool of actors for that. This plan uses a task with state
instead, the first of the defaults confirmed below.

```mojo
def load_model() raises -> Model: ...
def encode(mut m: Model, batch: RecordBatch) raises -> RecordBatch: ...

comptime Encode = StatefulTask[Model, RecordBatch, RecordBatch, load_model, encode, group="gpu"]
```

- **A `StatefulTask` is a task whose function also gets a state**, which
  its worker builds with `new` before the first call it runs, and keeps
  until it exits. It is submitted, routed by group, retried and given refs
  as any task is. Nothing changes at the head or on the wire.
- **The state is a cache, not a record.** Nothing saves it, and a call can
  land on any worker of the group, so the function mustn't depend on which
  calls came before. A model, a tokenizer or a connection fits. A counter
  doesn't, and stays an actor.
- **One state per worker process.** On a worker with several slots its
  calls run one at a time, behind a lock; the worker's other tasks still
  run beside them.
- **`new` takes no argument.** It reads what it needs (a model's name) from
  the program or the environment, which every process of a job shares.
- **The pool is the group.** How many workers hold the model is how many
  workers the group has, and demand per group (`dista scale --group`) is
  what grows it. The flow has no pool to size.

Why not actors, which exist:

| | An actor pool | A task with state |
|---|---|---|
| A batch as the argument | `rt.call` takes values only; calls on refs would be new at the head, the worker and in every replay | a task takes refs today |
| A worker lost | the head and each caller keep every call until a checkpoint covers it, and replay them; without checkpoints a loss late in a long flow replays the flow | its tasks in flight run again |
| Sizing | the executor creates and kills actors, beside the fleet scaling the group | the fleet alone |
| A worker | serves one actor and nothing else | runs any task of its group |

### Failures

- **A task whose worker dies runs again**, as any task does, up to
  `DISTA_TASK_RETRIES` times.
- **An error the function raised fails the flow**: the executor cancels what
  is in flight, releases what it holds, and `next` raises the error with
  the operator and the input it came from.
- **A loss dista reports reruns the input.** A result lost with its worker,
  a stream whose worker went after an item was answered, and a stream
  interrupted by a head restart all fail today, since dista doesn't rebuild
  results. The executor does what the head can't: it cancels everything
  made from that input, drops the results it held for it, and reads the
  input again, up to `retries` times (default 3). The input is the unit of
  retry, because a stream can't resume in its middle.
- **Results are handed out per input, once the input is done**, so a rerun
  never shows a result twice and the output is exact. What a rerun does
  repeat is side effects: a sink that wrote files leaves the first
  attempt's behind, unnamed in the results. A caller that commits the
  names it was given, as an Iceberg append does, commits each input once.
- **The cost of a loss is its inputs**, so inputs should be small: files or
  row-group ranges, not the whole dataset as one.

### Not in this plan

- **Operators that aren't one-to-one after the read**: a flat map, a
  filter that drops batches, rebatching to a size, a union, a join.
- **Shuffles inside a flow** (sort, group by, repartition): `TaskMany`
  stays the way to write one. A group-by is planned since: see "Keyed
  partitions in flows" below.
- **Budgets in bytes.**
- **A flow across steps**, or one that checkpoints: it runs inside a morca
  step, and the step is what repeats.
- **An operator's degree set from the cluster's size**: budgets are fixed
  numbers.

### PRs

| # | PR | Gate | Size |
|---|---|---|---|
| 1 | **The flow and its executor**: `dista.flow` with `Read`, `Map`, `Flow`, `FlowRun`; budgets and backpressure; results per input in the read's order; a function's error cancels the flow. Done; see "PR 1 against the plan" below. | `tests/test_flow.mojo` in local mode: 40 inputs of 50 batches through three operators give exact results in order; with the last operator held, the read stops within `streams × window` plus the budgets (the tasks count what they made); a raising task fails the flow and leaves the stores empty; a chain out of order is a `tests/compile_fail` case. | ~900 |
| 2 | **State on a worker**: `StatefulTask` in the core, `MapWith` in the flow. Done; see "PR 2 against the plan" below. | `new` runs once per worker however many batches it serves; with `groups="gpu=2"` every `MapWith` batch runs on a gpu worker, and a killed one's batches finish on the other after it builds its own state; on a worker with 4 slots no two calls overlap. | ~500 |
| 3 | **Rerun by input**: loss errors told from raised ones, the rerun, `retries`, counters per operator (`run.stats()`: submitted, finished, in flight, reruns). Done; see "PR 3 against the plan" below. | `tests/flow_loss.sh`: a worker holding finished batches is killed mid-flow and the results are exact, with at least one rerun counted; `tests/head_restart.sh` with a flow running: it finishes exact. | ~700 |

### PR 1 against the plan

- **The API.** `Read[T, streams=4, window=16]` and `Map[T, budget=16]` conform to `OpLike`, which gives each operator's `In`, `Out`, `Task`, `BUDGET`, `WINDOW` and `IS_READ`. `Flow[*Ops].start(rt, inputs)` returns a `FlowRun[*Ops]`, whose `next(rt)` returns an `Optional[FlowResult[Out]]`: `input`, the input's position, and `refs`, its results in the read's order. `Flow.run(rt, inputs)` returns a `List[Out]`. `from dista.flow import Flow, Map, Read` is the import; the package `dista` doesn't re-export them.
- **The last operator's results don't count against its budget.** They are held for their input until the input is done, and counting them would stop an input with more batches than the budget for ever. So the objects in flight are `streams * window` plus the budgets, as planned, and besides them the flow holds the results of inputs not yet finished, which the read's `streams` bound to that many inputs' worth plus the finished ones not yet handed out.
- **A flow of one operator**, a `Read` alone, is allowed: its items are its results. The first operator must be a `Read` (`a flow's first operator is a Read`), and no other may be one.
- **The error** names the operator by its position, kind and task, the task's linkage name without its argument types: `operator 1 (Map test_flow::checked_add_one) failed on input 7: bad batch 7013`. Every `next` after it raises the same error. Before raising, the executor cancels its streams and tasks, reads each cancelled stream to its end (its items answered before the cancel still come, and are released), waits for the cancelled tasks to settle, and releases everything, so the stores are empty when `next` raises. `Flow.run` releases too the results of the inputs it had already been handed.
- **A run dropped before its end** keeps what it holds until the runtime closes: a destructor can't reach the runtime. A `cancel` for a run is left for later.
- **In the core.** `Client.error_of(id)` tells the executor a finished task failed without fetching its result; `Runtime.client()` gives the executor the client, to submit on object IDs, after `start` has checked every operator's task is registered (and that a `Map`'s is a `Task` of one argument). `TaskLike`'s `A` and `R` and `StreamLike`'s `Item` are now `Movable & Deinitable`, as every task type already declared them, so that a run can keep its inputs in a `List`.
- **The backpressure test** holds the last operator for 3 seconds, with `streams=2, window=4` and budgets of 3 and 2: the streams, which write how many items they've put to a file each, had put 13 items, the bound exactly, when the first held task looked.

### PR 2 against the plan

- **The API.** `StatefulTask[S, A, R, new, f, group=""]` is in `dista.task` and exported from `dista`, with its trait `StatefulLike`. `MapWith[T, budget=16]` is in `dista.flow` beside `Map`, and in the executor it is one. `MapWith` takes a `StatefulLike`, so a plain `Task` in it doesn't compile (a `tests/compile_fail` case). A `Map` refuses a `StatefulTask` at `start` with `a StatefulTask goes in a MapWith`, so that a flow says which of its operators keep a state. Operators now carry a `KIND`, which the error names (`operator 2 (MapWith ...)`).
- **On the worker.** The worker keeps a `WorkerStates` on the heap, one entry per stateful task type, made on the first call of that type. Its address goes into the loop's `TaskContext` and every slot's, and the runtime's dispatch hands it to the task, which takes the entry's lock, builds the state if there is none, calls the function and lets go. So the head, the frames and the driver are unchanged, and the driver has no table: a `StatefulTask` run outside a worker raises. The states are destroyed with the worker, except when it leaves with a slot still running, when they are left to the process's exit, as the executors' shared state is.
- **A call waiting for the lock keeps its slot.** On a worker of 4 slots, four calls of one stateful task hold all four while three wait, so the worker's other tasks run beside them only in the slots the calls don't hold. The head doesn't know which tasks share a lock, and teaching it would change the head; a group whose workers run little else, as a gpu group does, loses nothing.
- **The flow test first ran six workers of no group beside the two gpu ones.** With three, the flow hung with nothing running: the read's four streams each hold a worker of no group while they wait for their reader, which waits for the first `Map`, whose tasks need one of those workers. That was PR 1's executor, not the state. It is fixed since (see "Streams that hold every slot" below), and the test runs two workers of no group.
- **The table is taken by pointer, not as `mut self`.** The first version's lookup was a `mut self` method on the shared table. A `mut` argument is assumed to be the only reference to its value, and three slots each found the table empty after taking its lock and built a state of their own: the 4-slot test failed on every run. The lookup is now a static method on a pointer, as the executors' shared state is reached.

### PR 3 against the plan

- **Losses are told by `dista.loss`.** The texts the head, the worker and the driver build their loss errors from are constants there, and `is_loss(message)` is the one test of them: `worker lost while running this task` or `stream` and what follows, `result <id> lost: its worker went away, ...`, `input lost: ...`, `stream interrupted: the head restarted`, `actor lost: ...`, and the worker's `the head went away while this stream waited for its reader`; `input failed: ` before any of them is a loss too, and before anything else isn't. `cancelled`, `timed out` and `no workers left` aren't losses. The messages are unchanged. What it gets wrong: a function that raises an error starting with one of those texts has its input read again, up to `retries` times, before the flow fails with it.
- **The API.** `Flow.start(rt, inputs, retries=3)` and `Flow.run(rt, inputs, retries=3)`. `run.stats()` returns a `FlowStats`: `ops`, a list of `OpStats` (`submitted`, `finished`, `in_flight`, `reruns`) with the read first, where a task is a stream and a finished one an item read, `inputs_done`, the inputs `next` has handed out, and `reruns()`, their sum. A rerun is counted at the operator where its loss was seen: a `Map`'s result lost on its worker shows up as the next operator's `input failed: result ... lost`.
- **A rerun** cancels the input's stream and its tasks in flight, releases its batches between operators and its results so far, and puts the input first in line for a new stream. Nothing of it is left in the lists the executor reads from, so a cancelled task of the old attempt can't be taken for the new one's: its ID goes to a list of abandoned tasks, released as each settles, and a cancelled stream is read to its end without waiting, its items released. Once every input is out, `next` waits for what is left of them, so the stores are empty when the run ends. Past `retries` the flow fails as for a raised error: `operator 0 (Read ...) failed on input 2 after 3 attempts: worker lost while running this stream, ...`.
- **A held result lost after its batch finished** isn't seen by any task. Before handing an input out, `next` looks at its results' errors, which the driver already has, and reads the input again if one was lost. `Flow.run` now takes each input's results as it is handed out, not all at the end, so a worker lost later in the flow can't lose them.
- **A head restart.** The driver replays the flow's tasks itself, under the same IDs, so each settles once and nothing is counted twice; its streams are interrupted, and the flow reads their inputs again. `tests/head_restart.sh` runs a flow with its streams open across the restart and checks it exact with at least one input read again.
- **The tests.** In local mode, `DISTA_TASK_RETRIES=0` makes a `Map` task that kills its worker a loss, since the head doesn't run it again; a stream that kills its worker after 10 items is one without it. `tests/flow_loss.sh` holds the last operator, lets the first `Map`'s 100 KB results pile up on four workers, and kills the one that made the most by its pid.
- **No core bug** turned up. The core change is `dista/loss.mojo` and its constants used where the messages were built.

### Streams that hold every slot (#166)

- **What was wrong.** A running stream holds a slot of its worker until it ends, and keeps it once its window is full and it waits for its reader. The executor reads a stream only when the first `Map` has room, and that `Map`'s tasks need a free slot of their group. With `Runtime(workers=2)` and a `Read` of the default 4 streams followed by a `Map`, all in no group, two streams held both workers, the `Map`'s 16 tasks and the other two streams waited at the head, and nothing ever finished. One worker of two slots (`DISTA_WORKER_SLOTS=2`) hung the same way: the count is in slots, not workers.
- **The cap.** When an operator after the read runs in the read's group, the read opens at most that group's slots less one streams at once, at least one and at most its `streams`. The slots are those the group's workers have room to fill, draining ones left out. The executor asks the head at `start`, again before it opens a stream, and every 100 ms while the cap is below the read's `streams` and inputs are left to open (its wait for the flow's tasks then ends after 100 ms), so workers that join, as in local mode just after `start` or under autoscaling, raise it. A cap that falls below the streams already open closes none of them. A read whose group no later operator uses isn't capped and asks nothing. Only the operators before a `Partition` need the free slot (PR 5 of "Keyed partitions in flows"): a partition task starts once its input's stream has ended, so a read whose batches go straight to its `Partition`, or only through operators of other groups, opens a stream on every slot, and a group of one slot runs it.
- **One slot raises.** If the group has one slot and no more of its workers can join, the flow raises `operator 0 (Read ...) can't run: the workers with no group have 1 slot between them, ...` from `start` or `next`, before it would hang. The head knows no more can join only in local mode, once every worker it forked in the group has said hello or gone away. In a cluster one may join at any time, so a group of one slot there runs one stream and waits for another worker.
- **On the wire.** The stats frame now names a group in its payload, and the head's reply adds that group's slots and whether no more of its workers can join after the five counts. `Client.group_slots(group)` asks. An older driver sends an empty payload and reads the five counts, so it works with a newer head; a newer driver with an older head gets no slots, and its read keeps its `streams`, as before.
- **What still can hang.** Streams of other drivers holding the group's slots, a group whose slots shrink, by workers lost or drained, below the streams already open, and a cluster group of one slot that never grows. In those the executor can't tell a flow that waits for a slot from one that will never get it, and it raises only where it can.

### Defaults (confirmed 2026-11-27)

| Default | Chosen | Alternative |
|---|---|---|
| Where the model lives | a `StatefulTask`: state per worker, scaled with its group | a pool of actors run by the executor, as morca's document says; it needs calls on refs and actors that don't replay |
| A lost batch | its input is read again, and results are handed out per finished input | the flow fails and the morca step repeats; results could then come one by one |
| Order of results | inputs as they finish, each input's results in the read's order | every result in input order (slower: one slow input holds the rest), or any order |
| Budgets | in batches: 16 per operator, 4 streams of window 16 per read | in bytes |
| Operators in the first version | `Read` first, then `Map` and `MapWith`, all one-to-one | a flat map and a filter from the start |

## Keyed partitions in flows (plan, 2026-11-29)

**Status: complete** (PRs 1 to 5). The gate on `sai` (PR 5,
`bench/shuffle/README.md`, "Results"): every answer exact, the flow
bit-identical to the hand-written shuffle, 3 to 4 times faster than Ray,
and within 7% of the hand-written version's memory, bounded by a small
store; but 1.21 to 1.25 times the hand-written version's time, which misses
the 15% bar.

A flow's operators are one batch in, one batch out, so a group-by is still
written by hand: map tasks split their rows by key into one partition per
reducer (a `TaskMany`), and reducer `j` takes partition `j` from every map
task (a `TaskWith`), as `deploy/shuffle.mojo` and `tests/test_shuffle.mojo`
do. morca's [docs/layers.md](https://github.com/morca-dev/morca/blob/main/docs/layers.md)
lists that under flows: "the taxi and shuffle jobs are written by hand".
This plan adds two operators, `Partition` and `Reduce`, which together are
that shuffle inside a flow. They are the base for joins and sort later; the
first version is a hash group-by.

```mojo
from dista import Emit, Runtime, Seq, TaskMany, TaskStream, TaskWith
from dista.flow import Flow, Partition, Read, Reduce

comptime PARTS = 16

def scan_groups(t: MapFile, mut out: Emit[Groups]) raises:
    """One data file's trips, added up per key, a batch at a time."""
    var tasks: List[FileScanTask] = [t.file.task()]
    for b in _scan(TableMetadata.parse(t.metadata)).to_batches_for_tasks(tasks^):
        out.put(groups_of(b))

def split_zones(batches: Seq[Groups]) raises -> Seq[Groups]:
    """One input's groups, merged per key, split into PARTS by key % PARTS."""
    ...

def reduce_zones(j: Int, parts: Seq[Groups]) raises -> Answer:
    """Partition j of every input, merged: totals and top 10, as today."""
    ...

comptime ScanGroups = TaskStream[MapFile, Groups, scan_groups]
comptime SplitZones = TaskMany[Seq[Groups], Groups, split_zones]
comptime ReduceZones = TaskWith[Int, Groups, Answer, reduce_zones]
comptime ZoneHours = Flow[
    Read[ScanGroups], Partition[SplitZones, PARTS], Reduce[ReduceZones]
]

var rt = Runtime[ScanGroups, SplitZones, ReduceZones](workers=4)
var inputs = List[MapFile]()  # one per planned data file, as today
for f in files:
    inputs.append(MapFile(PlannedFile.of(f), reading, PARTS))
var got = Answer.zero()
for a in ZoneHours.run(rt, inputs^):  # one Answer per partition, by partition
    got.add(a)
```

`groups_of` is a per-batch group-by into the bench's `Groups`; the rest is
`deploy/shuffle.mojo`'s code with the reducer count a compile-time constant.

### The operators

- **`Partition[T: ManyLike, parts: Int, budget: Int = 4]`**: one task per
  input, on all of that input's batches. `T` is a `TaskMany` whose argument
  is a `Seq` of the previous operator's output and whose function returns
  exactly `parts` pieces: `rt.remote_many[T](refs, parts)`, the form that
  already exists for a `TaskMany` taking a `Seq` (`Client.remote_many`). Its
  `In` is `T.A`, a `Seq[X]`, and its `Out` is `T.Part`, the piece.
- **`Reduce[T: WithLike, budget: Int = 16]`**: one task per partition,
  `rt.remote[T](j, refs)` with `j` the partition's index and `refs` that
  partition's piece from every input, in input order. `T` is a `TaskWith`
  whose value is an `Int`. Its `In` is the piece type, its `Out` `T.R`.
- **`Map` and `MapWith` may follow a `Reduce`**, one task per partition's
  result, such as a sink writing one file per partition. Before the
  `Partition`, the chain is today's: a `Read`, then `Map`s and `MapWith`s.
- **Why per input, not per batch.** The function sees a whole input's
  batches, so it merges them before splitting: that is the combiner, in
  user code, and an input makes `parts` pieces however many batches it
  had. The cost of a shuffle in dista is its piece count: on 12 nodes,
  192 reducers over 416 map tasks (80,000 pieces) took twice as long as 96
  (`bench/cloud/results/NUMBERS.md`, 8c). Per batch, the same job would
  make batches × parts pieces. The price is that an input's batches are
  gathered on one worker, so an input must fit in one task's memory, and
  a pre-aggregating `Map` or stream (as `scan_groups` above) keeps that
  small. Inputs were already meant to be small: they are the unit of rerun.
- **The compile-time checks** (`Flow._check`): at most one `Partition`; a
  `Reduce` comes right after it and nowhere else; a `Partition`'s `In` is
  `Seq` of the previous operator's `Out`, checked by name, as
  `reflect[In].name() == String("dista.seq.Seq[", reflect[Prev.Out].name(), "]")`
  (*verified* on 1.3.0, with the failing case failing to
  compile); a `Reduce`'s task takes an `Int`. `start` adds what it can only
  check at run time, as for `Map`: a `Partition`'s task is a `TaskMany`
  and a `Reduce`'s a `TaskWith` (today's check refuses `is_many()` for every
  operator after the read, `Flow.start`).
- **In the core**, two small changes: `ManyLike.Part` becomes
  `Movable & Deinitable`, since `OpLike.Out` needs it and a `Partition`
  over today's `ManyLike` doesn't compile (*verified*), as `TaskLike`'s `A`
  and `R` were changed for flows' PR 1; and a `WithLike` trait exposing
  `TaskWith`'s element type `X`, which nothing names today (the client
  recognises a `TaskWith` by `reflect[T].base_name()`).

### The executor

A flow with a `Partition` is two chains joined by a barrier: the first runs
per input, as today, up to the `Partition`; the second runs per partition,
from the `Reduce` on. Nothing of the second starts until every input's
pieces exist, since reducer `j` needs piece `j` of every input, and the
number of inputs that will have batches isn't known before then.

- **Before the barrier.** The operator before the `Partition` keeps its
  results per input, outside its budget, as the last operator's are today
  (`FlowRun._record`), since none is taken until its input ends. When an
  input's stream has ended and all its batches are through (`_finish_one`),
  the executor submits the `Partition` task on them in the read's order and
  releases them (the head keeps them until that task settles). An input
  with no batches makes no pieces. The `Partition`'s budget counts its tasks
  in flight and the finished inputs waiting for one; the read opens a new
  stream only while the `Partition` has room, so the batches held are at
  most `streams` inputs' worth plus `budget` inputs waiting.
- **A partition task's pieces** are its result IDs: the first, plus `k` for
  piece `k` (`Client.remote_many`; the head checks the range,
  `Head._task_many`). The executor waits on the first only: the worker
  answers the pieces last first, so the head sees the task in flight until
  all are (`Worker._run_many`). Finished pieces count against no budget.
- **The barrier.** Once every input has its pieces, the executor looks at
  every piece's error, which the driver already has without fetching
  (`Client.error_of`), as `next` does today before handing an input out.
- **After it**, the second chain runs as the first does, with partition
  indices as its inputs and the `Reduce` as its source: up to its budget of
  reducers at once, each submitted on its pieces in input order and those
  refs released at once (the driver holds the release back until the
  reducer settles, `Client.release`). The head holds a reducer until its
  pieces exist, so it holds no worker slot while it waits.
- **Waiting** is still `rt.wait` on IDs: before the barrier the in-flight
  tasks, streams and partition tasks' first pieces; after it the reducers
  and the tasks after them. Finished pieces are never in the list, which
  matters because `Client.wait` scans its list on every frame it reads.
- **What `next` hands out.** Nothing before the barrier. Then one
  `FlowResult` per partition as it finishes, with `input` set to the
  partition's index and `refs` its results (one each, from the `Reduce` or
  the `Map` after it). `Flow.run` returns them by partition index. "By
  input, in the read's order" becomes "by partition": inputs no longer
  exist in the output.
- **Backpressure across the barrier** is the budgets before it and after
  it, as today. What no budget bounds is the pieces: their count is inputs ×
  parts and their bytes whatever the partition functions made, held until
  the reducers take them. That is what a barrier means; spilling, not
  budgets, bounds it (below).
- **Determinism.** Each reducer gets its pieces in input order, not finish
  order, so its floating-point sums are the same on every run and after
  every rerun.

### Memory

- **Where pieces live.** A piece over 64 KiB (`INLINE_LIMIT`,
  `Worker._finish`) stays on the worker that made it: in the node store up
  to `DISTA_STORE_BYTES`, then in `DISTA_SPILL_DIR` on disk, then in memory
  if both fail ("Spilling" above). Readers map it on the same host and fetch
  it elsewhere. A piece of 64 KiB or less would go to the head, which keeps
  it in memory until it is released and never spills it ("Roles and the
  head"). Many small pieces would put the shuffle in the head's memory, so
  PR 3 marks a `Partition`'s pieces to stay on their worker whatever their
  size (*done*, "PR 3, as built").
- **When they go.** Each piece is released by the driver when its reducer
  is submitted, and freed by the head and its worker once that reducer
  settles. A flow that fails releases every piece, as it releases
  everything today (`FlowRun._abandon`).
- **A partition task's peak** is about three times its pieces: the result,
  `split_parts`'s copy of each part, and the copy each part's `_finish` is
  given (`Worker._run_many`). Worth a fix in the core if PR 5 shows it.
- **Counts for the bench.** On the local table (24 files, 589,165 groups,
  `PARTS` 16): 384 pieces. Their bytes are 40 per group per input that saw
  the group: between 24 MB (each group in one file) and 565 MB (every group
  in every file). A piece passes 64 KiB at about 1,640 groups, which most
  of a file's sixteenths are likely to have; PR 5 counts them. On
  AWS (416 files, 1,044,000 groups) 96 reducers make 39,936 pieces. The head
  keeps one span per settled task (`Head._close_span`, at most `MAX_SPANS`,
  1,000,000, per driver), and a `TaskMany` is one task: here 24 streams, 24
  partition tasks and 16 reducers, so spans are not the limit they were for
  the embedding gate. The driver holds every piece's ID until its reducer is
  submitted; the head warns past `DISTA_WARN_HELD` (100,000) objects, which
  a job reaches at 6,250 inputs of 16 pieces.

### Failures

- **A raised error fails the flow**, at any stage, as today: everything
  in flight is cancelled and everything held released, pieces included.
  A partition function that returns the wrong number of pieces fails every
  piece with `returned N results, not M` (`Worker._run_many`), which is a
  raised error.
- **A loss before the barrier reruns the input**, with today's machinery
  (`FlowRun._rerun`): a partition task whose worker died (a `TaskMany` that
  had answered some parts isn't retried by the head, "Failure handling"),
  or a piece lost with its worker before the reducers start, found at the
  barrier. The rerun releases all `parts` pieces of the attempt. This is
  most of a shuffle's exposure: the map side is the long part.
- **A loss after the barrier fails the flow in the first version**, with
  `partition j lost a piece after its reducer started: dista doesn't
  rebuild lost results; run the flow again`. That is today's behaviour for
  a job written by hand, and the morca step repeats.
- **The later version** reruns there too: it finds the inputs whose pieces
  were on the lost worker (every piece a partition task made is on its
  worker), reads them again, and resubmits the reducers that failed with
  their pieces. It costs three things: the driver keeps each piece's ref
  until its reducer has succeeded rather than until it is submitted (no
  more memory: the head keeps them until then anyway), a reducer can't be
  retried until its inputs are read again (every piece of a rerun input
  but the ones needed is released at once), and the executor tracks
  attempts per partition as well as per input. A reducer's own result lost
  before it is handed out is the same case.

### Keys and correctness

- **The hash is the user's, with a stable one provided.** The partition
  function decides where a key goes; `dista.flow.partition_of(key, parts)`
  gives a fixed one: splitmix64 of an `Int`, or FNV-1a 64 (`fnv1a64`,
  already in `dista.task`) of a string's bytes, modulo `parts`. Neither is
  seeded, so a key lands in the same partition in every process, on every
  machine and across reruns. Mojo's `hash()` isn't documented as stable
  across processes or versions, so the plan doesn't rely on it. The bench
  keeps `key % PARTS`, which is stable too.
- **Key types**: whatever the user's function reads. `partition_of` takes
  an `Int` or a `StringSlice`; anything else is encoded to one first.
- **Skew.** One huge key goes to one reducer. For an aggregate the combiner
  makes that one row per input, not one per row; for a reduce that keeps
  rows it is that reducer's memory. v1 doesn't split keys. `run.stats()`
  gains the bytes of each partition's pieces, which the driver knows from
  the located frames, so skew is visible.
- **Empty partitions.** A partition with no keys still has an (empty)
  piece from every input, and its reducer runs on them: every index from 0
  to `parts - 1` is handed out exactly once. With no batches at all, every
  reducer runs on an empty list. The head takes a reducer with no inputs
  (*verified* in PR 1, `tests/test_flow_partition.mojo`).
- **The check.** Exact equality with one process, as
  `tests/test_shuffle.mojo` does: integer sums exactly, every key once.
  The bench keeps its rules (counts and the top 10 exactly, sums to 1e-9).

### Groups and sizing

- **Each operator runs in its task's group**, given on its type as for any
  task: `TaskMany[..., group="..."]`, `TaskWith[..., group="..."]`. No group
  by default. The read's stream cap ("Streams that hold every slot")
  already counts every operator after the read in its group.
- **`parts` is a compile-time parameter**, shared with the partition
  function, which gets only its argument and must return exactly `parts`
  pieces. The bench's `SHUFFLE_REDUCERS` becomes `PARTS`. A runtime count
  (`start(..., parts=n)`) needs the function to be told `n`, a new task
  shape; it can come later without breaking this one.
- **Choosing it**: about one wave of reducers, the reduce group's slots,
  up to twice that. On AWS 48 to 96 reducers were best on 6 and 12 nodes of
  16 slots, and 192 twice as slow (NUMBERS.md, 8c).

### Not in this plan

- Joins (two partitioned inputs meeting in one reducer), sort and range
  partitioning (which need sampled boundaries), several partitions in one
  flow, a partition over an unbounded input (streaming aggregation), and
  `parts` chosen from the data or the cluster. The two-chain executor
  leaves room for them: a join is two first chains meeting at one barrier,
  a sort a `Partition` whose function takes boundaries the driver computed
  from a sample, and a second partition another barrier.
- Splitting a hot key across reducers, and budgets in bytes.

### How Ray Data does it, for comparison

Ray Data's `groupby(key).map_groups(fn)`, its aggregations and
`repartition(n, shuffle=True)` are all-to-all operators. As far as I know
its streaming executor runs them as a barrier too: the upstream blocks all
exist before the reduce side runs, they live in Ray's object store, which
spills to disk, and lineage reconstruction rebuilds blocks lost with a node.
Groupby used a sort-based shuffle (sampled boundaries, then range
partitions); recent versions add a hash shuffle in which aggregator actors
take partitions as map blocks finish. Which version made that the default
and how it bounds memory I haven't checked. The bench's Ray side
(`bench/ray/shuffle_ray.py`) uses Ray Core tasks with `num_returns=R`, not
Ray Data, and stays the comparison; a Ray Data `groupby` run can go beside
it.

### PRs

| # | PR | Gate | Size |
|---|---|---|---|
| 1 | **Done.** **Partition and Reduce**: the two operators, `WithLike`, `ManyLike.Part`'s bound, the checks, the two-chain executor, results by partition, raised errors failing the flow, `partition_of`. | `tests/test_flow_partition.mojo` in local mode: test_shuffle's group-by as a flow, 8 inputs of 20 batches, `parts` 4, equal to one process's `Dict`; inputs with no batches, and a partition no key reaches, each handed out once; a raising split fails the flow and leaves the stores empty; two runs give bit-identical float sums; `tests/compile_fail` cases for a `Reduce` without a `Partition`, a piece type that doesn't match, and a `Reduce` whose task doesn't take an `Int`. | ~800 |
| 2 | **Done.** **Losses**: the barrier's piece check, rerun before it, the clear failure after it, per-partition bytes in `stats`. | `tests/flow_loss.sh`, partition case: the worker holding the most pieces killed before the barrier gives exact results with at least one rerun; killed while reducers run, the flow fails with the message and the stores are empty. `tests/head_restart.sh` with a partition flow restarted before its barrier finishes exact. | ~500 |
| 3 | **Done.** **Pieces stay on their worker**: a flag on the task-many frames so a `Partition`'s pieces are stored whatever their size. | 2,000 pieces of 10 KB: the head's memory doesn't grow with them. With `DISTA_STORE_BYTES` room for a quarter of the pieces, the rest spill, the result is exact and the spill files are gone when the run ends. A program that doesn't set the flag sends the bytes it sent before. | ~400 |
| 4 | **Done.** **bench/shuffle as a flow**: `deploy/shuffle_flow.mojo`, printing the same `ANSWER` and `TOP` lines; `bench/shuffle/README.md` updated. | `TAXI_MODE=both` passes on the local table: the flow's answer equals one process's and the hand-written version's. CI builds it. | ~300 |
| 5 | **Done.** **The runs on `sai`** and their write-up in `bench/shuffle/results/`, as `bench/embed` did: the flow, the hand-written dista version and Ray (`shuffle_ray.py`) on the same table, workers and CPU sets, `PARTS` 16 and 64, 3 passes each, time and peak memory (the sum of PSS over the job's processes). Then the flow again with `DISTA_STORE_BYTES` at a quarter of the pieces' bytes. | The bars below. | write-up |

**PR 1, as built.** What differs from the plan above, and why:

- `WithLike`'s member is `Elem`, not `X`: Mojo doesn't let a struct's
  parameter stand for a trait's `comptime` member (`required member 'X' is
  not specified`), and renaming `TaskWith`'s `X` would break callers that
  pass it by keyword, so `TaskWith` sets `comptime Elem = Self.X`.
- A loss from the `Partition` on (a partition task's, a piece's at the
  barrier, a reducer's or a later `Map`'s) fails the flow, with the
  operator and the input or partition, rather than reading the input
  again: rerunning before the barrier is PR 2's, with the clear message
  after it. Losses before the `Partition` read their input again, as
  before.
- `partition_of` takes an `Int` or a `StringSpan`, the type `fnv1a64`
  takes.
- More compile-time checks than listed: a `Partition` is followed by a
  `Reduce`, its `parts` is at least 1, and a `Reduce`'s `Int` is checked in
  `Reduce.submit_with` too, which is where the compiler reports it.
- `OpLike` gained `IS_PARTITION`, `IS_REDUCE`, `PARTS`, `submit_many` and
  `submit_with` (the last two with default bodies that raise), and the
  executor's first chain ends at `FlowRun.L`, the operator before the
  `Partition`; a flow without one has `L` its last operator and runs the
  same code as before.

**PR 2, as built.** What differs from the plan above, and why:

- A partition task's own loss (its worker gone while it ran, or a batch it
  was given lost) reads its input again too, from the scan of finished
  tasks in `FlowRun._advance`, as the barrier's check does for a lost
  piece. Both count in the `Partition`'s `reruns`, within `retries`, and
  `_rerun` releases all `parts` pieces of the attempt, the first once it
  settles. Any other error fails the flow, as in PR 1.
- The error after the barrier is the loss as dista gives it, named as PR 1
  names errors, with a suffix: `operator 2 (Reduce m::merge) failed on
  partition 1: input failed: result … lost: …; lost after the reducers
  started, which a flow doesn't rerun: run the flow again`. What was lost
  may be a piece or the reducer's own worker, so it doesn't say "a piece".
- Sizes: the driver knows every piece's without fetching, inline ones too,
  since it keeps their bytes (`Client._results`); stored ones come from
  the located frame (`Location.size`). The new `Client.size_of` gives
  either. `FlowStats.partition_bytes` is counted when the barrier passes,
  before the reducers release the pieces, so it is 0 until then; it is
  the encoded bytes. A stored piece claimed back from a restarted head
  that hasn't said where it is yet has no size then, and is counted in
  `FlowStats.unsized_pieces` instead.
- A fix in the head: a restarted head adopting a re-sent `TaskMany` whose
  results a rejoining worker had already reported delivered the first
  result only, and dropped the others (`Head`, `KIND_TASK_AFTER`). The
  partition flow in `tests/head_restart.sh` found it: its second
  reducer failed with "an input was released before this task ran".
- `tests/flow_loss.sh` runs three cases (map, partition, reduce). In the
  partition case the worker killed is the one with the most pieces other
  than the one whose partition task waits, so the barrier's check is what
  finds the loss; the partition task's own loss is in
  `tests/test_flow_partition.mojo`, in local mode, as `tests/test_flow.mojo`
  kills a `Map`'s worker. The reduce case runs one reducer at a time, so
  the next reducer is submitted on pieces already lost.
- The partition flow in `tests/head_restart.sh` (and `tests/cli.sh`) runs
  on two workers of a group of its own, `shuffle`, so its streams and
  partition tasks don't wait behind the other work for the one free slot.
- A loss the driver hasn't read yet when the barrier passes is found after
  it, and fails the flow. The window is the time between the worker going
  and the head's error reaching the driver.

**PR 3, as built.** What differs from the plan above, and why:

- **The flag on the wire** is the top bit of the `TaskMany`'s result count
  (`KEEP_ON_WORKER`, 1 << 63, in `dista/frame.mojo`), not a new bit in the
  flags byte or a trailing field. The count is the one field every frame
  that runs a `TaskMany` carries: task-many (driver to head and head to
  worker), and task-after and task-inputs with `MANY`. Task-many has no
  flags byte, and a trailing field would sit after the encoded argument,
  which has no length. The count is at most 2^20, so the bit was always 0:
  a program that doesn't set the flag sends the frames it sent before, byte
  for byte (`tests/test_partition_keep.mojo` compares them with the layout
  written out by hand), and a head or worker from before the flag would
  refuse a flagged count as out of range rather than misread it. Only one
  binary runs on every node, so nothing more is done for mixed versions.
- **Where it travels.** The driver's frame carries it; the head keeps it
  with a waiting task (`_Task.keep`) and writes it into the count of the
  task-many or task-inputs frame it sends the worker, so a task retried on
  another worker after its worker is lost keeps it, and a task-many frame
  goes on as it came. The driver keeps each submission's payload to send
  again after a head restart (`Client._subs`), so a re-sent task carries it
  too. The worker reads it from the count and stores every result of the
  task (`Worker._finish`), in the node store and past `DISTA_STORE_BYTES`
  in the spill directory, as for a large result.
- **An empty piece still goes to the head**: the node store can't map an
  empty file (`SharedMapping` refuses one). A `Seq` is never empty when
  encoded, so a `Partition`'s pieces never are.
- **The API**: `remote_many(..., keep_on_worker=False)`, a keyword-only
  argument on all three forms of `Client.remote_many` and
  `Runtime.remote_many`, so every existing call is unchanged. `Partition`
  passes `True`; nothing else does.
- **Sizes and the barrier** work as before: a kept piece's size comes from
  its located frame (`Client.size_of`, `Location.size`), so
  `FlowStats.partition_bytes` still counts every piece, and the worker still
  answers a `TaskMany`'s pieces last first, so the first piece settled
  still means all are.
- **Measured** (`tests/test_partition_keep.mojo`, local mode, 2 workers),
  the head's resident memory grown from its start once every piece is made
  and none released: 496 pieces of 10 KB, 6.5 MB without the flag and
  0.9 MB with it; 2,000 pieces, 24.1 MB and 1.9 MB (macOS); on `sai`
  (Linux), 8.6 and 0.6 MB, then 20.9 and 0.8 MB. What is left with the flag
  is a location and a span per piece. The head's stats say it exactly:
  without the flag it holds 2,000 small results, with it none and 2,000
  locations. The test checks the counts; the memory is printed, since a
  threshold on it would be flaky.
- **A cost for PR 5 to measure**: a kept piece is a file written per piece,
  and a reducer on another host fetches each of its pieces from the worker
  that made it, where a small one used to come inline in its task-inputs
  frame from the head: 416 small fetches per reducer on AWS. A reader on
  the same host maps them.
- **A lost worker now loses its small pieces too**, which used to be safe
  at the head, so a loss before the barrier reads again every input whose
  pieces that worker held, not only the one it was running: one test that
  expected exactly one rerun (`tests/test_flow_partition.mojo`, a partition
  task's worker dying) now expects at least one, with every input read once
  more per rerun. This is the plan's loss model for every piece over
  64 KiB already.
- **After a head restart** a kept piece is claimed back rather than re-sent
  with its bytes, so until its worker says where it is it has no size, and
  counts in `FlowStats.unsized_pieces` (`tests/head_restart.sh`'s partition
  flow shows 4); before, small pieces always had one.
- `_run_many`'s three copies of a partition task's pieces are as they were.

**PR 4, as built.** What differs from the plan above, and why:

- **The stream puts running totals**, not each batch's own sums: it adds
  every trip into one dense array per file, as the hand-written map task
  does, and each item is the groups of the keys that batch has with the
  file's totals so far. The partition task keeps each key's last totals,
  which are the file's. An item has the same keys as a batch's own sums
  would, so it is no bigger, and the sums are added in the hand-written
  order: the flow's answer is the hand-written version's to the last bit,
  `ANSWER` and `TOP` lines alike, at 16 and 64 partitions. Per-batch sums
  merged later would agree only to about 1e-15.
- **The partition task needs no dense array**: it reads the items last
  first and keeps a key the first time it sees it, with a flag per key
  (1.7 MB, not the 54 MB of sums), so a piece's groups are in no order,
  which the reducer doesn't need. The reducer is the hand-written one
  (`MergeZones` calls `reduce_zones`).
- **An input's gathered size** on the local table: 3 or 4 batches, whose
  items are 12.2 to 17.2 MB (14.7 MB on average, 352 MB over the 24 files).
  The pieces are 166 MB in all, 384 at `PARTS` 16 (about 430 KB each, all
  over 64 KiB) and 1,536 at 64.
- **`PARTS` is set when building**, `-D SHUFFLE_PARTS=<n>` (default 16,
  `get_defined_int`), and `pixi run -e data build-shuffle`
  (`bench/shuffle/build.sh`) builds `build/shuffle-flow-16` and `-64` with
  `build/shuffle`, which the data job in CI now does too. A binary per size
  keeps the split function's part count a constant, as the plan's
  `Partition` wants; `SHUFFLE_REDUCERS`, if set, must equal it, or the
  program says how to build the size asked for.
- **The read opens up to 64 streams** (`Read[ScanGroups, 64]`), so the
  workers' slots set the count, less the one a flow's read leaves for the
  tasks after it; the default 4 would cap it below the slots at
  `DISTA_WORKER_SLOTS=2`.
- **`TAXI_MODE=both` also runs the hand-written shuffle** in the same
  process, on the same workers with `PARTS` reducers, and checks the
  flow against it and against one process, printing a `DIFF` line for
  each: 0, bit-identical, against the hand-written version, and 9.4e-14
  against one process, whose threads add their files in another order
  (the hand-written version isn't bit-identical to it either). Both checks
  are the bench's (`check_answer`: counts and the top 10's keys and counts
  exactly, sums to 1e-9).
- **The shared code** is `deploy/zone_hours.mojo`: what was
  `deploy/shuffle.mojo`'s but its `main`, with its private names made
  public (`top_of`, `scan_of`, `one_process`, `distributed`, ...),
  `Dense.add_counted`, which `add` now calls, and `distributed` generic
  over the runtime's tasks. `deploy/shuffle.mojo` prints what it printed
  before, line for line on the local table.
- **A first look at the time**, one run each of 5 passes on the shared Mac
  (10 cores), 4 local workers: at one slot per worker, 16 partitions, the
  flow 1.22 to 1.25 s and the hand-written version 0.87 to 0.89 s; at 64,
  1.25 to 1.30 s and 0.94 to 0.96 s. At two slots per worker, 0.82 to 0.83
  s against 0.64 to 0.75 s (16), 0.85 to 0.88 s against 0.70 to 0.79 s
  (64). The timeline shows why at one slot: the flow reads 3 files at a
  time where the hand-written version runs 4 map tasks, since the read
  leaves a slot for the partition tasks; its streams took 3.40 s of slot
  time, the map tasks 3.47 s, so the gap is that cap. The partition tasks
  add 0.44 s of slot time (18 ms a file: decoding its items and encoding
  its pieces) on the slot left free. Meeting PR 5's 15% bar needs that
  slot back, for instance more slots per worker, or the operators after
  the read in a worker group of their own so the read isn't capped; not
  changed here.
- `deploy/Dockerfile.taxi` and `tests/kind_taxi.sh` still build and run
  only the hand-written version; nothing in `src/dista/` changed.

**PR 5, as built.** What differs from the plan above, and what the runs
showed (`bench/shuffle/README.md`, "Results", with every run in
`bench/shuffle/results/2026-11-29-sai/runs.tsv`):

- **Two configurations of workers**, 8 and 16 workers of one slot each
  (`SHUFFLE_WORKERS`, new in both dista programs and, as a local Ray's
  CPUs, in `shuffle_ray.py`), so the read's reserved slot shows as it
  shrinks. Nothing pinned, as the hand-written bench pins nothing. The
  table was built on `sai` by taxibench's `load.sh` rather than copied.
- **The runner** is `bench/shuffle/run.py` over `bench/runlib.py`, which is
  `bench/embed/run.py`'s sampler moved out so both use it; it samples every
  0.1 s (a pass is about 2 s) and records `/dev/shm`'s growth beside PSS,
  since both stores live there.
- **The reserved slot was part of the gap, not most of it.** Before the
  change the read ran at most 7 streams on 8 workers and 15 on 16. The
  larger cost was the `Partition`'s budget of 4: while 4 files wait for or
  run their partition task, the read opens no stream, and a wave of
  streams ends together, so slots stood idle (at 16 workers, 10.75 streams
  at once on average against 12.56 map tasks).
- **A change in `dista.flow`**: only the operators before a `Partition`
  need the read to leave a slot free (`FlowRun._needs_free_slot`), since a
  partition task starts once its input's stream has ended. A read that
  feeds its `Partition` opens a stream on every slot, and runs on a group
  of one slot rather than raising. Flows without a `Partition` compile to
  what they did. `tests/test_flow_partition.mojo` runs such a flow on one
  slot, which raised before. Measured: 3 to 6% faster at 8 workers with
  either budget, the same at 16 workers with a budget of 64, and 3 to 5%
  slower at 16 workers with the budget of 4, where partition tasks then
  wait for a stream to end and hold the read back longer.
- **The bench's budget is 64** (`-D SHUFFLE_SPLITS`, `deploy/shuffle_flow.mojo`),
  so the slots decide: with the change, 1.21 to 1.25 times the
  hand-written median, against 1.30 to 1.34 before; peak memory 1.05 to
  1.07 times, the store's peak 253 to 268 MB against 230.
- **What is left** is the flow's own work: streams take 10 to 13% more
  slot time than the hand-written map tasks (each batch's groups built,
  encoded and stored as an item), and partition tasks add 53 to 78 ms a
  file. The plan's variant that puts one item per file would separate that
  from the executor; it isn't built.
- **Follow-up, for the user to decide: `Partition`'s default budget.** 4 is
  too small for a read whose streams end in waves; the slots, or the
  read's `streams`, would suit this bench. The cost is memory: the batches
  held before the barrier are at most the read's streams plus the budget,
  in inputs, so a budget of 64 can hold 64 inputs' batches at once (here
  all 24 files, 352 MB at most; the measured store peak rose by 33 MB).
  Not changed here.
- **A partition task's peak** (three copies of its pieces, above) didn't
  show: the largest worker was 416 to 427 MB with the flow and 391 to 422
  MB with the hand-written version, so it isn't worth a core change yet.

**Bars for PR 5** (confirmed by the user; the verdicts are in
`bench/shuffle/README.md`, "The bars": all passed but the time): every answer exact against one process;
the flow's median pass within 15% of the hand-written version's and no
slower than Ray's; the flow's peak memory within 10% of the hand-written
version's; with the small store, the flow finishes exact, spills, and its
workers' peak stays within the store limit plus what the hand-written
version's workers use outside the store. If the flow misses the time bar
because of the gather (an input's batches fetched to one worker), a
variant whose stream puts one item per file, as the hand-written map task
does, separates that cost from the executor's.

The local taxi table (1.3 GB) was built on `sai` for PR 5, and Ray ran in a
venv with `bench/ray/Dockerfile`'s versions.

### Open questions for the user

| Question | Default, so work can proceed |
|---|---|
| A piece lost after the reducers started, in v1 | fail the flow, and the morca step repeats; rerunning there is the later version |
| What a `Partition` task takes | a whole input's batches (one task and `parts` pieces per input, with the merge as the combiner); per batch is the alternative, with batches × `parts` pieces |
| How `parts` is set | at compile time, shared with the partition function; a runtime `parts=` needs a new task shape |
| Pieces of 64 KiB or less | kept on their worker (PR 3, a frame flag); the alternative is to accept them at the head and document it |
| PR 5's bars | within 15% of the hand-written time, no slower than Ray, memory within 10%, bounded by the store when it is small |
