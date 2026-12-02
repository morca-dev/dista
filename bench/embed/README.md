# The embedding gate: results

November 29, 2026 · the results of step 5 of morca's
[layers.md](https://github.com/morca-dev/morca/blob/main/docs/layers.md),
from the runs of November 28, 2026 in `results/2026-11-28-sai` and
`results/2026-11-28-bgent`

The gate for `dista.flow` is an embedding job run as a flow beside the same
job on Ray Data: read text in batches, embed each batch with a sentence
encoder, and write the vectors. This file says what was compared, what the
gate passed and what it didn't, how the runs were made, and what is still
unmeasured.

## What was compared

| | dista | Ray Data |
|---|---|---|
| Program | `bench/embed/embed.mojo` | `bench/embed/embed_ray.py` |
| Read | `Read[TaskStream]`: one corpus file per input, one batch of 32 texts per item | `read_parquet`, then `map_batches(batch_size=32)` |
| Embed | `MapWith[StatefulTask]` holding an `Encoder` from encoder.mojo, in the group `embed` | `map_batches` with a class holding a `SentenceTransformer` (PyTorch), on `ActorPoolStrategy(size=E)` |
| Write | `Map[Task]`: one Parquet file per batch, returning its name and row count | `write_parquet` |
| Model | `BAAI/bge-small-en-v1.5` at one pinned revision, the same files for both | the same |
| Versions | encoder-mojo 0.2.2, max-core 26.8.0.dev2026120205, mojo-compiler 1.3.0.dev2026120205 | Python 3.12.16, ray-data 2.59.0, PyTorch 2.14.1 (MKL on `sai`, Accelerate on the Mac), sentence-transformers 6.3.0 |

- **The corpus is generated** with a fixed seed: texts shaped like the
  census's repository descriptions (15 to 39 tokens, 25 on average on the
  first file), in
  Parquet files of 512 rows. Text `i` depends only on the seed and `i`, so
  every corpus size holds the same texts.
- **Both sides embed the same batches.** Ray cuts each file into its 32-row
  row groups, so every batch it embedded was one of the flow's batches, and
  padding is the same on both sides.
- **Every run's answer was checked**: every id exactly once, every value
  within 1e-5 of a reference (see "How the runs were made").
- **E** is the number of embed processes (dista's embed workers, Ray's
  actors) and **T** the threads each has. dista also has K = 2 workers in no
  group for the read and the write; Ray gets two CPUs more than E × T for
  its read and write tasks.

The machines:

| Name | Machine | Memory measured as |
|---|---|---|
| `sai` | AMD Ryzen Threadripper 1900X, 8 cores and 16 threads, 63 GiB, Linux 7.0 | the sum of PSS over the job's processes |
| `bgent` (the Mac) | Apple M4 Mac mini, 4 performance and 6 efficiency cores, 24 GiB, macOS 27.2.1 | the sum of RSS over the job's processes |

## The verdict

| Bar (layers.md) | Result |
|---|---|
| **Speed:** rows per second per core at least Ray Data's | **Passed**, but most of the lead is the encoder's, not the framework's. On `sai`, with the same CPU sets, the flow made 1.58 times Ray Data's texts a second at E = 2 and 2.10 times at E = 4. encoder.mojo alone is 1.53 and 1.95 times PyTorch on those CPU sets: the flow made 97.5% and 90.0% of E times its encoder alone, Ray Data 94.7% and 83.6%. On the Mac, where dista's threads can't be limited, the flow was 1.16 to 1.34 times Ray Data per CPU-second. |
| **Memory:** peak under a fixed budget as the corpus grows | **Not met as stated.** dista stayed under the 512 MB budget up to 10,000,000 stub texts (15.4 GB of vectors, 30 times the budget), but its total grew about 19 MB per million texts. The workers stayed flat. The head grew because it keeps a span per settled task until the driver asks for them, up to 1,000,000; the bench's driver grew with its own list of the files written. Ray Data was over the budget at every size, and grew too. |
| **Recovery:** a killed worker costs its batches, the output is exact | **Passed for exactness, on both.** On `sai`, dista's run with a kill took 61% longer because nothing replaces the killed embed worker in this bench. Ray restarted its actor and lost 2.5%. |
| **Groups:** the model runs only on its group's workers | **Passed** on both machines. |
| **Sharing:** two runs share a pool's machines | **Not measured.** It needs pools with groups (morca's step 4). |

Real GPUs were not used, and every run was on one machine: there was no
cluster run.

## Speed

### On `sai`

texts/s: the best of three runs at 100,000 texts (all three in brackets)
and single runs at 200,000 and 400,000. "Per CPU" divides by the E × T
CPUs pinned. "Per CPU-second" divides the texts by the CPU time the whole
job used (every process, user and system).

| E × T, CPU sets | System | 100,000 | 200,000 | 400,000 | per CPU | CPU used (cores) | texts per CPU-second |
|---|---|---|---|---|---|---|---|
| 2 × 4, `0-3` and `4-7` | dista | **257.5** (200.1, 257.5, 256.3) | 215.3 | 254.0 | 32.2 | 6.7 | 38.4 |
| | dista, `MODULAR_THREAD_BUSY_WAIT_US=0` | 253.8 (246.8, 249.6, 253.8) | | | 31.7 | 6.0 | 42.5 |
| | Ray Data | **163.2** (155.8, 163.2, 162.5) | 166.4 | 164.4 | 20.4 | 8.0 | 20.2 |
| 4 × 4, pairs of threads | dista | **300.9** (300.6, 300.8, 300.9) | 300.6 | 300.0 | 18.8 | 15.1 | 20.0 |
| | dista, `MODULAR_THREAD_BUSY_WAIT_US=0` | 309.9 (309.4, 309.3, 309.9) | | | 19.4 | 14.6 | 21.2 |
| | Ray Data | **143.1** (143.1, 143.1, 142.6) | 144.4 | 145.1 | 8.9 | 15.5 | 9.1 |

- **The flow was faster at both settings**: 1.58 times Ray Data per pinned
  CPU at E = 2, and 2.10 times at E = 4. Per CPU-second it was 1.90 and
  2.19 times. The rows without the busy-wait setting are the like-for-like
  ones; the setting changed little here (−1.4% at E = 2, +3.0% at E = 4).
- **What each side used at E = 2.** Ray's two actors used all of their 8
  CPUs (4,856 of the job's 4,959 CPU-seconds in the run of 163.2), and its
  other processes, the reads and writes among them, 103 CPU-seconds.
  dista's embed workers used 6.7 of their 8 (2,599 of 2,604), and its other
  processes 6. PyTorch's threads spin between batches; encoder.mojo's
  mostly don't.
- **Hyperthreads hurt PyTorch.** At E = 4 on all 16 threads Ray Data was
  slower than at E = 2 on 8 whole cores (143.1 against 163.2). The flow
  gained 17% (300.9 against 257.5).
- **Two slow dista runs at E = 2** (200.1 at 100,000 and 215.3 at
  200,000) were slowed by other work on `sai`; see "The two slow runs".
  The best of three is reported, and both are in the table.

### On the Mac

texts/s: the best of three at 20,000 texts (all three in brackets) and
single runs at 100,000. dista's embed processes each have 4 threads on the
performance cores whatever E is, since the Mojo runtime's threads can't be
limited on macOS (see "Threads"); Ray's actors have T = 4.

| E | dista | dista, busy wait 0 | Ray Data | dista 100,000 | dista 100,000, busy wait 0 | Ray 100,000 |
|---|---|---|---|---|---|---|
| 1 | **661.3** (658.5, 661.3, 659.6) | 770.2 (760.4, 770.2, 765.4) | **451.8** (439.6, 451.8, 449.1) | 665.4 | 760.5 | 480.3 |
| 2 | **867.0** (867.0, 855.1, 845.6) | 880.2 (733.9, 880.2, 679.4) | **504.9** (504.9, 500.0, 437.7) | 786.6 | 1,009.1 | 505.8 |
| 4 | **1,111.2** (1,073.3, 1,111.2, 942.1) | 1,305.6 (1,305.6, 1,300.8, 1,298.6) | **653.0** (598.6, 653.0, 574.6) | 1,067.1 | 1,222.8 | 710.3 |

CPU used and texts per CPU-second, in the best run at 20,000:

| E | dista | dista, busy wait 0 | Ray Data | dista's lead per CPU-second |
|---|---|---|---|---|
| 1 | 2.8 cores, 236 | 2.0 cores, 373 | 2.0 cores, 204 | 1.16 times (1.83 with busy wait 0) |
| 2 | 4.7 cores, 183 | 3.6 cores, 244 | 3.0 cores, 149 | 1.23 (1.63) |
| 4 | 7.8 cores, 141 | 6.2 cores, 207 | 5.3 cores, 106 | 1.34 (1.96) |

At equal E the flow was 1.46 to 1.72 times faster, but it also used more
CPU than Ray, since its threads couldn't be limited. Per CPU-second it was
ahead by 1.16 to 1.34 times with the default setting. The Mac was shared
with other sessions during these runs (the 1-minute load average before a
run was 1.1 to 8.7), which is why some rows vary, such as busy wait 0 at
E = 2 (679 to 1,009 texts/s).

### The encoders alone, and the framework's share

One process, 20,000 texts, the model's load not included; single runs.

| Machine, CPUs | encoder.mojo | encoder.mojo, busy wait 0 | PyTorch 2.14.1 |
|---|---|---|---|
| `sai`, `0-3` (four whole cores) | 132.0 | 130.2 | 86.2 |
| `sai`, `0,1,8,9` (two cores and their second threads) | 83.6 | 83.5 | 42.8 |
| Mac (encoder.mojo on the 4 performance cores, PyTorch T = 4) | 626.4 | 775.8 | 502.3 |

Most of dista's lead on `sai` is encoder.mojo against PyTorch, not the
framework. Each system's flow, as a share of E times its encoder alone:

| | dista | Ray Data |
|---|---|---|
| E = 2 on `0-3` and `4-7` | 97.5% (257.5 of 2 × 132.0) | 94.7% (163.2 of 2 × 86.2) |
| E = 4 on pairs of threads | 90.0% (300.9 of 4 × 83.6) | 83.6% (143.1 of 4 × 42.8) |

So of the 1.58 and 2.10 times, the encoders account for 1.53 and 1.95
times, and the framework for about 3% and 8%. The single-process runs had
the other CPUs idle, so part of each system's gap at E = 4 is its
processes sharing caches and memory, not the framework.

### The two slow runs

Two of the five dista runs at E = 2 without the busy-wait setting were slow:
the first at 100,000 (200.1 texts/s, 07:24 to 07:33 on `sai`'s clock) and
the one at 200,000 (215.3, 08:18 to 08:34), against 254.0 to 257.5 for the
other three. The committed logs show both embed workers slowed alike, not
one of them, and no slow start:

| Run | texts/s | CPU-seconds of each embed worker | their CPU, in cores | CPU-seconds per 1,000 texts |
|---|---|---|---|---|
| 100,000, slow | 200.1 | 1,354, 1,392 | 5.5 | 27.6 |
| 100,000, fast | 257.5 | 1,289, 1,310 | 6.7 | 26.1 |
| 100,000, fast | 256.3 | 1,297, 1,303 | 6.7 | 26.1 |
| 200,000, slow | 215.3 | 2,675, 2,726 | 5.8 | 27.1 |
| 400,000, fast | 254.0 | 5,163, 5,217 | 6.6 | 26.0 |

The models loaded in 0.21 to 0.22 s in all of them, the memory was the
same, and the head and K workers did the same work. What differed was
outside the job: `sai`'s system activity log (sysstat, every 10 minutes)
shows about one CPU of other user time on CPUs 8 to 15 in the two intervals
of the slow runs (13% to 14% on each, 07:20 to 07:30 and 08:20 to 08:30),
and about 1% or less on each during the fast runs (07:10 to 07:20, 07:40
to 07:50 and 08:00 to 08:10). CPUs 0 to 7 were 80% to 85% busy both in the
400,000 run (07:10 to 07:20) and in the two slow intervals, yet the job's
own CPU fell from 6.6 or 6.7 cores to 5.5 and 5.8: about another core went
to other work on the embed workers' own CPUs. The system journal has a
pixi build (`pixi-build-rattler-build`) starting at 07:22 and dozens of SSH
logins from 07:22 to 07:35, but nothing names the process that took the
CPU. CPUs 8 to 15 are the second threads of the cores the embed workers
were pinned to, so that work both took their time and shared their cores,
which also explains the 4% to 6% more CPU per text. So these two runs were
disturbed by other load on `sai`, and say nothing about the flow. Ray's
slowest run at E = 2 (155.8, from 07:33) began during the same burst.

## Memory

### The model runs

Peak of the sum over every process of the job, sampled once a second. "Live
objects" is the most the dista head held at once (`Runtime.stats`, about
once a second).

| `sai` (PSS) | 100,000 | 200,000 | 400,000 | dista's live objects |
|---|---|---|---|---|
| dista, E = 2 | 398.9 to 400.5 MB | 403.5 | 409.2 | 49 at every size |
| Ray Data, E = 2 | 2,455.8 to 2,456.7 MB | 2,476.8 | 2,513.8 | |
| dista, E = 4 | 758.8 to 760.5 MB | 760.0 | 769.7 | 49 |
| Ray Data, E = 4 | 3,400.9 to 3,417.2 MB | 3,457.8 | 3,519.4 | |

| The Mac (RSS) | E = 1 | E = 2 | E = 4 |
|---|---|---|---|
| dista, 20,000 and 100,000 | 349.6 to 353.1 MB | 642.6 to 645.3 MB | 1,225.0 to 1,227.2 MB |
| Ray Data, 20,000 and 100,000 | 2,506.8 to 2,556.3 MB | 3,550.7 to 3,709.0 MB | 5,396.4 to 5,554.7 MB |

An embed process held about 180 MB of PSS on `sai` with dista and about
600 MB with Ray; most of the difference is PyTorch and transformers rather
than Ray itself. In the 400,000 runs dista's head grew from 8.6 to 13.6 MB
at E = 2 and from 8.5 to 13.5 MB at E = 4, over 12,500 batches, while its
live objects stayed at 49: that is the span list described below.

### The stub over a corpus larger than the budget

The budget is 512 MB for the whole job. The stub encoder (a hash of the
text, the same vector size, checked to the bit on both sides) ran on `sai`
with E = 4 on the same CPU sets, up to 10,000,000 texts: 679 MB of corpus
and 15.4 GB of vectors, 30 times the budget. Every run passed its check.

| Texts (corpus) | dista peak | dista texts/s | dista head | bench driver | Ray Data peak | Ray texts/s |
|---|---|---|---|---|---|---|
| 1,000,000 (68 MB) | 85.1 MB | 99,730 | 21.8 MB | 21.2 MB | 1,940.0 MB | 16,385 |
| 4,000,000 (272 MB) | 148.5 MB | 100,195 | 51.6 MB | 54.7 MB | 2,232.7 MB | 17,018 |
| 10,000,000 (679 MB) | 259.9 MB | 93,726 | 85.2 MB | 132.7 MB | 2,825.7 MB | 17,176 |

dista stayed under the budget at every size, but its peak grew by about
19 MB per million texts: about 7 MB of it in the head and 12 MB in the
bench's driver. The workers stayed at 6 to 9 MB each, and the head's live
objects at 40 to 53. Ray Data was over the budget at every size and grew
too: at 10,000,000 its driver reached 388 MB, and the two workers that ran
the reads and writes 612 and 633 MB.

### What grows

- **The head keeps each settled task's span.** `Head._close_span` appends a
  `_Span` (ten 64-bit stamps and ids, 80 bytes) to the driver's list in
  `_finished` for every task that settles, so that `Runtime.spans()` or
  `dista timeline` can show them. The list is emptied only when the driver
  asks for its spans, and stops growing at `MAX_SPANS` (1,000,000) per
  driver. This job settles about 64,000 tasks per million texts (one embed
  and one write per batch, one read per file) and never asks for its spans,
  so the head grows by one span per task, about 0.23 to 0.4 KB per batch
  with the list's spare capacity.
- **The check of the cause** (the Mac, November 29, 2026, the stub, E = 2,
  K = 2, the head's peak RSS from `wait4`, single runs): the same binary
  with `MAX_SPANS` set to 0 in a local build, so that no span is kept, had a
  flat head.

  | Texts | head, as merged | head, no spans kept |
  |---|---|---|
  | 1,000,000 | 28.7 MB | 18.8 MB |
  | 2,000,000 | 39.5 MB | 18.9 MB |
  | 4,000,000 | 59.7 MB | 18.7 MB |

  So the head's growth is the span list and nothing else. It is retained
  data, not memory that was freed and stays resident (which Mojo's
  allocator also does), and not a leak: it is bounded by `MAX_SPANS`, which
  this job reaches at about 15.5 million texts, with 80 MB of spans plus the
  list's spare capacity. A driver that runs for a long time without asking
  for its spans pays that much at the head.
- **The bench's driver keeps the list of the files written**, one `Written`
  (a name and a count) per batch, which the check needs. That is the bench,
  not dista, and it grows without a bound.

## Recovery

E = 2. One embed process was killed with SIGKILL, by its pid, part way:
60 s after the first model load on `sai` (40,000 texts) and 10 s after it
on the Mac (20,000 texts). Single runs, each beside a run without the kill;
the times are each program's own.

| | without the kill | with the kill | cost | what happened | check |
|---|---|---|---|---|---|
| dista, `sai` | 153.3 s | 246.8 s and 246.3 s | +93 s (+61%) | the head sent 2 tasks again (counted in the second run only), no input was read again, and the run went on with one embed worker | passed |
| Ray Data, `sai` | 249.6 s | 255.8 s | +6.2 s (+2.5%) | Ray restarted the actor in a new process on the dead one's CPU set (a third model load, 5.2 s); 14 batches were embedded again | passed |
| dista, Mac | 23.4 s | 27.4 s and 27.2 s | +3.8 to +4.0 s | 2 tasks sent again (counted in the second run only), no input read again | passed |
| Ray Data, Mac | 40.2 s | 41.4 s | +1.3 s | the actor restarted; 9 batches embedded again | passed |

The flow lost only the batches in flight, which the head sent again, but
nothing starts a new embed worker in this bench, so the rest of the run had
E = 1. That is nearly all of its cost on `sai`: at 260.9 texts/s for the
first 60 s and then about 132 (one encoder on four cores) for the rest, the
run would take about 245 s, and it took 246. Ray Data restarts the actor,
at the cost of one model load. A cluster that replaces a lost worker, such
as a Kubernetes pod, would bring dista's cost down towards its retries and
a model load; that isn't measured here.

## Groups

Every dista run's states loaded only in workers with `DISTA_GROUP=embed`,
one per embed worker (`groups` in `runs.tsv`, from the `state loaded`
lines of each log); the head and the K workers never loaded the model. On
Ray's side the model loaded only in `MapWorker(MapBatches(Embed))`
processes. Passed on both machines.

## What is like-for-like and what isn't

- **The same**: the model's files, the batches (32 texts, the same rows),
  the output's columns, the check, the machine, and on `sai` the CPU sets
  of the embed processes and their thread counts.
- **The kernels differ.** dista runs encoder.mojo and Ray runs PyTorch.
  The comparison is of the two systems as someone would use them; the
  encoders alone are reported beside it so the framework's share is
  visible.
- **Only the embed processes are pinned** on `sai`. dista's driver, head
  and K workers, and Ray's driver, raylet, GCS and the workers that run its
  reads and writes, ran on any CPU, and at E = 4 they shared the 16 threads
  with the embed processes.
- **Ray's actors ran at nice 15** on `sai`, as `top` showed during the
  runs (this isn't recorded in the results folder). With nothing else
  running this costs nothing; it would under contention.
- **The Mac can't limit dista's threads.** Each embed process runs on the
  4 performance cores whatever E is, while each of Ray's actors had 4
  threads. At E = 4 dista ran 16 compute threads on 10 cores. On the Mac,
  the per-CPU-second numbers are the fairer comparison.
- **Memory is PSS on `sai` and RSS on the Mac.** RSS counts shared pages
  once per process, which overstates Ray (whose processes share its object
  store and libraries) more than dista.
- **Busy waiting.** PyTorch's threads spin between batches, and so do the
  Mojo runtime's by default; `MODULAR_THREAD_BUSY_WAIT_US=0` stops the
  latter. The default rows are the like-for-like ones.
- **The timings include the model's load** (0.04 to 0.06 s for encoder.mojo
  on the Mac and 0.21 to 0.23 s on `sai`; 2.7 to 3.9 s for a Ray actor on
  the Mac and 5.2 to 6.4 s on `sai`) and leave out starting the cluster
  (`ray.init`, 2.7 to 3.0 s). On `sai` Ray's load was about 1% of
  its time at 100,000 texts and 2% at 40,000.

## How the runs were made

Each results folder has `meta.txt` (the machine and the packages'
versions), `runs.tsv` (one row per run: the system, E, T, the CPU sets, the
texts a second, the CPU used, the peak memory, the kill, the check, the load
average, the commit and the exact command), `reference-check.log`, and for
each run `logs/<id>.log` (the program's output), `.procs.tsv` (every
process's CPU and peak, first and last memory) and `.series.tsv` (the
memory sum once a second).

- **`bench/embed/run.py`** (in the `ray` environment) runs one system in
  one configuration and samples every process of the job's tree once a
  second: the sum of PSS (`/proc/<pid>/smaps_rollup`) on Linux and of RSS
  (`ps`) on macOS. CPU is user + sys per process, the largest value sampled,
  summed, or `wait4`'s for the tree if that is larger. `--kill-after=S`
  sends SIGKILL to the first embed process to load the model, by its pid, S
  seconds after that load. Only processes it started are sampled or killed.
- **`bench/embed/runs.sh sai|mac RESULTS`** is the sequence of runs: the
  reference, the speed runs at each size (dista and Ray in turn), busy wait
  0, the encoders alone, recovery, the stub, and the full check of the
  reference.
- **The check.** The reference run (dista at the largest size, 400,000
  texts on `sai` and 100,000 on the Mac) was checked with `bench-embed
  check`, one process embedding the whole corpus with encoder.mojo: largest
  difference 0.0 on both (`reference-check.log`). Every other model run was
  compared with the reference by id: every id once, every value within
  1e-5. Texts don't depend on the corpus's size, so the reference covers
  the smaller corpora. Every model run passed: dista's largest difference
  was 0, Ray's 5.07e-7. The stub runs were checked with `bench-embed check
  --stub=1` and passed with 0.0.
- **Pinning on `sai`.** dista pins each embed worker with
  `sched_setaffinity` between `fork` and `exec` (`EMBED_PIN`), so the Mojo
  runtime sizes its thread pool to the set. Ray: each actor takes a free CPU
  set when it starts and pins every thread of its process (`--pin`) before
  PyTorch starts, with `torch.set_num_threads(T)` and `num_cpus=T`; a
  restarted actor takes the set its dead one held.
- **The CPU sets.** `sai`'s CPUs `c` and `c + 8` are one core's two
  threads, and 0-3 and 4-7 are its two CCXs. E = 2: `0-3` and `4-7`, four
  whole cores each, with the other eight threads idle. E = 4: `0,1,8,9`,
  `2,3,10,11`, `4,5,12,13` and `6,7,14,15`, two cores and their second
  threads each, all 16 threads.
- **Timing.** texts/s is what each program prints: dista's from the flow's
  start to its last result, Ray's from `read_parquet` to the end of
  `write_parquet`. The CPU columns cover each process's whole life,
  starting included.

### Running it

```sh
pixi run -e embed bench-embed-model    # bge-small-en-v1.5 at its pinned revision, 133 MB
pixi run -e embed bench-embed-corpus   # the corpus alone, and its token counts
pixi run -e embed bench-embed          # 4,000 texts through the flow, then the check
pixi run -e embed bench-embed-stub     # 640 texts with the stub, no model needed
./build/bench-embed run --texts=20000 --workers=2 --embed-workers=2
./build/bench-embed encode --texts=8000   # the encoder alone, in one process
```

Ray's side reads the corpus the embed environment wrote, so
`bench-embed-corpus` (or `bench-embed-stub`, for the stub's) comes first:

```sh
pixi run -e ray bench-embed-ray            # the same 4,000 texts on Ray Data
pixi run -e embed bench-embed-check        # build/embed/out-ray against encoder.mojo
pixi run -e ray bench-embed-ray-stub       # the stub's 640 texts on Ray Data
pixi run -e embed bench-embed-check-stub   # build/embed/out-ray-stub against the stub
pixi run -e ray python bench/embed/embed_ray.py --embed-workers=2 --threads=2
pixi run -e ray python bench/embed/embed_ray.py encode --threads=4   # PyTorch alone
./build/bench-embed check --out=DIR [--corpus=DIR] [--stub=1] [--tolerance=X]
```

The whole sequence, into a new results folder (about eight hours on `sai`
and under an hour on the Mac, on November 28):

```sh
pixi run -e embed bench-embed-build && pixi run -e embed bench-embed-model
sh bench/embed/runs.sh sai bench/embed/results/<date>-<host>   # or mac
```

`bench-embed-build` first checks out parquet.mojo and its pure-Mojo tins
under `build/embed-deps` (`bench/embed/deps.sh`), at the revisions of CI's
data job. Every setting is an environment variable or the same name as a
flag: `EMBED_TEXTS` (`--texts`, default 4,000), `EMBED_ROWS` (`--rows`,
texts per corpus file, 512), `EMBED_CORPUS` (`build/embed/corpus`),
`EMBED_OUT` (`build/embed/out`), `EMBED_MODEL`
(`build/embed/models/bge-small-en-v1.5`), `EMBED_STUB` (`--stub=1`),
`EMBED_WORKERS` (`--workers`, K, default 2), `EMBED_GROUP_WORKERS`
(`--embed-workers`, E, default 1), `EMBED_PIN` (one CPU set per embed
worker, separated by `/`), `EMBED_CHECK` (`--check=0` skips it) and
`EMBED_CORRUPT` (`--corrupt=1` writes one wrong value, which the check must
catch). Without the model, `bench-embed` says how to get it and exits
non-zero. A run prints the texts, the wall seconds and texts a second, each
operator's `FlowStats`, the peak RSS of the driver and of every process it
started, and each state's pid, group and load time.

No environment of the benchmark is part of the default one or of CI's test
jobs: the `embed` environment brings max-core (443 MB installed on macOS)
and the `ray` one installs 1.5 GB, so nothing in CI builds `embed.mojo`.

## What is unmeasured

- **Sharing**, and groups on a pool of several machines: they need pools
  with groups, morca's step 4.
- **A cluster.** Every run was on one machine. Recovery with a worker that
  is replaced, as a cluster would replace it, wasn't measured.
- **A GPU.** `sai` has none now, and encoder.mojo has no GPU path.
- **Runs on AWS.** They follow if the one-machine numbers leave a question
  that a cluster would answer.
- **The head past 1,000,000 spans.** That the head stops growing there
  follows from the code; no run was that long (about 15.5 million texts).
- **Moving the census's `mojo_embed` onto a flow.** Its corpus is about
  2,000 short texts, embedded in one call in about 2 s without dista, so
  the benchmark took its model and the shape of its texts instead. Moving
  it is a small change that comes after.

## Background

### Threads

The encoder uses every core of its process, and a `StatefulTask` runs one
call at a time per worker, so several embed workers on one machine would
each try to use all of it. encoder.mojo calls max-core's `parallelize` with
no worker count, which runs on the Mojo runtime's CPU pool, and that pool's
size can't be set from outside: the runtime libraries name only
`MODULAR_ENABLE_AFFINITY` and `MODULAR_THREAD_BUSY_WAIT_US` among their
thread settings, and neither changes the thread count. On macOS the pool is
sized from `hw.perflevel0.physicalcpu`, the performance cores, so an
encoder process on the Mac has 4 compute threads. On Linux the pool follows
the process's CPU affinity, so pinning the process (`taskset`, or
`EMBED_PIN`) limits it, which is how the runs on `sai` were made.
`MODULAR_THREAD_BUSY_WAIT_US=0` stops the pool's threads spinning between
tasks.

### Local mode and the encoder

A worker that `Runtime(workers=K, groups="embed=E")` forks can't run the
encoder. The Mojo runtime starts its CPU pool when the process starts, and
`fork` copies only the calling thread, so in the child `parallelize` waits
for ever for threads that aren't there (on macOS it crashes in
`_dispatch_semaphore_signal` or hangs in `_dispatch_semaphore_wait`). This
holds for any task that uses `parallelize`, not only the encoder. So
`embed.mojo` starts the head and the workers as new processes of the same
binary, as in a cluster (`DISTA_ROLE`, `DISTA_HEAD`, `DISTA_GROUP`), drives
them with `Runtime()`, and kills them by pid when the flow ends, reading
each one's peak RSS with `wait4`. `EMBED_LAUNCH=local` uses the local
mode's forks, which works with the stub only.

### The flow's types and files

- **The types.** The read emits a `Texts` per batch: the corpus file's
  name, the batch's index, its ids as a `Seq[Int64]` and its texts as a
  `Seq[String]`. The `StatefulTask` returns a `Vectors`: the same name and
  index, the ids, the dimension and the values as one `Seq[Float32]`, row
  after row. The sink returns a `Written`, the file's name and its row
  count, so the flow holds nothing large for an unfinished input. All
  three are plain structs, which dista's codec encodes field by field.
- **The corpus.** Each text is a name of one to three words, a description
  and one to three topics, as the census's `repo_input` builds them, for
  example "nn: A fast tokenizer for Mojo for GPUs, supporting Linux and
  macOS. Topics: llm, gpu, data". Files hold `id` (int64) and `text` (utf8)
  in row groups of 32. A corpus is written again only if its `manifest.txt`
  names other sizes or another version of the generator.
- **The output.** One file per batch, `EMBED_OUT/vectors/<file>-b<batch>.parquet`,
  with `id` (int64) and `vector` (binary: 384 little-endian float32 values,
  as the census stores them), written under a temporary name and moved into
  place. A rerun of an input overwrites its first attempt's files. Ray
  writes one file per block instead; the check matches rows by id, so the
  layout doesn't matter to it.
- **The stub** gives each text 384 values from an xorshift seeded by the
  text's FNV-1a hash, scaled to unit length. It sums its norm in fused
  multiply-adds, as the Mojo compiler makes `norm += v * v`, and the Python
  port in `embed_ray.py` does the same, so the two agree to the bit. In
  Python it is much slower than in Mojo, so Ray's stub runs are slower for
  that alone.
- **The groups check.** Each state writes `EMBED_OUT/loads/load-<pid>-<n>`
  with its `DISTA_GROUP` when it loads; the run prints them and fails if
  one isn't `embed`.
- **parquet.mojo from checkouts of its own.** The `embed` environment takes
  dista's tins as the default environment does, and `deps.sh` checks out
  parquet.mojo, thrift, hashes, snappy, deflate and threads' compat shim
  under `build/embed-deps` at the revisions CI's data job names, which it
  reads from `ci.yml`.

### Ray Data

- **The `ray` environment** takes `no-default-feature` and conda-forge
  alone, so it has no Mojo toolchain and the other environments' parts of
  `pixi.lock` don't change. It locks Python 3.12.16, ray-data 2.59.0 (the
  version bench/ray's image pins), PyTorch 2.14.1 for the CPU (`cpu_mkl` on
  linux-64, `cpu_generic` on macOS and linux-aarch64), sentence-transformers
  6.3.0, transformers 5.17.0, pyarrow 26.0.0 and numpy 2.5.5.
- **Accelerate on macOS.** conda-forge's PyTorch for macOS uses OpenBLAS by
  default, which ran PyTorch alone 2.5 times slower on the Mac than with
  `libblas` switched to Accelerate, as PyTorch's own wheels use there. The
  environment asks for Accelerate on osx-arm64 only.
- **The model.** Each actor loads the files `bench-embed-model` downloaded.
  That directory has no `modules.json`, and without one
  `SentenceTransformer(dir)` would pool by the mean, so the script builds
  it from its modules: the transformer, then the pooling
  `1_Pooling/config.json` names (CLS), and `normalize_embeddings=True`. It
  runs with `device="cpu"` and `HF_HUB_OFFLINE=1`.
- **E, T and the CPUs.** `compute=ActorPoolStrategy(size=E)` gives E
  actors, each with `num_cpus=T` and `torch.set_num_threads(T)`;
  `ray.init` gets `E * T + 2` CPUs. Ray's `num_cpus` is only a scheduling
  count; the thread count (and on `sai` the pinning) is what limits an
  actor.
- **The batches.** Each call records its first id and size, and the run
  reports any batch that isn't a corpus row group; none was. A corpus whose
  files aren't a multiple of 32 rows could give batches that span two
  files.

### The check across kernels

`./build/bench-embed check --out=DIR` reads every `*.parquet` file under
`DIR`, whatever its name, and compares it with one process embedding the
corpus a row group at a time with encoder.mojo (or the stub, with
`--stub=1`): every corpus id exactly once and no other, every value within
the tolerance. It prints the largest absolute difference and the smallest
cosine. PyTorch's vectors against encoder.mojo's, on the Mac during
development:

| Texts | largest absolute difference | smallest cosine |
|---|---|---|
| 4,000 | 4.5e-7 | 0.999999999999 |
| 20,000 | 5.1e-7 | 0.999999999999 |

The default tolerance with the model is therefore 1e-5, about 20 times the
largest difference seen (5.07e-7 in every Ray run of the gate); with the
stub it is 1e-6, and the differences are 0.0. A run with `--corrupt=1`
adds 0.01 to one value of id 0, and the check fails on it; so does a
missing file (missing ids) and a file copied twice (an id twice).

### How it was built

| PR | What |
|---|---|
| #170 | The corpus generator, `embed.mojo` as a flow, the single-process check, the stub encoder, and the `embed` environment |
| #172 | `embed_ray.py`, the `ray` environment, and the check across kernels |
| #173 | `run.py` and `runs.sh`, pinning on both sides, and the runs of November 28 |
| this one | The write-up |

The defaults confirmed on November 27, 2026: the benchmark lives in
dista's `bench/embed` on a generated corpus with the census's model, and
the census's own step isn't changed; Ray's side uses sentence-transformers
on PyTorch with the same weights; the numbers come from `sai` and the Mac,
not from AWS; the memory bound is shown by the stub over a large corpus,
with the model runs stopping at 400,000 texts; and the sharing bar waits
for step 4.
