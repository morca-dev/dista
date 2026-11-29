# The embedding gate: a plan

November 27, 2026 · a plan for step 5 of morca's
[layers.md](https://github.com/morca-dev/morca/blob/main/docs/layers.md);
PRs 1 to 3 are built (see "Running it", "PR 1 against the plan", "Ray
Data" and "Results so far")

The gate for `dista.flow` is an embedding job as a flow, beside the same job
on Ray Data: read text in batches, embed each batch with a sentence
encoder, write the vectors. This says what is measured, on what, and in
which PRs.

## What the census's own job tells us

The gate names the census's `mojo_embed` step. Read as it is today, it
can't be the benchmark unchanged:

- **Its corpus is about 2,000 short texts**, under 1 MB. It embeds them in
  one call in the step's own process, in about 2 s, and uses no dista.
- **It pins the dista before flows**, until morca is released on dista
  0.7.0 and the census moves both pins.

So the benchmark takes the census's model and the shape of its texts, and a
corpus made for it. Moving `mojo_embed` itself onto a flow is a small change
that comes after, and it isn't what the gate measures.

## The job

| | dista | Ray Data |
|---|---|---|
| Program | `bench/embed/embed.mojo` | `bench/embed/embed_ray.py` |
| Read | `Read[TaskStream]`: one corpus file per input, one batch of texts per item | `read_parquet` |
| Embed | `MapWith[StatefulTask]` holding an `Encoder` (encoder.mojo), in the group `embed` | `map_batches` with a class holding a `SentenceTransformer` |
| Write | `Map[Task]`: one Parquet file per batch, returning its name and row count | `write_parquet` |
| Model | `BAAI/bge-small-en-v1.5` at one pinned revision, the same files for both | the same |

- **The corpus is generated**, with a fixed seed: texts shaped like the
  census's repository descriptions (15 to 40 tokens), in Parquet files of
  a fixed number of rows. A generator makes any size, so nothing is
  downloaded but the model.
- **Batches are the inference batch** (32 texts), since a flow doesn't
  rebatch. The sink returns a name and a count, so the flow holds nothing
  large for an unfinished input.
- **The answer is checked.** Every run's vectors are compared with one
  process embedding the same files: the same rows, each vector within a
  small tolerance. dista against Ray is checked the same way; the encoder
  already matches sentence-transformers to eleven places on its fixtures.

## What is measured

| Bar (layers.md) | How | Where |
|---|---|---|
| Speed: rows per second per core at least Ray Data's | Both at the same number of embed processes and threads per process, on the same machine, best of three | `sai` (16 threads, Linux) and the Mac |
| Memory: peak under a fixed budget as the corpus grows | Peak memory of every process of the job, sampled, at 1, 2 and 4 times a base corpus; and dista's count of live objects | `sai` |
| Recovery: a worker killed mid-run costs its batches, the output is exact | Kill an embed worker by pid part way; the run finishes, reports reruns, and passes the same check | Both |
| Groups: the model runs only on its group's workers | Each state records its pid and group when it loads; only `embed` workers appear | Both |
| Sharing: two runs share a pool's machines | Not here: it needs pools with groups, step 4 in morca | Later |

Three things about these numbers that the write-up will state with them:

- **Embedding is slow, so the corpus can't be larger than the machine's
  memory.** At a few hundred texts a second, a corpus of several GB takes
  days. The model runs use 100,000, 200,000 and 400,000 texts, and a second
  run of the same flow with a stub in place of the model (a hash of the
  text, the same vector size) goes over a corpus several times larger
  than a memory limit fixed for the job. The stub run is what shows the
  bound.
- **"The same model" means the same weights, not the same kernels.** dista
  runs encoder.mojo and Ray runs PyTorch. The comparison is of the two
  systems as someone would use them, and a per-process rate of each
  encoder alone is reported beside it, so the framework's share is visible.
- **Memory is the sum over the job's processes**, measured the same way
  for both (proportional set size on Linux, so Ray's shared object store
  is counted once).

## Threads

The encoder uses every core of its process, and a `StatefulTask` runs one
call at a time per worker. Several embed workers on one machine would each
try to use all of it. The plan asked whether the encoder's threads can be
limited from outside.

**Result (PR 1, on the Mac): they can't.** encoder.mojo calls max-core's
`parallelize` with no worker count, which runs on the Mojo runtime's CPU
pool. That pool's size isn't read from any setting: the runtime libraries
in the `embed` environment (`libAsyncRTRuntimeGlobals.so`,
`libKGENCompilerRTShared.dylib`, `libMDriver.dylib`) name only
`MODULAR_ENABLE_AFFINITY` and `MODULAR_THREAD_BUSY_WAIT_US` among their
thread settings, and on macOS the pool is sized from
`hw.perflevel0.physicalcpu`, the performance cores. On this Mac (4
performance and 6 efficiency cores) an encoder process has 6 threads: the
main one, 4 that compute and one idle.

The encoder alone (`bench-embed encode`, 8,000 texts, `/usr/bin/time -l`;
CPU is user + sys over real):

| Setting | texts/s | real s | user s | CPU |
|---|---|---|---|---|
| none | 661 | 12.2 | 33.8 | 2.8 cores |
| `MODULAR_ENABLE_AFFINITY=1` | 663 | 12.2 | 33.8 | 2.8 |
| `MODULAR_NUM_THREADS=1` (not a setting: a control) | 660 | 12.2 | 33.9 | 2.8 |
| `OMP_NUM_THREADS=1` (a control) | 655 | 12.3 | 34.1 | 2.8 |
| `MODULAR_THREAD_BUSY_WAIT_US=0` | 777 | 10.4 | 21.0 | 2.0 |

None of them changes the thread count. `MODULAR_THREAD_BUSY_WAIT_US=0`
stops the pool's threads spinning between tasks: a third less CPU and 17%
more texts a second, here.

So what E embed workers give on this Mac, as whole flows (8,000 texts,
K = 2 workers in no group, no check, the model's load included):

| E | texts/s | with `MODULAR_THREAD_BUSY_WAIT_US=0` | CPU (user over real) | peak RSS, sum of all processes |
|---|---|---|---|---|
| 1 | 659 | 766 | 2.8 / 2.0 cores | 350 MB |
| 2 | 865 | 996 | 4.6 / 3.5 | 641 MB |
| 4 | 1,043 | 1,288 | 7.2 / 6.1 | 1,223 MB |

More embed processes help here because one process uses only the 4
performance cores and the others are idle; each embed process adds about
290 MB. The choice the plan named is still open: add a thread limit to
encoder.mojo (`parallelize` takes a worker count), or compare one embed
process with every core on each side.

On Linux the choice isn't needed: the pool follows the process's CPU
affinity, so `taskset` limits an embed process from outside. The encoder
alone on `sai` (16 threads, x86-64), 4,000 texts, single runs on
2026-11-27:

| `taskset -c` | texts/s |
|---|---|
| `0-15` | 165 |
| `0-3` | 130 |
| `0` | 48 |
| `0-15`, `MODULAR_THREAD_BUSY_WAIT_US=0` | 179 |

One process gains little past 4 cores there, so the runs on `sai` will use
several embed processes pinned to a few cores each, and Ray's side the same
number of actors with as many CPUs and PyTorch threads. The whole flow on
`sai` with one unpinned embed worker passes its check at 160 texts/s, with
295 MB in the embed worker and 403 MB over all five processes.

### Local mode and the encoder

A worker that `Runtime(workers=K, groups="embed=E")` forks can't run the
encoder. The Mojo runtime starts its CPU pool when the process starts, and
`fork` copies only the calling thread, so in the child `parallelize` waits
for ever for threads that aren't there (on macOS it crashes in
`_dispatch_semaphore_signal` or hangs in `_dispatch_semaphore_wait`). This
holds for any task that uses `parallelize`, not only the encoder. So
`embed.mojo` starts the head and the workers as new processes of the same
binary, as in a cluster (`DISTA_ROLE`, `DISTA_HEAD`, `DISTA_GROUP`), and
drives them with `Runtime()`. `EMBED_LAUNCH=local` uses the local mode's
forks, which works with the stub only.

## PRs

| # | What | Done when |
|---|---|---|
| 1 | **(done)** The corpus generator, `embed.mojo` as a flow, the single-process check, the stub encoder; an `embed` environment in `pixi.toml` with encoder.mojo, outside the default one; the answer on threads | `pixi run -e embed bench-embed` passes its check on the Mac and on `sai` |
| 2 | **(done)** `embed_ray.py` and a `ray` environment (Ray Data, PyTorch for CPU, sentence-transformers), checked against the same reference | The Ray run passes the same check on both machines |
| 3 | **(done)** The runs: a script that samples memory, runs the sizes, kills a worker, and writes a results folder as `bench/cloud` does | The table above is filled in for both systems |
| 4 | The write-up: this file becomes the results, with what the gate passed, what it didn't and what is still unmeasured | Merged with the numbers |

No environment of the benchmark is part of the default one or of CI's test jobs. The
plan had CI build `embed.mojo` and run it on a few hundred texts with the
stub, so it can't rot; PR 1 leaves that out, since the `embed` environment
is a large install (see "PR 1 against the plan").

## Running it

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

`bench-embed-build` first checks out parquet.mojo and its pure-Mojo tins
under `build/embed-deps` (`bench/embed/deps.sh`), at the revisions of CI's
data job. Every setting is an environment variable or the same name as a
flag: `EMBED_TEXTS` (`--texts`, default 4,000), `EMBED_ROWS` (`--rows`,
texts per corpus file, 512), `EMBED_CORPUS` (`build/embed/corpus`),
`EMBED_OUT` (`build/embed/out`), `EMBED_MODEL`
(`build/embed/models/bge-small-en-v1.5`), `EMBED_STUB` (`--stub=1`),
`EMBED_WORKERS` (`--workers`, K, default 2), `EMBED_GROUP_WORKERS`
(`--embed-workers`, E, default 1), `EMBED_CHECK` (`--check=0` skips it) and
`EMBED_CORRUPT` (`--corrupt=1` writes one wrong value, which the check must
catch). Without the model, `bench-embed` says how to get it and exits
non-zero. A run prints the texts, the wall seconds and texts a second, each
operator's `FlowStats`, the peak RSS of the driver and of every process it
started, and each state's pid, group and load time.

### First numbers (single runs from development, not the gate's results)

On an Apple M4 Mac mini (4 performance and 6 efficiency cores, 24 GB,
macOS 27.2.1), November 27, 2026, with the default K = 2:

| Run | texts | E | texts/s | peak RSS |
|---|---|---|---|---|
| `bench-embed` (model, check passed, largest difference 0.0) | 4,000 | 1 | 665 | 291 MB the embed worker, 350 MB all five processes |
| model, no check | 8,000 | 1, 2, 4 | 659, 865, 1,043 | 350, 641, 1,223 MB all processes (see "Threads") |
| stub, check passed | 250,000 | 1 | 97,700 | 90 MB all processes |
| stub, check passed | 1,000,000 | 1 | 97,500 | 106 MB |
| stub, check passed | 2,000,000 (136 MB of corpus, 3.3 GB of vectors) | 1 | 96,900 | 124 MB |

In the stub runs the workers stay at 14 to 17 MB whatever the corpus. The
head and the driver grow with the number of batches: from 20 to 38 MB and
from 21 to 37 MB between 7,813 and 62,500 batches, about 0.3 KB a batch
each. The driver's part is partly the bench's own list of the files
written, which the check needs; the head's is unexplained so far, and the
memory bar in PR 3 will have to look at it.

### PR 1 against the plan

- **The types.** The read emits a `Texts` per batch: the corpus file's
  name, the batch's index, its ids as a `Seq[Int64]` and its texts as a
  `Seq[String]`. The `StatefulTask` returns a `Vectors`: the same name and
  index, the ids, the dimension and the values as one `Seq[Float32]`, row
  after row. The sink returns a `Written`, the file's name and its row
  count. All three are plain structs, which dista's codec encodes field by
  field; a `RecordBatch` would have worked too, but needs building twice.
- **The corpus.** Text `i` depends only on the seed (20261127) and `i`,
  and has id `i`, so any size or layout holds the same texts. Each is a
  name of one to three words, a description and one to three topics, as
  the census's `repo_input` builds them, for example "nn: A fast tokenizer
  for Mojo for GPUs, supporting Linux and macOS. Topics: llm, gpu, data";
  15 to 39 tokens, 25 on average, on the first file. Files hold `id`
  (int64) and `text` (utf8) in row groups of 32, and the read asks for
  batches of 32 too. A corpus is written again only if its
  `manifest.txt` names other sizes or another version of the generator.
- **The output.** One file per batch, `EMBED_OUT/vectors/<file>-b<batch>.parquet`,
  with `id` (int64) and `vector` (binary: 384 little-endian float32
  values, as the census stores them), written under a temporary name and
  moved into place. A rerun of an input overwrites its first attempt's
  files, and the check reads only the files the results name.
- **The check** embeds the same files in the driver, batch by batch as the
  flow does, so padding is the same, with the same encoder. Every id must
  come back exactly once, in the file and row it was read from, and every
  value within 1e-5 of the single process's. On every run so far the
  largest difference was 0.0. A mismatch raises with the id, the value and
  both numbers, and the program exits non-zero.
- **The stub** gives each text 384 values from an xorshift seeded by the
  text's FNV-1a hash, scaled to unit length.
- **The groups bar.** Each state writes `EMBED_OUT/loads/load-<pid>-<n>`
  with its `DISTA_GROUP` when it loads; the run prints them and fails if
  one isn't `embed`.
- **Processes, not forks**, for the reason in "Local mode and the
  encoder". `embed.mojo` starts the head and the K + E workers itself, and
  kills them by pid when the flow ends, reading each one's peak RSS with
  `wait4`.
- **parquet.mojo from checkouts of its own.** The data environment
  compiles parquet.mojo from checkouts next to this one, which on a
  developer's machine can be at any revision, and the parquet-mojo package
  pins another arrow-mlake than dista. The `embed` environment takes
  dista's tins as the default environment does, and `deps.sh` checks out
  parquet.mojo, thrift, hashes, snappy, deflate and threads' compat shim
  under `build/embed-deps` at the revisions CI's data job names, which it
  reads from `ci.yml`.
- **No CI step.** CI installs one environment per job, and the `embed`
  environment brings max-core (443 MB installed on macOS). Running the
  stub in CI needs that install in the data job or a job of its own, so it
  is left for a decision.

## Ray Data (PR 2)

`embed_ray.py` runs the same job on Ray Data: `read_parquet` over the
corpus files, `map_batches` with a class `Embed` that holds a
`SentenceTransformer`, and `write_parquet` into `OUT/vectors`, with the
columns the flow writes (`id` int64, `vector` binary of 384 little-endian
float32 values). Its flags are `embed.mojo`'s where they apply, plus
`--threads` (T), `--cpus` and `--ray-tmp`; `encode` runs PyTorch alone in
one process, as `bench-embed encode` runs encoder.mojo.

- **The `ray` environment** takes `no-default-feature` and conda-forge
  alone, so it has no Mojo toolchain and the other environments' parts of
  `pixi.lock` don't change. It locks Python 3.12.16, ray-data 2.59.0 (the
  version bench/ray's image pins), PyTorch 2.14.1 for the CPU (the
  `cpu_generic` build on macOS and linux-aarch64, `cpu_mkl` on linux-64),
  sentence-transformers 6.3.0, transformers 5.17.0, pyarrow 26.0.0 and
  numpy 2.5.5, on osx-arm64, linux-64 and linux-aarch64. It installs
  1.5 GB on macOS.
- **Accelerate on macOS.** conda-forge's PyTorch for macOS uses OpenBLAS
  by default, which ran PyTorch alone at 205 texts/s (4,000 texts, 4
  threads). With `libblas` switched to Accelerate, as PyTorch's own wheels
  use there, it runs at 516. The environment asks for Accelerate on
  osx-arm64 only.
- **The model.** Each actor loads the files `bench-embed-model` downloaded,
  so the weights are the same files encoder.mojo reads. That directory has
  no `modules.json`, and without one `SentenceTransformer(dir)` would pool
  by the mean, so the script builds it from its modules: the transformer,
  then the pooling `1_Pooling/config.json` names (CLS), and
  `normalize_embeddings=True`. It runs with `device="cpu"`, so MPS is never
  picked. `HF_HUB_OFFLINE=1` is set, and nothing is downloaded.
- **E, T and the CPUs.** `compute=ActorPoolStrategy(size=E)` (what
  `concurrency=E` meant before Ray 2.51 deprecated it) gives E actors, each
  with `num_cpus=T` and `torch.set_num_threads(T)`. `ray.init` gets
  `E * T + 2` CPUs, two more for the read and write tasks, as the flow has
  K = 2 workers for them. Ray's `num_cpus` is only a scheduling count;
  the thread count is what limits an actor.
- **The batches are the same.** Ray reads each corpus file as one block of
  512 rows, and `map_batches(batch_size=32)` cuts it into the file's row
  groups. Each call records its first id and size, and every run so far
  had every batch equal to a corpus row group (125 of 125 at 4,000 texts,
  625 of 625 at 20,000), so padding is the same on both sides. A corpus
  whose files aren't a multiple of 32 rows could give batches that span two
  files; the run reports any batch that isn't a row group.
- **The output files differ.** Ray writes one file per block (8 files at
  4,000 texts), the flow one per batch (125). The check matches rows by
  id, so the layout doesn't matter to it.
- **The stub is the same to the bit.** `embed.mojo`'s stub sums its norm
  in fused multiply-adds, as the Mojo compiler makes `norm += v * v`, and
  the Python port does the same. Its largest difference from the Mojo stub
  is 0.0; summed without fusing, one value in ten differed in its last bit.
  In Python the stub runs at about 8,400 texts/s in one actor, against
  154,000 for the flow's, so Ray's stub runs will be slower for that alone.
- **Memory** is printed for the driver and each embed actor (`ru_maxrss`).
  Ray's own processes and its read and write workers aren't counted; PR 3's
  sampler measures every process of both jobs.

### The check across kernels

`./build/bench-embed check --out=DIR` reads every `*.parquet` file under
`DIR`, whatever its name, and compares it with one process embedding the
corpus a row group at a time with encoder.mojo (or the stub, with
`--stub=1`): every corpus id exactly once and no other, every value within
the tolerance. It prints the largest absolute difference and the smallest
cosine. PyTorch's vectors against encoder.mojo's, on this Mac:

| Texts | largest absolute difference | smallest cosine |
|---|---|---|
| 4,000 | 4.5e-7 | 0.999999999999 |
| 20,000 | 5.1e-7 | 0.999999999999 |

The default tolerance with the model is therefore 1e-5, about 20 times the
largest difference seen; with the stub it is 1e-6, and the differences are
0.0. The flow's own check keeps 1e-5. A run with `--corrupt=1` adds 0.01 to
one value of id 0, and the check fails on it; so does a missing file
(missing ids) and a file copied twice (an id twice).

### First numbers for Ray Data (single runs from development, not the gate's results)

The same Mac, November 27, 2026, 20,000 texts (40 files of 512 rows), the
model's load included and Ray's or the cluster's start not, every Ray run
passing its check:

| Run | E | T | texts/s | peak RSS of an embed process |
|---|---|---|---|---|
| dista flow (K = 2) | 1 | 4 (the performance cores; not settable) | 666 | 291 MB (PR 1, 4,000 texts) |
| Ray Data | 1 | 4 | 459 | 811 MB |
| Ray Data | 2 | 2 | 451 | 900 MB |
| dista flow | 2 | 4 each | 859 | |
| Ray Data | 2 | 4 | 504 | 925 MB |
| Ray Data | 4 | 2 | 625 | 950 to 967 MB |
| dista flow | 4 | 4 each | 1,091 | |
| Ray Data | 4 | 4 | 653 | 902 to 918 MB |

The flow's sums over all its processes were 350, 642 and 1,224 MB at E = 1,
2 and 4. Ray's driver peaked at 227 MB. Each encoder alone, in one process
(`bench-embed encode` and `embed_ray.py encode`, 20,000 texts, the load not
included):

| Encoder | threads | texts/s |
|---|---|---|
| encoder.mojo | 4 (the performance cores) | 664 |
| PyTorch 2.14.1 (Accelerate) | 4 | 510 |
| PyTorch | 2 | 435 |
| PyTorch | 1 | 331 |

At 4,000 texts (the `bench-embed-ray` default) Ray Data ran at 357
texts/s with E = 1 and T = 4, where the flow ran at 659: the actor's start
and the model's load (2.6 s) weigh more in a run of 11 s.

So most of the gap at E = 1 is the encoders' (664 against 510 texts/s
alone); the rest is Ray's actor start and model load (2.5 s of the 43.6 s)
and its reads and writes. Three things make the comparison uneven, and the
write-up should say them:

- **The kernels differ**, and PyTorch's speed depends on its BLAS: with
  conda-forge's default OpenBLAS it was 2.5 times slower here.
- **Threads can be limited on Ray's side and not on dista's on macOS.** At
  E = 4 each dista embed process still runs 4 threads, 16 on 10 cores;
  Ray's T = 2 row gives each actor 2. On Linux, `taskset` evens this out.
- **An embed process costs about three times the memory on Ray's side**
  (811 MB against 291 MB), most of it PyTorch and transformers rather than
  Ray itself.

On `sai` (16 threads, x86-64, PyTorch on MKL), 4,000 texts, single runs on
2026-11-27: both sides pass the check, Ray Data's with a largest difference
of 3.9e-7 and a smallest cosine of 0.9999999999992. The flow, with one
embed worker that isn't pinned, made 159 texts/s; Ray Data with one actor
of 4 threads made 72.5. These two settings aren't comparable, since the
flow's embed worker could use all 16 threads; PR 3 pins both.

## Results so far (PR 3)

The runs of November 28, 2026, in two folders: `results/2026-11-28-sai`
(Linux, AMD Threadripper 1900X, 8 cores and 16 threads, 62 GiB) and
`results/2026-11-28-bgent` (the Mac mini of "Threads": Apple M4, 4
performance and 6 efficiency cores, 24 GiB). Each has `meta.txt` (the
machine and the packages' versions), `runs.tsv` (one row per run: the
system, E, T, the CPU sets, the texts a second, the CPU used, the peak
memory, the kill, the check, the load average, the commit and the exact
command) and `logs/<id>.log`, `.procs.tsv` (every process's CPU and memory)
and `.series.tsv` (the memory sum once a second). PR 4 writes these up;
this section gives the numbers and where each comes from. The full write-up
is left for PR 4.

### How the runs were made

- **`bench/embed/run.py`** (in the `ray` environment) runs one system in one
  configuration and samples every process of the job's tree once a second:
  the sum of PSS (`/proc/<pid>/smaps_rollup`) on Linux, so Ray's shared
  object store counts once, and the sum of RSS on macOS, which counts shared
  pages once per process and so overstates Ray's more than dista's. CPU is
  user + sys per process, the largest value sampled, summed (or `wait4`'s
  for the tree, if larger). `bench/embed/runs.sh sai|mac RESULTS` is the
  sequence of runs. `--kill-after=S` sends SIGKILL to the first embed
  process to load the model, by its pid, S seconds after that load.
- **The check.** A reference run is checked with `bench-embed check` (one
  process embedding the whole corpus with encoder.mojo): on `sai` the 400,000
  texts, largest difference 0.0 (`2026-11-28-sai/reference-check.log`); on
  the Mac the 100,000, 0.0 (`2026-11-28-bgent/reference-check.log`). Every
  other model run is compared with that reference by id: every id once,
  every value within 1e-5. Texts don't depend on the corpus's size, so the
  reference covers the smaller corpora. Every model run passed; dista's
  largest difference was 0, Ray's 5.07e-7. The stub runs were checked with
  `bench-embed check --stub=1` and passed with 0.0.
- **Pinning on `sai`.** dista: each embed worker is pinned with
  `sched_setaffinity` between `fork` and `exec` (`EMBED_PIN`, new in
  `embed.mojo`), so the Mojo runtime sizes its pool to the set: 5 threads,
  all on the set. Ray: each actor takes a free CPU set when it starts and
  pins every thread of its process (`--pin`, new in `embed_ray.py`) before
  PyTorch starts, with `torch.set_num_threads(T)` and `num_cpus=T`; a
  restarted actor takes the set its dead one held. Its 53 threads were all
  on the set. Everything else is unpinned on both sides: dista's driver,
  head and K = 2 workers, and Ray's driver, raylet, GCS and the workers that
  run the reads and writes. Ray's actors ran at nice 15 (as `top` showed);
  nothing else ran on `sai`.
- **The CPU sets.** `sai`'s CPU `c` and `c + 8` are one core's two threads,
  and 0-3 and 4-7 are its two CCXs. E = 2, T = 4: `0-3` and `4-7`, four
  whole cores each, eight in all, the other eight threads idle. E = 4,
  T = 4: `0,1,8,9`, `2,3,10,11`, `4,5,12,13`, `6,7,14,15`, two cores and
  their second threads each, all 16 threads.
- **The Mac** can't limit dista's threads (see "Threads"): each embed
  process runs on the 4 performance cores. Ray's actors had T = 4. The Mac
  is shared with other sessions; the 1-minute load average before each run
  is in `runs.tsv` (1.0 to 8.5, our own previous run included).
- **Timing.** texts/s is what each program prints: dista's from the flow's
  start to its last result, Ray's from `read_parquet` to the end of
  `write_parquet`; both include the model's load (0.05 to 0.2 s for
  encoder.mojo, 5 to 9 s for an actor on `sai`) and leave out starting the
  cluster (`ray.init`, 3 s). The CPU columns are over the whole process's
  wall time, starting included.

### Speed on `sai`

texts/s, best of three at 100,000 and single runs at 200,000 and 400,000;
the three runs are in `runs.tsv`. "per CPU" divides by the E × T CPUs
pinned; "per CPU-second" divides the texts by the CPU the whole job used.

| E × T, CPU sets | System | 100,000 (three runs) | 200,000 | 400,000 | per CPU at 100,000 | CPU used (cores) | texts per CPU-second |
|---|---|---|---|---|---|---|---|
| 2 × 4, `0-3/4-7` | dista | **257.5** (200.1, 257.5, 256.3) | 215.3 | 254.0 | 32.2 | 6.7 | 38.4 |
| | dista, `MODULAR_THREAD_BUSY_WAIT_US=0` | 253.8 (246.8, 249.6, 253.8) | | | 31.7 | 5.9 | 42.5 |
| | Ray Data | **163.2** (155.8, 163.2, 162.5) | 166.4 | 164.4 | 20.4 | 8.0 | 20.2 |
| 4 × 4, pairs of threads | dista | **300.9** (300.6, 300.8, 300.9) | 300.6 | 300.0 | 18.8 | 15.1 | 20.0 |
| | dista, `MODULAR_THREAD_BUSY_WAIT_US=0` | 309.9 (309.4, 309.3, 309.9) | | | 19.4 | 14.6 | 21.2 |
| | Ray Data | **143.1** (143.1, 143.1, 142.6) | 144.4 | 145.1 | 8.9 | 15.5 | 9.1 |

- **The bar passed on `sai`**: the flow made 1.58 times Ray Data's texts a
  second per pinned CPU at E = 2 and 2.10 times at E = 4, with the same
  setting of everything but the kernels. Without the busy-wait setting the
  dista rows are the like-for-like ones; the setting changed little here
  (−1.4% at E = 2, +3.0% at E = 4).
- **What each side really used.** Ray's actors used all their 8 CPUs at
  E = 2 (4,856 of 4,958 CPU-seconds in the actors), dista's embed workers
  6.7 of their 8 (2,599 of 2,606 CPU-seconds): PyTorch's threads spin
  between batches and encoder.mojo's mostly don't. Ray's other processes,
  the reads and writes among them, took 103 CPU-seconds more, dista's 6.
  At E = 4 both used nearly all 16 threads.
- **Hyperthreads hurt PyTorch.** Ray at E = 4 on all 16 threads was slower
  than at E = 2 on 8 whole cores (143 against 163). The flow gained 17%.
- **One slow dista run.** The first 100,000 run at E = 2 made 200.1 and the
  200,000 run 215.3, against 254 to 258 for the other three runs of that
  setting, with nothing else running and the same CPU sets; their CPU was
  lower too (5.5 and 5.8 cores against 6.7). It isn't explained. The best
  of three is reported, and both are in the table.

### Speed on the Mac

texts/s; best of three at 20,000 (the three in brackets) and single runs at
100,000. dista's embed processes have 4 threads each on the performance
cores whatever E is; Ray's have T = 4.

| E | dista | dista, busy wait 0 | Ray Data | dista 100,000 | dista 100,000, busy wait 0 | Ray 100,000 | CPU used at 20,000, dista / busy wait 0 / Ray (cores) |
|---|---|---|---|---|---|---|---|
| 1 | **661.3** (658.5, 661.3, 659.6) | 770.2 (760.4, 770.2, 765.4) | **451.8** (439.6, 451.8, 449.1) | 665.4 | 760.5 | 480.3 | 2.8 / 2.1 / 2.0 |
| 2 | **867.0** (867.0, 855.1, 845.6) | 880.2 (733.9, 880.2, 679.4) | **504.9** (504.9, 500.0, 437.7) | 786.6 | 1,009.1 | 505.8 | 4.7 / 3.6 / 3.0 |
| 4 | **1,111.2** (1,073.3, 1,111.2, 942.1) | 1,305.6 (1,305.6, 1,300.8, 1,298.6) | **653.0** (598.6, 653.0, 574.6) | 1,067.1 | 1,222.8 | 710.3 | 7.8 / 6.2 / 5.3 |

- At equal E the flow is 1.46 to 1.72 times faster, but uses more CPU,
  since its threads can't be limited here: texts per CPU-second at
  20,000 were 236, 183 and 141 for dista at E = 1, 2, 4, 373, 244 and 207
  with busy wait 0, and 204, 149 and 106 for Ray. So per CPU-second dista
  is ahead by 1.16 to 1.34 times with the default setting and 1.63 to 1.96
  times with busy wait 0. The busy-wait rows at E = 2 vary from 679 to
  1,009 texts/s; the Mac's other sessions were busy then (load 5 to 7).

### The encoders alone

One process, 20,000 texts, the load not included; single runs.

| Machine, CPUs | encoder.mojo | encoder.mojo, busy wait 0 | PyTorch 2.14.1 |
|---|---|---|---|
| `sai`, `0-3` (T = 4) | 132.0 | 130.2 | 86.2 |
| `sai`, `0,1,8,9` (T = 4) | 83.6 | 83.5 | 42.8 |
| Mac (dista: 4 performance cores; PyTorch T = 4) | 626.4 | 775.8 | 502.3 |

**The frameworks' share.** On `sai` the flow made 97.5% of E times its
encoder alone at E = 2 (257.5 of 2 × 132.0) and 90.0% at E = 4 (300.9 of
4 × 83.6); Ray Data 94.7% (163.2 of 2 × 86.2) and 83.6% (143.1 of 4 × 42.8).
The single-process numbers had the other CPU sets idle, so part of the gap
at E = 4 is the processes sharing caches and memory, not the framework. So
most of the flow's lead is encoder.mojo's (1.53 times PyTorch on whole
cores, 1.95 times on pairs of threads), and a little is the framework's.

### Memory

Peak of the sum over every process of the job, sampled once a second; PSS
on `sai`, RSS on the Mac. "live objects" is the most the dista head held
at once (`Runtime.stats`, about once a second).

| `sai` | 100,000 | 200,000 | 400,000 | dista's live objects |
|---|---|---|---|---|
| dista, E = 2 | 399.2 to 400.5 MB | 403.5 | 409.2 | 49 at every size |
| Ray Data, E = 2 | 2,455.8 to 2,456.7 MB | 2,476.8 | 2,513.8 | |
| dista, E = 4 | 758.8 to 760.5 MB | 760.0 | 769.7 | 49 |
| Ray Data, E = 4 | 3,400.9 to 3,417.2 MB | 3,457.8 | 3,519.4 | |

On the Mac (RSS) the flow's sum was 350, 643 and 1,225 MB at E = 1, 2 and
4 and Ray's 2.5, 3.6 and 5.5 GB, at both sizes.

**The head grows.** Its PSS went from 8.6 to 13.6 MB over the 12,500
batches of the 400,000 run at E = 2 (and 8.5 to 13.5 at E = 4), 0.4 KB a
batch, while its live objects stayed at 49. That and the bench's own list
of written files in the driver are what grows in the model runs.

**The stub over a corpus larger than the budget.** The budget is 512 MB
for the whole job. The stub runs on `sai` (E = 4, the same CPU sets) wrote
up to 10,000,000 texts: 679 MB of corpus and 15.4 GB of vectors, 30 times
the budget.

| Texts (corpus) | dista peak | dista texts/s | Ray Data peak | Ray texts/s |
|---|---|---|---|---|
| 1,000,000 (68 MB) | 85.1 MB | 99,730 | 1,940.0 MB | 16,385 |
| 4,000,000 (272 MB) | 148.5 MB | 100,195 | 2,232.7 MB | 17,018 |
| 10,000,000 (679 MB) | 259.9 MB | 93,726 | 2,825.7 MB | 17,176 |

The flow stayed under the budget at every size, but its peak isn't flat:
it grew by about 19 MB per million texts. At 10,000,000 the workers stayed
at 6 to 9 MB each, the driver reached 132.7 MB (mostly the bench's list of
312,500 files written, which the check needs) and the head 85.2 MB, from
12.4 (0.23 KB a batch, with 53 live objects at most). So the bound holds
for dista's workers and not yet for its head; the head's growth is still
unexplained, and at this rate the budget would be reached at roughly 23
million texts. Ray Data was over the budget at every size and grew too: its
driver reached 388 MB and the two workers that ran the reads and writes 612
and 633 MB.

### Recovery

E = 2; one embed process killed with SIGKILL by pid part way, 60 s after
the first model load on `sai` (40,000 texts) and 10 s on the Mac (20,000).
Single runs, each beside a run without the kill.

| | without the kill | with the kill | cost | what happened | check |
|---|---|---|---|---|---|
| dista, `sai` | 153.3 s | 246.8 s and 246.3 s | +93 s (+61%) | 2 tasks retried by the head (counted in the second run only), no input read again; the run went on with one embed worker | passed |
| Ray Data, `sai` | 249.6 s | 255.8 s | +6.2 s (+2.5%) | Ray restarted the actor (a third load, on the dead one's CPU set); 14 batches embedded again | passed |
| dista, Mac | 23.4 s | 27.4 s and 27.2 s | +3.8 to +4.0 s | 2 tasks retried by the head (counted in the second run only; the first ran before the count was recorded), no input read again | passed |
| Ray Data, Mac | 40.2 s | 41.4 s | +1.3 s | the actor restarted; 9 batches embedded again | passed |

The flow lost only the batches in flight (the head sent them again), but
nothing starts a new embed worker in this bench, so the rest of the run had
E = 1: that is most of its cost on `sai`. Ray Data restarts the actor in a
new process, at the cost of a model load. A cluster that restarts a lost
worker (a Kubernetes pod) would bring dista's cost down to its retries; that
isn't measured here.

### Groups

Every dista run's states loaded only in workers with `DISTA_GROUP=embed`,
one per embed worker (`groups` in `runs.tsv`, from the `state loaded`
lines in each log); the head and the K workers never loaded the model. On
Ray's side the model loaded only in `MapWorker(MapBatches(Embed))`
processes. Passed on both machines.

### The bars

| Bar | Result | Evidence |
|---|---|---|
| Speed: per core at least Ray Data's | **Passed** on `sai` with the same CPU sets (1.58 and 2.10 times), and on the Mac per CPU-second (1.16 to 1.34 times, default setting) | `2026-11-28-sai/runs.tsv`, `2026-11-28-bgent/runs.tsv` |
| Memory: peak under a fixed budget as the corpus grows | **Not met as stated.** Under the 512 MB budget at every size up to 30 times it, with the workers flat and the live objects flat, but the head (0.23 to 0.4 KB a batch) and the bench's driver grow with the corpus. Ray Data was over the budget and grew too | the stub rows and `logs/*stub*.procs.tsv` |
| Recovery: a killed worker costs its batches, the output is exact | **Passed** for exactness and for the batches redone; the time cost on `sai` is large because the bench doesn't replace the worker | the `kill` and `no-kill` rows |
| Groups | **Passed** | `groups` in `runs.tsv` |
| Sharing | Not measured (step 4) | |

## Not in this plan

- The sharing bar, and groups on a pool of several machines.
- A GPU: `sai` has none now and the encoder has no GPU path.
- Runs on AWS. They follow if the one-machine numbers leave a question a
  cluster would answer.
- Moving the census's `mojo_embed` onto a flow.

## Defaults (confirmed 2026-11-27)

1. The benchmark lives in dista's `bench/embed`, on a generated corpus,
   with the census's model. The census's own step isn't changed.
2. Ray's side uses sentence-transformers on PyTorch with the same weights.
3. The numbers come from `sai` and this Mac, not from AWS.
4. The memory bound is shown by the stub run over a large corpus, and the
   model runs stop at 400,000 texts.
5. The sharing bar waits for step 4.
