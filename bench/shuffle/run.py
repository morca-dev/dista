"""One measured run of the shuffle benchmark (bench/shuffle/README.md, "Results").

    python bench/shuffle/run.py --system=flow --parts=16 --workers=8 \\
        --results=bench/shuffle/results/X

Runs one system in one configuration (`flow`: `build/shuffle-flow-<parts>`;
`hand`: `build/shuffle` with `SHUFFLE_REDUCERS=<parts>`, both in the data
environment; `ray`: `bench/ray/shuffle_ray.py` with `--ray-python`), with
`SHUFFLE_WORKERS` workers (a local Ray's CPUs) and `TAXI_PASSES` passes, and:

- samples the job's process tree every `--interval` s (bench/runlib.py): the
  sum of PSS on Linux; also the bytes used in `/dev/shm`, where dista's node
  store and Ray's object store live, and the machine's used memory
  (MemTotal - MemAvailable), each less what they were before the run;
- checks the answer: the `ANSWER` and `TOP` lines against `--reference`, an
  answer of one process, by the bench's rules (groups, trips, the top 10's
  keys and counts exactly, sums and means to 1e-9 relative), and with
  `--identical-to` against another run's lines, which must be the same text
  (Mojo and Python print a Float64 as its shortest round trip, so the same
  text is the same bits); the program's own checks (its passes against the
  first, and with `--mode=both` against one process) are in its exit status;
- with dista, gives the run a store directory of its own in /dev/shm and a
  spill directory under `--work`, and counts what is left in them afterwards;
- appends one row to RESULTS/runs.tsv, with the commit, the load average and
  the exact command, and keeps the output in RESULTS/logs/<id>.log, every
  process's peak in RESULTS/logs/<id>.procs.tsv and the samples in
  RESULTS/logs/<id>.series.tsv. RESULTS/meta.txt gets the machine and
  versions if it is missing.

Only processes this script started, and their descendants, are sampled or
killed, by pid. After the run it checks that none of them is left.
"""

import argparse
import datetime
import json
import os
import re
import shlex
import signal
import socket
import statistics
import subprocess
import sys
import time

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
import runlib  # noqa: E402

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
SHM = "/dev/shm"


def shm_used():
    """Bytes used in /dev/shm, or 0 without one."""
    try:
        s = os.statvfs(SHM)
    except OSError:
        return 0
    return (s.f_blocks - s.f_bfree) * s.f_frsize


def used_memory():
    """MemTotal - MemAvailable, in bytes (Linux), or 0."""
    try:
        with open("/proc/meminfo") as f:
            m = dict(line.split(":", 1) for line in f)
    except OSError:
        return 0
    kb = lambda k: int(m[k].split()[0]) * 1024  # noqa: E731
    return kb("MemTotal") - kb("MemAvailable")


class Sampler(runlib.Sampler):
    """runlib's, also sampling /dev/shm and the machine's used memory."""

    def __init__(self, root, t0, interval, dirs=()):
        super().__init__(root, t0, interval)
        self.shm0, self.used0 = shm_used(), used_memory()
        self.shm_peak = self.used_peak = 0
        self.dirs = dirs
        self.dir_peaks = [(0, 0) for _ in dirs]  # (files, bytes), each its largest

    def tick(self):
        self.shm_peak = max(self.shm_peak, shm_used() - self.shm0)
        self.used_peak = max(self.used_peak, used_memory() - self.used0)
        for i, d in enumerate(self.dirs):
            n, size = dir_files(d)
            files, most = self.dir_peaks[i]
            self.dir_peaks[i] = (max(files, n), max(most, size))


def store_dir(work):
    """The node store: a directory of the runs' own in /dev/shm, where
    dista's store would be, or under `work` without one."""
    if os.path.isdir(SHM):
        return os.path.join(SHM, "dista-shuffle-runs-store")
    return os.path.join(work, "store")


def dista_roles(procs, driver):
    """{pid: role} of a local-mode dista job: the driver forks the head
    first, then its workers, so of its children the first started is the
    head and the rest are workers."""
    roles = {driver: "driver"}
    kids = sorted((int(x["start"]), x["pid"]) for x in procs.values() if x["ppid"] == driver)
    for i, (_start, pid) in enumerate(kids):
        roles[pid] = "head" if i == 0 else "worker"
    return roles


def dir_files(d):
    """(files, bytes) under `d`."""
    n = size = 0
    for base, _dirs, files in os.walk(d):
        for f in files:
            n += 1
            try:
                size += os.path.getsize(os.path.join(base, f))
            except OSError:
                pass
    return n, size


# ---------------------------------------------------------------- the answer


def answer_lines(text):
    return [line for line in text.splitlines() if line.startswith(("ANSWER zone_hours", "TOP "))]


def close(a, b, tol=1e-9):
    return abs(a - b) <= tol * max(abs(a), abs(b), 1.0)


def compare(got, want):
    """The bench's check of answer lines `got` against `want`: '' if they
    agree, else what differs; and the largest relative difference of the
    floats."""
    if len(got) != len(want) or not got:
        return f"{len(got)} answer lines, wanted {len(want)}", 0.0
    worst = 0.0
    for g, w in zip(got, want):
        gs, ws = g.split(), w.split()
        if gs[0] == "ANSWER":
            ints, floats = (2, 3), (4, 5, 6)
        else:
            ints, floats = (1, 2, 3, 4, 5, 6), (7, 8)
        if any(gs[i] != ws[i] for i in ints):
            return f"differs: {g!r} vs {w!r}", worst
        for i in floats:
            a, b = float(gs[i]), float(ws[i])
            worst = max(worst, abs(a - b) / max(abs(a), abs(b), 1.0))
            if not close(a, b):
                return f"differs beyond 1e-9: {g!r} vs {w!r}", worst
    return "", worst


def check(text, a):
    """What the answer checks say, for the row."""
    got = answer_lines(text)
    out = []
    ok = True
    if a.reference:
        with open(a.reference) as f:
            want = answer_lines(f.read())
        bad, worst = compare(got, want)
        ok &= not bad
        out.append(f"one process: {bad or 'passed'}, largest difference {worst:.2g}")
    if a.identical_to:
        with open(a.identical_to) as f:
            want = answer_lines(f.read())
        same = got == want and bool(got)
        ok &= same
        out.append(f"{os.path.basename(a.identical_to)}: "
                   f"{'bit-identical' if same else 'NOT identical'}")
    if not out:
        return "none"
    return ("passed: " if ok else "FAILED: ") + "; ".join(out)


# ---------------------------------------------------------------- one run


def build_command(a, work):
    env = dict(os.environ)
    if a.system in ("flow", "hand"):
        env.update(runlib.pixi_env(ROOT, "data"))
        exe = f"shuffle-flow-{a.parts}" if a.system == "flow" else "shuffle"
        cmd = [os.path.abspath(a.exe) if a.exe else os.path.join(ROOT, "build", exe)]
        env["DISTA_WORKER_SLOTS"] = str(a.slots)
        env["DISTA_STORE_DIR"] = store_dir(work)
        env["DISTA_SPILL_DIR"] = os.path.join(work, "spill")
        if a.store_bytes:
            env["DISTA_STORE_BYTES"] = str(a.store_bytes)
        if a.timeline:
            env["TAXI_TIMELINE"] = a.timeline
    else:
        cmd = [a.ray_python, os.path.join(ROOT, "bench", "ray", "shuffle_ray.py")]
        env["PYTHONPATH"] = os.pathsep.join(
            [os.path.join(ROOT, "bench", "ray"), a.taxibench_python])
        env["RAY_TMPDIR"] = a.ray_tmp
        # One pyarrow thread per task, as the cloud bench runs Ray's workers
        # (bench/cloud/k8s/ray.yaml), and as a dista task reads.
        env["TAXI_THREADS"] = "1"
    env["SHUFFLE_REDUCERS"] = str(a.parts)
    env["SHUFFLE_WORKERS"] = str(a.workers)
    env["TAXI_PASSES"] = str(a.passes)
    env["TAXI_MODE"] = a.mode
    shown = ["SHUFFLE_REDUCERS", "SHUFFLE_WORKERS", "TAXI_PASSES", "TAXI_MODE",
             "DISTA_WORKER_SLOTS", "DISTA_STORE_BYTES", "TAXI_THREADS", "TAXI_METADATA",
             "TAXI_PREFIX", "TAXI_ROOT"]
    return cmd, env, [k for k in shown if env.get(k)]


def parse(text):
    r = {"passes": [int(float(m)) for _k, m in re.findall(r"^TIME zone_hours (\d+) ([\d.]+)", text, re.M)]}
    m = re.search(r"^TIME zone_hours_by_hand 1 ([\d.]+)", text, re.M)
    if m:
        r["by_hand_ms"] = int(float(m[1]))
    r["diffs"] = re.findall(r"^DIFF zone_hours against (.*)$", text, re.M)
    m = re.search(r"^STATS zone_hours (.*)$", text, re.M)
    if m:
        r["stats"] = m[1]
    return r


def main():
    p = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    p.add_argument("--system", choices=["flow", "hand", "ray"], required=True)
    p.add_argument("--parts", type=int, default=16, help="PARTS, the reducers")
    p.add_argument("--workers", type=int, default=4, help="SHUFFLE_WORKERS")
    p.add_argument("--slots", type=int, default=1, help="DISTA_WORKER_SLOTS")
    p.add_argument("--passes", type=int, default=3, help="TAXI_PASSES")
    p.add_argument("--mode", default="distributed", help="TAXI_MODE")
    p.add_argument("--store-bytes", type=int, default=0, help="DISTA_STORE_BYTES")
    p.add_argument("--timeline", default="", help="TAXI_TIMELINE (dista)")
    p.add_argument("--exe", default="", help="another build of the dista program")
    p.add_argument("--reference", default="", help="one process's answer, to check against")
    p.add_argument("--identical-to", default="", help="an answer this one must equal as text")
    p.add_argument("--save-answer", default="", help="write this run's answer lines here")
    p.add_argument("--ray-python", default="python")
    p.add_argument("--ray-tmp", default="/tmp/dista-shuffle-ray",
                   help="RAY_TMPDIR, removed after the run; short, since Ray's"
                   " socket paths must be under 108 bytes")
    p.add_argument("--taxibench-python", default=os.path.join(
        ROOT, "..", "taxibench.example", "python"))
    p.add_argument("--work", default=os.path.join(ROOT, "build", "shuffle-runs"))
    p.add_argument("--interval", type=float, default=0.1, help="seconds between samples")
    p.add_argument("--results", required=True)
    p.add_argument("--tag", default="", help="a note for the row")
    p.add_argument("--timeout", type=float, default=1800, help="seconds; 0 for none")
    a = p.parse_args()

    results = os.path.abspath(a.results)
    os.makedirs(os.path.join(results, "logs"), exist_ok=True)
    host = socket.gethostname().split(".")[0]
    meta = os.path.join(results, "meta.txt")
    if not os.path.exists(meta):
        with open(meta, "w") as f:
            f.write(f"host: {host}\nmachine: {runlib.machine()}\n")
            f.write(f"memory measured: {'PSS (smaps_rollup)' if runlib.LINUX else 'RSS (ps)'}\n")
            for v in runlib.pixi_versions(ROOT, (("data", ("mojo-compiler", "mojo")),)):
                f.write(v + "\n")
            ray = subprocess.run(
                [a.ray_python, "-c", "import ray, pyiceberg, pyarrow, numpy, sys; print("
                 "'ray: python', sys.version.split()[0], '/ ray', ray.__version__, '/ pyiceberg',"
                 " pyiceberg.__version__, '/ pyarrow', pyarrow.__version__, '/ numpy',"
                 " numpy.__version__)"],
                capture_output=True, text=True)
            f.write(ray.stdout or f"ray: {ray.stderr.strip()[-200:]}\n")

    work = os.path.abspath(a.work)
    os.makedirs(work, exist_ok=True)
    cmd, env, shown = build_command(a, work)
    for d in (store_dir(work), os.path.join(work, "spill")):
        os.makedirs(d, exist_ok=True)

    stamp = datetime.datetime.now().strftime("%Y%m%d-%H%M%S")
    conf = f"P{a.parts}-W{a.workers}x{a.slots}" + (f"-store{a.store_bytes}" if a.store_bytes else "")
    rid = f"{stamp}-{a.system}-{conf}"
    log_path = os.path.join(results, "logs", rid + ".log")
    load0 = os.getloadavg()
    t0 = time.monotonic()
    note = ""
    with open(log_path, "w") as log:
        log.write("$ " + " ".join(f"{k}={shlex.quote(env[k])}" for k in shown) + " "
                  + " ".join(shlex.quote(c) for c in cmd) + "\n")
        log.flush()
        proc = subprocess.Popen(cmd, cwd=ROOT, env=env, stdout=log, stderr=subprocess.STDOUT)
        dirs = (store_dir(work), os.path.join(work, "spill")) if a.system != "ray" else ()
        sampler = Sampler(proc.pid, t0, a.interval, dirs)
        sampler.start()
        while True:
            pid, status, usage = os.wait4(proc.pid, os.WNOHANG)
            if pid:
                break
            if a.timeout and time.monotonic() - t0 > a.timeout:
                note = f"timed out after {a.timeout} s"
                for pid in runlib.tree(runlib.proc_table(), proc.pid):
                    os.kill(pid, signal.SIGKILL)
            time.sleep(0.05)
        code = os.waitstatus_to_exitcode(status)
        wall = time.monotonic() - t0
        sampler.stop()
    load1 = os.getloadavg()
    with open(log_path) as f:
        text = f.read()
    r = parse(text)

    left = runlib.leftovers(sampler.procs)
    for _ in range(20):
        if not left:
            break
        time.sleep(0.5)
        left = runlib.leftovers(sampler.procs)
    for x in left:
        os.kill(x["pid"], signal.SIGKILL)

    store_left = dir_files(store_dir(work))
    spill_left = dir_files(os.path.join(work, "spill"))
    if a.system == "ray":
        subprocess.run(["rm", "-rf", a.ray_tmp])

    ck = check(text, a) if code == 0 else "none"
    if a.save_answer and code == 0:
        with open(a.save_answer, "w") as f:
            f.write("\n".join(answer_lines(text)) + "\n")

    roles = (dista_roles(sampler.procs, proc.pid) if a.system != "ray"
             else {proc.pid: "driver"})
    sampler.write_procs(os.path.join(results, "logs", rid + ".procs.tsv"), roles)
    workers = [x for x in sampler.procs.values() if roles.get(x["pid"]) == "worker"]
    sampler.write_series(os.path.join(results, "logs", rid + ".series.tsv"))
    cpu_sampled = sum(x["cpu"] for x in sampler.procs.values())
    cpu = max(cpu_sampled, usage.ru_utime + usage.ru_stime)
    passes = r["passes"]
    row = dict(
        id=rid, date=stamp, host=host, system=a.system, parts=a.parts, workers=a.workers,
        slots=a.slots, mode=a.mode, store_bytes=a.store_bytes or "", exit=code,
        pass_ms=" ".join(map(str, passes)),
        best_ms=min(passes) if passes else "",
        median_ms=int(statistics.median(passes)) if passes else "",
        by_hand_ms=r.get("by_hand_ms", ""),
        wall_s=f"{wall:.1f}", cpu_s=f"{cpu:.1f}",
        mem=("pss" if runlib.LINUX else "rss"), peak_mb=f"{sampler.peak_sum:.1f}",
        peak_at_s=f"{sampler.peak_at:.1f}",
        shm_peak_mb=f"{sampler.shm_peak / 1e6:.1f}",
        used_peak_mb=f"{sampler.used_peak / 1e6:.1f}",
        worker_peak_mb=f"{max((x['peak'] for x in workers), default=0):.1f}",
        workers_peak_sum_mb=f"{sum(x['peak'] for x in workers):.1f}",
        processes=len(sampler.procs), samples=sampler.samples,
        check=ck, diffs=" | ".join(r["diffs"]),
        store_peak=(f"{sampler.dir_peaks[0][0]} files {sampler.dir_peaks[0][1] / 1e6:.1f} MB"
                    if a.system != "ray" else ""),
        spill_peak=(f"{sampler.dir_peaks[1][0]} files {sampler.dir_peaks[1][1] / 1e6:.1f} MB"
                    if a.system != "ray" else ""),
        store_left=f"{store_left[0]} files {store_left[1]} B" if a.system != "ray" else "",
        spill_left=f"{spill_left[0]} files {spill_left[1]} B" if a.system != "ray" else "",
        leftover=len(left), note=note,
        load_before=" ".join(f"{x:.2f}" for x in load0),
        load_after=" ".join(f"{x:.2f}" for x in load1),
        commit=runlib.commit(ROOT, [
            "deploy", "bench/shuffle", "bench/ray/shuffle_ray.py", "bench/runlib.py",
            "src", "pixi.toml", "pixi.lock"]),
        tag=a.tag,
        command=" ".join(f"{k}={shlex.quote(env[k])}" for k in shown) + " "
        + " ".join(shlex.quote(c) for c in cmd),
        stats=r.get("stats", ""),
    )
    runlib.append_row(os.path.join(results, "runs.tsv"), row)
    print(json.dumps({k: row[k] for k in (
        "id", "exit", "pass_ms", "peak_mb", "shm_peak_mb", "used_peak_mb", "check",
        "worker_peak_mb", "store_peak", "spill_peak",
        "store_left", "spill_left", "leftover", "load_before")}), flush=True)
    sys.exit(0 if code == 0 and not ck.startswith("FAILED") else 1)


if __name__ == "__main__":
    main()
