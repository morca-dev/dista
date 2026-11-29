"""What the measured-run scripts share (bench/embed/run.py, bench/shuffle/run.py):
sampling a job's process tree, the machine and the commit, and runs.tsv.

- `Sampler` samples the memory of every process of a job's tree every
  `interval` seconds: on Linux PSS (`/proc/<pid>/smaps_rollup`), so pages
  shared between processes (Ray's object store, a dista node store) count
  once in the sum; on macOS RSS (`ps`), which counts shared pages once per
  process. It also keeps each process's largest CPU time (user + sys).
- `leftovers` says which sampled processes are still alive, by pid and start
  time, so only processes the script started, and their descendants, are
  ever killed.
- `append_row` adds a row to a runs.tsv, adding any new column to the rows
  already there.
"""

import os
import platform
import re
import subprocess
import sys
import threading
import time

LINUX = sys.platform.startswith("linux")
TICK = os.sysconf("SC_CLK_TCK") if LINUX else 100


def proc_table():
    """{pid: (ppid, cpu seconds, name, start)} of every process."""
    out = {}
    if LINUX:
        for d in os.listdir("/proc"):
            if not d.isdigit():
                continue
            try:
                with open(f"/proc/{d}/stat") as f:
                    s = f.read()
            except OSError:
                continue
            name = s[s.index("(") + 1 : s.rindex(")")]
            f = s[s.rindex(")") + 2 :].split()
            # After the name: state ppid ... utime(14) stime(15) ... starttime(22).
            out[int(d)] = (int(f[1]), (int(f[11]) + int(f[12])) / TICK, name, f[19])
        return out
    ps = subprocess.run(
        ["ps", "-A", "-o", "pid=,ppid=,time=,lstart=,comm="],
        capture_output=True,
        text=True,
    ).stdout
    for line in ps.splitlines():
        p = line.split(None, 8)
        if len(p) < 9:
            continue
        out[int(p[0])] = (int(p[1]), _ps_time(p[2]), p[8], " ".join(p[3:8]))
    return out


def _ps_time(t):
    """`ps`'s `time`, [dd-][hh:]mm:ss.ss, in seconds."""
    days = 0
    if "-" in t:
        d, t = t.split("-", 1)
        days = int(d)
    secs = 0.0
    for part in t.split(":"):
        secs = secs * 60 + float(part)
    return days * 86400 + secs


def tree(table, root):
    """`root` and its descendants in `table`."""
    kids = {}
    for pid, (ppid, *_rest) in table.items():
        kids.setdefault(ppid, []).append(pid)
    out, todo = [], [root]
    while todo:
        p = todo.pop()
        if p in table:
            out.append(p)
            todo.extend(kids.get(p, []))
    return out


def mem_mb(pids):
    """{pid: MB}: PSS on Linux, RSS on macOS."""
    out = {}
    if LINUX:
        for p in pids:
            try:
                with open(f"/proc/{p}/smaps_rollup") as f:
                    for line in f:
                        if line.startswith("Pss:"):
                            out[p] = int(line.split()[1]) * 1024 / 1e6
                            break
            except OSError:
                pass
        return out
    if not pids:
        return out
    ps = subprocess.run(
        ["ps", "-o", "pid=,rss=", "-p", ",".join(map(str, pids))],
        capture_output=True,
        text=True,
    ).stdout
    for line in ps.splitlines():
        p = line.split()
        if len(p) == 2:
            out[int(p[0])] = int(p[1]) * 1024 / 1e6
    return out


class Sampler(threading.Thread):
    """Samples the job's process tree every `interval` s until `stop`.
    `tick`, called after each sample, is for a subclass's own polling."""

    def __init__(self, root, t0, interval=1.0):
        super().__init__(daemon=True)
        self.root, self.t0, self.interval = root, t0, interval
        self.done = threading.Event()
        self.peak_sum = 0.0
        self.peak_at = 0.0
        self.samples = 0
        self.procs = {}  # pid -> dict(name, start, first, last, peak, cpu, ...)
        self.series = []  # (t, sum MB, processes)

    def run(self):
        while not self.done.is_set():
            self.sample()
            self.tick()
            self.done.wait(self.interval)

    def tick(self):
        pass

    def sample(self):
        table = proc_table()
        pids = tree(table, self.root)
        mem = mem_mb(pids)
        t = time.monotonic() - self.t0
        total = 0.0
        for p in pids:
            ppid, cpu, name, start = table[p]
            m = mem.get(p)
            r = self.procs.get(p)
            if r is None or r["start"] != start:
                r = self.procs[p] = dict(
                    pid=p, ppid=ppid, name=name, start=start, first=None,
                    first_t=None, last=0.0, last_t=t, peak=0.0, cpu=0.0,
                )
            r["name"] = name
            r["cpu"] = max(r["cpu"], cpu)
            if m is not None:
                total += m
                if r["first"] is None:
                    r["first"], r["first_t"] = m, t
                r["last"], r["last_t"] = m, t
                r["peak"] = max(r["peak"], m)
        self.samples += 1
        self.series.append((round(t, 2), round(total, 1), len(pids)))
        if total > self.peak_sum:
            self.peak_sum, self.peak_at = total, t

    def stop(self):
        self.done.set()
        self.join()

    def write_procs(self, path, roles):
        """Every process's CPU and peak, first and last memory, one per row."""
        with open(path, "w") as f:
            f.write("pid\tppid\tname\trole\tcpu_s\tpeak_mb\tfirst_mb\tfirst_t\tlast_mb\tlast_t\n")
            for x in sorted(self.procs.values(), key=lambda x: x["pid"]):
                f.write(f"{x['pid']}\t{x['ppid']}\t{x['name']}\t{roles.get(x['pid'], '')}"
                        f"\t{x['cpu']:.1f}\t{x['peak']:.1f}\t{x['first'] or 0:.1f}"
                        f"\t{x['first_t'] or 0:.0f}\t{x['last']:.1f}\t{x['last_t']:.0f}\n")

    def write_series(self, path):
        with open(path, "w") as f:
            f.write("t_s\tsum_mb\tprocesses\n")
            for t, m, n in self.series:
                f.write(f"{t}\t{m}\t{n}\n")


def leftovers(procs):
    """The sampled processes still alive (the same pid and start)."""
    table = proc_table()
    return [
        r for r in procs.values()
        if r["pid"] in table and table[r["pid"]][3] == r["start"]
    ]


def pixi_env(root, name, _envs={}):
    """The environment `pixi run -e name` gives a command, run in `root`."""
    if name not in _envs:
        raw = subprocess.run(
            ["pixi", "run", "-e", name, "--", "env", "-0"],
            cwd=root, capture_output=True, check=True,
        ).stdout.decode()
        env = {}
        for item in raw.split("\0"):
            if "=" in item:
                k, v = item.split("=", 1)
                env[k] = v
        _envs[name] = env
    return dict(_envs[name])


def pixi_versions(root, wanted):
    """`env: package version build` for each (env, names) in `wanted`."""
    out = []
    for env, names in wanted:
        listing = subprocess.run(
            ["pixi", "list", "-e", env], cwd=root, capture_output=True, text=True
        ).stdout
        for line in listing.splitlines():
            p = line.split()
            if p and p[0] in names:
                out.append(f"{env}: {p[0]} {p[1]} {p[2] if len(p) > 2 else ''}".strip())
    return out


def machine():
    if LINUX:
        cpu = subprocess.run(["lscpu"], capture_output=True, text=True).stdout
        model = re.search(r"Model name:\s*(.*)", cpu).group(1)
        mem = os.sysconf("SC_PAGE_SIZE") * os.sysconf("SC_PHYS_PAGES") / 2**30
    else:
        model = subprocess.run(
            ["sysctl", "-n", "machdep.cpu.brand_string"], capture_output=True, text=True
        ).stdout.strip()
        mem = int(subprocess.run(
            ["sysctl", "-n", "hw.memsize"], capture_output=True, text=True
        ).stdout) / 2**30
    return f"{model}, {os.cpu_count()} logical CPUs, {mem:.0f} GiB, {platform.platform()}"


def commit(root, paths):
    """HEAD, with `+dirty` if any tracked file in `paths` has changes
    (untracked files, such as a results folder being written, don't count)."""
    head = subprocess.run(
        ["git", "rev-parse", "HEAD"], cwd=root, capture_output=True, text=True
    ).stdout.strip()
    dirty = subprocess.run(
        ["git", "status", "--porcelain", "--untracked-files=no", "--", *paths],
        cwd=root, capture_output=True, text=True,
    ).stdout.strip()
    return head + ("+dirty" if dirty else "")


def append_row(tsv, row):
    """Appends `row` (a dict) to the runs.tsv `tsv`; a column added since
    the file was started is added to every row, empty where it wasn't kept."""
    rows, cols = [], list(row)
    if os.path.exists(tsv):
        with open(tsv) as f:
            lines = f.read().splitlines()
        head = lines[0].split("\t")
        rows = [dict(zip(head, line.split("\t"))) for line in lines[1:]]
        cols = head + [c for c in row if c not in head]
    rows.append({k: str(v).replace("\t", " ") for k, v in row.items()})
    with open(tsv + ".tmp", "w") as f:
        f.write("\t".join(cols) + "\n")
        for x in rows:
            f.write("\t".join(x.get(c, "") for c in cols) + "\n")
    os.replace(tsv + ".tmp", tsv)
