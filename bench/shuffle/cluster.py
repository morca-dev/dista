"""One measured run of the shuffle benchmark across machines (bench/shuffle/README.md,
"Results on Hetzner Cloud").

    python3 bench/shuffle/cluster.py --system=flow --parts=16 \\
        --hosts=10.88.1.1,10.88.1.2,10.88.1.3 --per-host=1 --head-ip=10.88.1.4 \\
        --results=bench/shuffle/results/X

Run on the head machine, which runs the head and the driver. Each machine in
`--hosts` is reached over ssh (`--ssh`, by its private address) and runs
`--per-host` dista workers of one slot each, or one Ray worker node with
`--per-host` CPUs. Every machine has the same layout: the dista programs and
their libraries in `--dist` (bin/, lib/, as deploy/Dockerfile.taxi stages
them), a Python with Ray at `--ray-python`, this repository's `bench/` at
the same path as here, and the table at the path its metadata names.

On each worker machine the workers run under `cluster.py host`, started over
ssh, which samples their memory (the sum of PSS over the processes it
started, the growth of `/dev/shm` and of the machine's used memory) every
`--interval` s, and stops them when ssh's stdin closes. On the head machine
the head (and Ray's head) and the driver are sampled the same way. Only
processes this script started, and their descendants, are sampled or killed.

The driver's answer is checked as run.py checks it (against `--reference`,
and with `--identical-to` as text), and one row goes to RESULTS/runs.tsv,
the driver's output to RESULTS/logs/<id>.log. With `--timeline` (dista), the
driver writes the run's task timeline, from which the row counts, for the
last pass, the pieces a reducer fetched from a worker on another machine.
"""

import argparse
import datetime
import json
import os
import shlex
import signal
import socket
import statistics
import subprocess
import sys
import threading
import time
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, ".."))
sys.path.insert(0, HERE)
import runlib  # noqa: E402
import run as one  # noqa: E402  (run.py: the answer checks and the output's parsing)

ROOT = os.path.abspath(os.path.join(HERE, "..", ".."))
DISTA_PORT = 6390
METRICS_PORT = 9464
RAY_PORT = 6379


# ------------------------------------------------- sampling on one machine


class TreeSampler(threading.Thread):
    """Samples the trees of `roots` every `interval` s: the largest sum of
    PSS, and the largest growth of /dev/shm and of used memory."""

    def __init__(self, roots, interval):
        super().__init__(daemon=True)
        self.roots, self.interval = list(roots), interval
        self.done = threading.Event()
        self.shm0, self.used0 = one.shm_used(), one.used_memory()
        self.peak = self.shm_peak = self.used_peak = 0.0
        self.seen = {}  # pid -> (start, name, ppid)

    def pids(self, table):
        out = []
        for r in self.roots:
            out += runlib.tree(table, r)
        return out

    def run(self):
        while not self.done.is_set():
            table = runlib.proc_table()
            pids = self.pids(table)
            for p in pids:
                self.seen[p] = (table[p][3], table[p][2], table[p][0])
            self.peak = max(self.peak, sum(runlib.mem_mb(pids).values()))
            self.shm_peak = max(self.shm_peak, (one.shm_used() - self.shm0) / 1e6)
            self.used_peak = max(self.used_peak, (one.used_memory() - self.used0) / 1e6)
            self.done.wait(self.interval)

    def stop(self):
        self.done.set()
        self.join()

    def alive(self):
        table = runlib.proc_table()
        return [p for p, (start, _n, _pp) in self.seen.items()
                if p in table and table[p][3] == start]


def stop_tree(sampler, procs, grace=15.0):
    """SIGTERM to the processes started, then SIGKILL to anything of their
    trees still alive after `grace` s; returns how many had to be killed."""
    for p in procs:
        if p.poll() is None:
            p.send_signal(signal.SIGTERM)
    t = time.monotonic()
    while time.monotonic() - t < grace and sampler.alive():
        time.sleep(0.2)
    left = sampler.alive()
    for pid in left:
        try:
            os.kill(pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
    for p in procs:
        p.wait()
    time.sleep(0.5)
    return len(left), len(sampler.alive())


def host_main(argv):
    """`cluster.py host --count N [--interval s] [--dirs a,b] -- CMD...`:
    starts CMD N times, prints READY, samples them until stdin closes, stops
    them, and prints one JSON line with the peaks."""
    p = argparse.ArgumentParser(prog="cluster.py host")
    p.add_argument("--count", type=int, default=1)
    p.add_argument("--interval", type=float, default=0.1)
    p.add_argument("--dirs", default="", help="directories to count afterwards, then remove")
    p.add_argument("--log", default="/root/shuffle-host.log")
    p.add_argument("cmd", nargs=argparse.REMAINDER)
    a = p.parse_args(argv)
    cmd = a.cmd[1:] if a.cmd and a.cmd[0] == "--" else a.cmd
    dirs = [d for d in a.dirs.split(",") if d]
    for d in dirs:
        os.makedirs(d, exist_ok=True)
    log = open(a.log, "w")
    procs = [subprocess.Popen(cmd, stdout=log, stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL)
             for _ in range(a.count)]
    s = TreeSampler([x.pid for x in procs], a.interval)
    s.start()
    print("READY", flush=True)
    sys.stdin.read()  # until the head side closes ssh's stdin
    s.stop()
    exited = [x.poll() for x in procs]
    killed, left = stop_tree(s, procs)
    counts = []
    for d in dirs:
        counts.append(one.dir_files(d))
        subprocess.run(["rm", "-rf", d])
    log.close()
    with open(a.log) as f:
        tail = f.read()[-2000:]
    print(json.dumps(dict(
        host=socket.gethostname(), pss_peak_mb=round(s.peak, 1),
        shm_peak_mb=round(s.shm_peak, 1), used_peak_mb=round(s.used_peak, 1),
        processes=len(s.seen), exited_early=sum(1 for e in exited if e is not None),
        killed=killed, leftover=left, dirs_left=counts, log_tail=tail)), flush=True)


# ------------------------------------------------- the head side


def lib_env(dist):
    return {"LD_LIBRARY_PATH": os.path.join(dist, "lib"), "CONDA_PREFIX": dist}


def env_words(env):
    return " ".join(f"{k}={shlex.quote(str(v))}" for k, v in env.items())


def dista_workers(url):
    try:
        text = urllib.request.urlopen(url, timeout=2).read().decode()
    except OSError:
        return -1
    for line in text.splitlines():
        if line.startswith("dista_workers "):
            return int(float(line.split()[1]))
    return -1


def ray_cpus(py, address):
    out = subprocess.run(
        [py, "-c", "import ray; ray.init(address=%r, logging_level='error');"
         " print(int(ray.cluster_resources().get('CPU', 0)))" % address],
        capture_output=True, text=True, env=dict(os.environ, RAY_AUTH_MODE="disabled"))
    try:
        return int(out.stdout.strip().splitlines()[-1])
    except (ValueError, IndexError):
        return -1


def cross_host(timeline, parts):
    """From a dista timeline: per pass, the pieces reducers read from a
    worker on another machine, of all pieces they read. A reducer reads one
    piece from every partition task (map task, by hand); a worker's machine
    is its address's host."""
    with open(timeline) as f:
        ev = json.load(f)
    names = {e["pid"]: e["args"]["name"].split()[-1].rsplit(":", 1)[0]
             for e in ev if e.get("ph") == "M" and e.get("name") == "process_name"
             and e["pid"] != 0}
    plans = sorted(e["ts"] for e in ev if e.get("ph") == "X" and e.get("name") == "plan")
    runs = [e for e in ev if e.get("ph") == "X" and e.get("tid") == 1]
    out = []
    starts = plans or [0.0]
    for i, p0 in enumerate(starts):
        p1 = starts[i + 1] if i + 1 < len(starts) else float("inf")
        mine = [e for e in runs if p0 <= e["ts"] < p1]
        makers = [names.get(e["pid"]) for e in mine
                  if "split_zones" in e["name"] or "map_zones" in e["name"]]
        readers = [names.get(e["pid"]) for e in mine
                   if "merge_zones" in e["name"] or "reduce_zones" in e["name"]]
        if not makers or not readers:
            continue
        total = len(makers) * len(readers)
        remote = sum(1 for r in readers for m in makers if m != r)
        out.append((i + 1, remote, total, len(set(makers) | set(readers))))
    return out


def main():
    if len(sys.argv) > 1 and sys.argv[1] == "host":
        return host_main(sys.argv[2:])
    p = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    p.add_argument("--system", choices=["flow", "hand", "ray"], required=True)
    p.add_argument("--parts", type=int, default=16)
    p.add_argument("--hosts", required=True, help="worker machines' private addresses, comma-separated")
    p.add_argument("--per-host", type=int, default=1, help="workers (Ray: CPUs) per machine")
    p.add_argument("--head-ip", required=True, help="this machine's private address")
    p.add_argument("--config", default="", help="a name for the configuration, for the row")
    p.add_argument("--passes", type=int, default=3)
    p.add_argument("--mode", default="distributed")
    p.add_argument("--dist", default="/opt/dista")
    p.add_argument("--ray-python", default="/opt/venv-ray/bin/python")
    p.add_argument("--taxibench-python", default=os.path.join(ROOT, "..", "taxibench.example", "python"))
    p.add_argument("--ssh", default="ssh -o BatchMode=yes")
    p.add_argument("--reference", default="")
    p.add_argument("--identical-to", default="")
    p.add_argument("--save-answer", default="")
    p.add_argument("--timeline", action="store_true", help="dista: write and count the timeline")
    p.add_argument("--interval", type=float, default=0.1)
    p.add_argument("--results", required=True)
    p.add_argument("--tag", default="")
    p.add_argument("--timeout", type=float, default=1800)
    a = p.parse_args()

    results = os.path.abspath(a.results)
    os.makedirs(os.path.join(results, "logs"), exist_ok=True)
    hosts = [h for h in a.hosts.split(",") if h]
    total = len(hosts) * a.per_host
    stamp = datetime.datetime.now().strftime("%Y%m%d-%H%M%S")
    rid = f"{stamp}-{a.system}-P{a.parts}-{len(hosts)}x{a.per_host}"
    log_path = os.path.join(results, "logs", rid + ".log")
    here = os.path.abspath(__file__)
    shown = {}
    if a.system == "ray":
        renv = {"RAY_AUTH_MODE": "disabled", "TAXI_THREADS": "1",
                "PYTHONPATH": os.pathsep.join([os.path.join(ROOT, "bench", "ray"),
                                               os.path.abspath(a.taxibench_python)])}
        ray_bin = os.path.join(os.path.dirname(a.ray_python), "ray")
        head_cmd = [ray_bin, "start", "--head", f"--port={RAY_PORT}", "--num-cpus=0", "--block",
                    "--disable-usage-stats", "--include-dashboard=false",
                    f"--node-ip-address={a.head_ip}"]
        head_env = dict(os.environ, **renv)
        worker = [ray_bin, "start", f"--address={a.head_ip}:{RAY_PORT}",
                  f"--num-cpus={a.per_host}", "--block", "--disable-usage-stats"]
        count, dirs = 1, ""
        wenv = dict(renv)
        drv = [a.ray_python, os.path.join(ROOT, "bench", "ray", "shuffle_ray.py")]
        denv = dict(os.environ, **renv, RAY_ADDRESS=f"{a.head_ip}:{RAY_PORT}")
        shown.update(RAY_ADDRESS=denv["RAY_ADDRESS"], TAXI_THREADS="1")
    else:
        exe = os.path.join(a.dist, "bin", f"shuffle-flow-{a.parts}" if a.system == "flow" else "shuffle")
        base = dict(lib_env(a.dist), DISTA_WORKER_SLOTS="1",
                    TAXI_METADATA=os.environ["TAXI_METADATA"])
        head_cmd = [exe]
        head_env = dict(os.environ, **base, DISTA_ROLE="head", DISTA_PORT=str(DISTA_PORT),
                        DISTA_METRICS_PORT=str(METRICS_PORT))
        store, spill = f"/dev/shm/dista-shuffle-{rid}", f"/root/dista-shuffle-spill-{rid}"
        wenv = dict(base, DISTA_ROLE="worker", DISTA_HEAD=f"{a.head_ip}:{DISTA_PORT}",
                    DISTA_STORE_DIR=store, DISTA_SPILL_DIR=spill)
        worker, count, dirs = [exe], a.per_host, f"{store},{spill}"
        drv = [exe]
        denv = dict(os.environ, **base, DISTA_HEAD=f"127.0.0.1:{DISTA_PORT}")
        if a.timeline:
            tl = os.path.join(results, "logs", rid + ".timeline.json")
            denv["TAXI_TIMELINE"] = tl
        shown.update(DISTA_HEAD=f"{a.head_ip}:{DISTA_PORT}", DISTA_WORKER_SLOTS="1")
    denv.update(SHUFFLE_REDUCERS=str(a.parts), SHUFFLE_WORKERS=str(total),
                TAXI_PASSES=str(a.passes), TAXI_MODE=a.mode)
    shown.update(SHUFFLE_REDUCERS=str(a.parts), TAXI_PASSES=str(a.passes), TAXI_MODE=a.mode,
                 TAXI_METADATA=os.environ.get("TAXI_METADATA", ""))

    log = open(log_path, "w")
    load0 = os.getloadavg()
    note = ""
    # The head first, sampled with the driver on this machine.
    hlog = open(os.path.join(results, "logs", rid + ".head.log"), "w")
    head = subprocess.Popen(head_cmd, env=head_env, stdout=hlog, stderr=subprocess.STDOUT,
                            stdin=subprocess.DEVNULL)
    mine = TreeSampler([head.pid], a.interval)
    mine.start()
    agents = []
    for h in hosts:
        remote = (f"{env_words(wenv)} python3 {shlex.quote(here)} host --count={count}"
                  f" --interval={a.interval} --dirs={shlex.quote(dirs)} -- "
                  + " ".join(shlex.quote(c) for c in worker))
        agents.append(subprocess.Popen(shlex.split(a.ssh) + [h, remote], stdin=subprocess.PIPE,
                                       stdout=subprocess.PIPE, text=True))
    for ag in agents:
        line = ag.stdout.readline()
        if line.strip() != "READY":
            note = f"a host agent said {line.strip()!r}"
    t_wait = time.monotonic()
    have = -1
    while time.monotonic() - t_wait < 120:
        have = (ray_cpus(a.ray_python, f"{a.head_ip}:{RAY_PORT}") if a.system == "ray"
                else dista_workers(f"http://127.0.0.1:{METRICS_PORT}/metrics"))
        if have == total:
            break
        time.sleep(0.5)
    joined_s = time.monotonic() - t_wait
    if have != total:
        note = (note + "; " if note else "") + f"only {have} of {total} workers joined"
    command = env_words(shown) + " " + " ".join(shlex.quote(c) for c in drv)
    log.write(f"$ {command}\n# hosts {','.join(hosts)}, {a.per_host} per host, joined after "
              f"{joined_s:.1f} s\n")
    log.flush()
    t0 = time.monotonic()
    code = None
    if have == total:
        drvp = subprocess.Popen(drv, env=denv, stdout=log, stderr=subprocess.STDOUT, cwd=ROOT)
        mine.roots.append(drvp.pid)
        try:
            code = drvp.wait(timeout=a.timeout or None)
        except subprocess.TimeoutExpired:
            note = (note + "; " if note else "") + f"timed out after {a.timeout} s"
            for pid in runlib.tree(runlib.proc_table(), drvp.pid):
                os.kill(pid, signal.SIGKILL)
            code = drvp.wait()
    wall = time.monotonic() - t0
    log.close()
    # Stop the workers, then the head.
    reports = []
    for ag in agents:
        ag.stdin.close()
    for h, ag in zip(hosts, agents):
        out = ag.stdout.read().strip().splitlines()
        ag.wait()
        try:
            reports.append(json.loads(out[-1]))
        except (ValueError, IndexError):
            reports.append(dict(host=h, error="no report"))
    mine.stop()
    killed, left = stop_tree(mine, [head])
    hlog.close()
    load1 = os.getloadavg()

    with open(log_path) as f:
        text = f.read()
    r = one.parse(text)
    ck = one.check(text, a) if code == 0 else "none"
    if a.save_answer and code == 0:
        with open(a.save_answer, "w") as f:
            f.write("\n".join(one.answer_lines(text)) + "\n")
    with open(os.path.join(results, "logs", rid + ".hosts.json"), "w") as f:
        json.dump(reports, f, indent=1)
    cross = ""
    if a.system != "ray" and a.timeline and code == 0 and os.path.exists(denv["TAXI_TIMELINE"]):
        c = cross_host(denv["TAXI_TIMELINE"], a.parts)
        cross = " ".join(f"pass{n}:{rem}/{tot}" for n, rem, tot, _w in c)
    passes = r["passes"]
    wk = [x for x in reports if "pss_peak_mb" in x]
    row = dict(
        id=rid, date=stamp, config=a.config, system=a.system, parts=a.parts,
        hosts=len(hosts), per_host=a.per_host, workers=total, mode=a.mode, exit=code,
        pass_ms=" ".join(map(str, passes)),
        best_ms=min(passes) if passes else "",
        median_ms=int(statistics.median(passes)) if passes else "",
        by_hand_ms=r.get("by_hand_ms", ""), wall_s=f"{wall:.1f}", joined_s=f"{joined_s:.1f}",
        check=ck, diffs=" | ".join(r["diffs"]), remote_pieces=cross,
        head_pss_peak_mb=f"{mine.peak:.1f}", head_shm_peak_mb=f"{mine.shm_peak:.1f}",
        host_pss_peak_mb=" ".join(str(x["pss_peak_mb"]) for x in wk),
        host_shm_peak_mb=" ".join(str(x["shm_peak_mb"]) for x in wk),
        host_used_peak_mb=" ".join(str(x["used_peak_mb"]) for x in wk),
        workers_exited_early=sum(x.get("exited_early", 0) for x in wk),
        dirs_left=" ".join(f"{n}f/{b}B" for x in wk for n, b in x.get("dirs_left", [])),
        leftover=left + sum(x.get("leftover", 0) for x in wk),
        note=note, load_before=" ".join(f"{x:.2f}" for x in load0),
        load_after=" ".join(f"{x:.2f}" for x in load1),
        commit=runlib.commit(ROOT, ["deploy", "bench/shuffle", "bench/ray/shuffle_ray.py",
                                    "bench/runlib.py", "src", "pixi.toml", "pixi.lock"]),
        tag=a.tag, command=command, stats=r.get("stats", ""),
    )
    runlib.append_row(os.path.join(results, "runs.tsv"), row)
    print(json.dumps({k: row[k] for k in (
        "id", "exit", "pass_ms", "check", "remote_pieces", "head_pss_peak_mb",
        "host_pss_peak_mb", "leftover", "note")}), flush=True)
    sys.exit(0 if code == 0 and not ck.startswith("FAILED") else 1)


if __name__ == "__main__":
    main()
