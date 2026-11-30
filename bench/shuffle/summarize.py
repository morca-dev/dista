"""The tables of bench/shuffle/README.md's "Results", from a runs.tsv.

    python bench/shuffle/summarize.py bench/shuffle/results/2026-11-29-sai/runs.tsv

A runs.tsv of cluster.py's (results/2026-11-29-hetzner) gets its own tables:
per configuration, PARTS and system the passes, the pieces read from another
machine and each machine's peaks, then the flow's ratios.

Per tag, workers, PARTS and system: the three passes, the best and the
median, in ms; the peak of the summed PSS and of /dev/shm, in MB; and the
check. Then the bars' ratios: the flow's median and peak against the
hand-written version's and Ray's at the same workers and PARTS.
"""

import csv
import sys


def remote(r):
    """(pieces read from another machine, pieces read), over every pass."""
    got = [x.split(":")[1].split("/") for x in r.get("remote_pieces", "").split()]
    return sum(int(a) for a, _ in got), sum(int(b) for _, b in got)


def cluster(rows):
    """The tables of a cluster.py runs.tsv (results/2026-11-29-hetzner)."""
    runs = [r for r in rows if r["pass_ms"] and r["mode"] == "distributed"]
    print("tag\tconfig\tmachines x workers\tparts\tsystem\tpasses_ms\tbest\tmedian"
          "\tremote pieces\thead pss\tworker machines pss\tworker machines shm\tcheck")
    for r in runs:
        rem, tot = remote(r)
        print("\t".join([r["tag"], r["config"], f"{r['hosts']}x{r['per_host']}", r["parts"], r["system"],
                         r["pass_ms"], r["best_ms"], r["median_ms"],
                         f"{rem}/{tot}" if tot else "", f"{float(r['head_pss_peak_mb']):.0f}",
                         r["host_pss_peak_mb"], r["host_shm_peak_mb"], r["check"][:70]]))
    print()
    by = {(r["tag"], r["config"], r["parts"], r["system"]): r for r in runs}
    print("tag\tconfig\tparts\tflow/hand median\tflow/hand best\tflow/ray median\tflow/ray best")
    for (t, c, p, s), r in by.items():
        if s != "flow":
            continue
        out = [t, c, p]
        for o in ("hand", "ray"):
            x = by.get((t, c, p, o))
            out += ([f"{int(r['median_ms']) / int(x['median_ms']):.2f}",
                     f"{int(r['best_ms']) / int(x['best_ms']):.2f}"] if x else ["", ""])
        print("\t".join(out))


def main():
    with open(sys.argv[1]) as f:
        rows = list(csv.DictReader(f, delimiter="\t"))
    if rows and "config" in rows[0]:
        return cluster(rows)
    runs =[r for r in rows if r["pass_ms"] and r["mode"] == "distributed"]
    print("tag\tworkers\tparts\tsystem\tpasses_ms\tbest\tmedian\tpeak_mb\tshm_mb"
          "\tworker_peak_mb\tload_before\tcheck")
    for r in runs:
        print("\t".join([r["tag"], r["workers"], r["parts"], r["system"], r["pass_ms"],
                         r["best_ms"], r["median_ms"], f"{float(r['peak_mb']):.0f}",
                         f"{float(r['shm_peak_mb']):.0f}",
                         f"{float(r.get('worker_peak_mb') or 0):.0f}",
                         r["load_before"].split()[0], r["check"][:60]]))
    print()
    by = {(r["tag"], r["workers"], r["parts"], r["system"]): r for r in runs}
    print("tag\tworkers\tparts\tflow/hand median\tflow/hand best\tflow/ray median"
          "\tflow/hand peak")
    for (tag, w, p, s), r in by.items():
        if s != "flow":
            continue
        hand, ray = by.get((tag, w, p, "hand")), by.get((tag, w, p, "ray"))
        if not ray:  # Ray ran once, before the change
            ray = next((x for k, x in by.items() if k[1:] == (w, p, "ray")), None)
        out = [tag, w, p]
        if hand:
            out += [f"{int(r['median_ms']) / int(hand['median_ms']):.3f}",
                    f"{int(r['best_ms']) / int(hand['best_ms']):.3f}"]
        else:
            out += ["", ""]
        out.append(f"{int(r['median_ms']) / int(ray['median_ms']):.3f}" if ray else "")
        out.append(f"{float(r['peak_mb']) / float(hand['peak_mb']):.3f}" if hand else "")
        print("\t".join(out))


if __name__ == "__main__":
    main()
