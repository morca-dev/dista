"""The tables of bench/shuffle/README.md's "Results", from a runs.tsv.

    python bench/shuffle/summarize.py bench/shuffle/results/2026-11-29-sai/runs.tsv

Per tag, workers, PARTS and system: the three passes, the best and the
median, in ms; the peak of the summed PSS and of /dev/shm, in MB; and the
check. Then the bars' ratios: the flow's median and peak against the
hand-written version's and Ray's at the same workers and PARTS.
"""

import csv
import sys


def main():
    with open(sys.argv[1]) as f:
        rows = list(csv.DictReader(f, delimiter="\t"))
    runs = [r for r in rows if r["pass_ms"] and r["mode"] == "distributed"]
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
