"""Per kind of task, the slot time running and the time waiting for inputs,
per pass, from the dista timelines of a cluster.py results folder
(bench/shuffle/README.md, "Results on Hetzner Cloud").

    python bench/shuffle/waits.py bench/shuffle/results/2026-11-29-hetzner

A task's wait is its span on the timeline's second track: from its arrival
at the worker to its start, which is mostly fetching its inputs. Both are
summed over the run's tasks and divided by its passes, in ms.
"""

import collections
import csv
import glob
import json
import os
import sys

KINDS = ("scan_groups", "split_zones", "merge_zones", "map_zones", "reduce_zones")


def main():
    results = sys.argv[1]
    with open(os.path.join(results, "runs.tsv")) as f:
        rows = {r["id"]: r for r in csv.DictReader(f, delimiter="\t")}
    print("tag\tconfig\tparts\tsystem\tkind\trunning_ms\twaiting_ms")
    for path in sorted(glob.glob(os.path.join(results, "logs", "*.timeline.json"))):
        r = rows.get(os.path.basename(path).replace(".timeline.json", ""))
        if not r or r["mode"] != "distributed":
            continue
        with open(path) as f:
            ev = json.load(f)
        passes = sum(1 for e in ev if e.get("ph") == "X" and e.get("name") == "plan") or 1
        kind, running, waiting = {}, collections.Counter(), collections.Counter()
        for e in ev:
            if e.get("ph") == "X" and e.get("tid") == 1:
                for k in KINDS:
                    if k in e["name"]:
                        kind[(e["pid"], e["args"]["object"])] = k
                        running[k] += e["dur"] / 1e3
        for e in ev:
            if e.get("ph") == "X" and e.get("tid") == 2:
                k = kind.get((e["pid"], e["args"]["object"]))
                if k:
                    waiting[k] += e["dur"] / 1e3
        for k in KINDS:
            if running[k]:
                print("\t".join([r["tag"], r["config"], r["parts"], r["system"], k,
                                 f"{running[k] / passes:.0f}", f"{waiting[k] / passes:.0f}"]))


if __name__ == "__main__":
    main()
