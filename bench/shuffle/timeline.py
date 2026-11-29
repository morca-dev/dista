"""Summarises a dista timeline (`TAXI_TIMELINE`, Chrome's trace format) of
the shuffle benchmark, pass by pass: per kind of task (the flow's streams,
partition tasks and reducers; the hand-written map tasks and reducers), how
many ran, their slot time, the span from the first start to the last end,
and how many ran at once (most, and on average over that span).

    python bench/shuffle/timeline.py TRACE.json [...]

A pass starts at a driver `plan` span; the waits for inputs (track 2) are
left out, so slot time is time running.
"""

import json
import sys


def kind(name):
    for k in ("scan_groups", "split_zones", "merge_zones", "map_zones", "reduce_zones"):
        if k in name:
            return k
    return None


def at_once(spans):
    """(most, time-weighted mean) of spans running at once, over their span."""
    edges = sorted([(s, 1) for s, _ in spans] + [(e, -1) for _, e in spans])
    most = n = 0
    area = 0.0
    last = edges[0][0]
    for t, d in edges:
        area += n * (t - last)
        n += d
        most = max(most, n)
        last = t
    total = edges[-1][0] - edges[0][0]
    return most, area / total if total else 0.0


def summarise(path):
    with open(path) as f:
        d = json.load(f)
    ev = d["traceEvents"] if isinstance(d, dict) else d
    plans = sorted(e["ts"] for e in ev if e.get("ph") == "X" and e.get("name") == "plan")
    runs = [e for e in ev if e.get("ph") == "X" and e.get("tid") == 1 and kind(e["name"])]
    out = []
    starts = plans or [0.0]
    for i, p0 in enumerate(starts):
        p1 = starts[i + 1] if i + 1 < len(starts) else float("inf")
        mine = [e for e in runs if p0 <= e["ts"] < p1]
        for k in ("scan_groups", "map_zones", "split_zones", "merge_zones", "reduce_zones"):
            spans = [(e["ts"], e["ts"] + e["dur"]) for e in mine if kind(e["name"]) == k]
            if not spans:
                continue
            most, mean = at_once(spans)
            first, last = min(s for s, _ in spans), max(e for _, e in spans)
            busy = sum(e - s for s, e in spans)
            out.append(dict(
                trace=path.rsplit("/", 1)[-1], pass_=i + 1, kind=k, tasks=len(spans),
                slot_s=round(busy / 1e6, 3), mean_ms=round(busy / len(spans) / 1e3, 1),
                from_ms=round((first - p0) / 1e3), to_ms=round((last - p0) / 1e3),
                most=most, mean_at_once=round(mean, 2)))
    return out


def main():
    cols = ["trace", "pass_", "kind", "tasks", "slot_s", "mean_ms", "from_ms", "to_ms",
            "most", "mean_at_once"]
    print("\t".join(c.rstrip("_") for c in cols))
    for path in sys.argv[1:]:
        for r in summarise(path):
            print("\t".join(str(r[c]) for c in cols))


if __name__ == "__main__":
    main()
