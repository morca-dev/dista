#!/bin/sh
# The runs of the flow's gate (bench/shuffle/README.md, "Results"), one
# after another, each through run.py, which appends a row to RESULTS/runs.tsv.
#
#   RAY_PYTHON=../venv-ray/bin/python sh bench/shuffle/runs.sh RESULTS [part...]
#
# Parts (all of them by default):
#   ref       one process's answer (build/shuffle, TAXI_MODE=local), which
#             every other run is checked against
#   check     TAXI_MODE=both, one pass of each system at PARTS 16 and 64 on
#             8 workers: the programs' own checks against one process (the
#             flow's against the hand-written shuffle too); keeps the
#             hand-written answers, which the flow's must equal as text
#   speed     3 passes of each system, PARTS 16 and 64, on WORKERS workers
#             of one slot each (default "8 16"); SYSTEMS (default
#             "flow hand ray") and TAG name what runs and its rows' tag
#   timeline  the flow and the hand-written version again at PARTS 16 with
#             TAXI_TIMELINE, summarised by timeline.py into
#             RESULTS/timelines-TAG.tsv
#   checkflow the flow's part of `check` alone, with the hand-written
#             answers `check` kept
#   small     the flow at PARTS 16 on 8 workers with DISTA_STORE_BYTES at
#             SMALL_STORE (default 5000000, a quarter of a worker's share
#             of the pieces), so most pieces spill
#
# Before each run it waits, up to 3 minutes, for the 1-minute load average to
# fall below 1, so a run doesn't start in the last one's wake; the load is
# kept in the row either way. RAY_PYTHON is a Python with Ray, PyIceberg,
# pyarrow and NumPy at bench/ray/Dockerfile's versions; TAXI_METADATA (and
# TAXI_PREFIX, TAXI_ROOT) name the table.
set -u
results=$1
shift
parts=${*:-ref check speed timeline small}
py=${RAY_PYTHON:-python}
tag=${TAG:-speed}
ref=$results/answer-one-process.txt
tl=build/shuffle-runs/timelines
mkdir -p "$results" "$tl"

quiet() {
    i=0
    while [ $i -lt 180 ] && [ "$(awk '{print ($1 < 1.0)}' /proc/loadavg)" != 1 ]; do
        sleep 1
        i=$((i + 1))
    done
}
# FLOW_EXE: another build of the flow, build/shuffle-flow-<PARTS>-$FLOW_EXE.
flow_exe() { [ -n "${FLOW_EXE:-}" ] && [ "$1" = flow ] && echo "--exe=build/shuffle-flow-$2-$FLOW_EXE"; }
run() {
    quiet
    echo "== $(date +%T) load $(cut -d' ' -f1-3 /proc/loadavg): $*"
    "$py" bench/shuffle/run.py --results="$results" --ray-python="$py" "$@"
}
same() { [ "$1" = ray ] || echo "--identical-to=$results/answer-hand-$2.txt"; }

{ date; uptime; ps -eo pid,user,pcpu,etime,comm --sort=-pcpu | head -6; } >> "$results/uptime.txt"
for part in $parts; do
    case $part in
    ref)
        run --system=hand --mode=local --passes=1 --save-answer="$ref" --tag=one-process ;;
    check)
        for p in 16 64; do
            run --system=hand --parts=$p --workers=8 --mode=both --passes=1 \
                --reference="$ref" --save-answer="$results/answer-hand-$p.txt" --tag=check
            run --system=flow --parts=$p --workers=8 --mode=both --passes=1 \
                --reference="$ref" $(same flow $p) $(flow_exe flow $p) --tag="check-$tag"
            run --system=ray --parts=$p --workers=8 --mode=both --passes=1 \
                --reference="$ref" --tag=check
        done ;;
    checkflow)
        for p in 16 64; do
            run --system=flow --parts=$p --workers=8 --mode=both --passes=1 \
                --reference="$ref" $(same flow $p) $(flow_exe flow $p) --tag="check-$tag"
        done ;;
    speed)
        for w in ${WORKERS:-8 16}; do
            for p in 16 64; do
                for s in ${SYSTEMS:-flow hand ray}; do
                    run --system=$s --parts=$p --workers=$w --passes=3 \
                        --reference="$ref" $(same $s $p) $(flow_exe $s $p) --tag="$tag"
                done
            done
        done ;;
    timeline)
        for w in ${WORKERS:-8 16}; do
            for s in flow hand; do
                run --system=$s --parts=16 --workers=$w --passes=3 --reference="$ref" \
                    $(same $s 16) $(flow_exe $s 16) --timeline="$PWD/$tl/$tag-$s-W$w.json" --tag="timeline-$tag"
            done
        done
        "$py" bench/shuffle/timeline.py "$tl"/$tag-*.json > "$results/timelines-$tag.tsv" ;;
    small)
        run --system=flow --parts=16 --workers=8 --passes=3 --reference="$ref" $(same flow 16) \
            $(flow_exe flow 16) \
            --store-bytes="${SMALL_STORE:-5000000}" --tag="small-store-$tag" ;;
    esac
done
{ date; uptime; } >> "$results/uptime.txt"
