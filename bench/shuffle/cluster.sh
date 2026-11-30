#!/bin/sh
# The shuffle benchmark across machines (bench/shuffle/README.md, "Results on
# Hetzner Cloud"), one run after another through cluster.py, run on the head
# machine, which appends a row to RESULTS/runs.tsv for each.
#
#   HOSTS=10.88.1.1,10.88.1.2,10.88.1.3 HEAD_IP=10.88.1.4 \
#       sh bench/shuffle/cluster.sh RESULTS [part...]
#
# Parts (all of them by default):
#   ref    one process's answer (build/shuffle, TAXI_MODE=local) on this machine
#   check  TAXI_MODE=both, one pass of the hand-written shuffle and of the flow
#          at PARTS 16 and 64, one worker on each machine: the programs' own
#          checks, the flow's against the hand-written shuffle too; keeps the
#          hand-written answers, which every dista run's must equal as text
#   speed  3 passes of each system (SYSTEMS, default "flow hand ray") at PARTS
#          16 and 64 in each configuration of CONFIGS (default "A3 A4 B C"):
#            A3  3 workers on the first machine
#            A4  4 workers on the first machine
#            B   one worker on each machine
#            C   4 workers on each machine
#          TAG (default speed) names the rows of a repeat
#
# Before each run it waits, up to 3 minutes, for every machine's 1-minute load
# average to fall below 1. TAXI_METADATA names the table, which every machine
# holds at the path its metadata names.
set -u
results=$1
shift
parts=${*:-ref check speed}
: "${HOSTS:?worker machines, comma-separated}" "${HEAD_IP:?this machine}"
dist=${DIST:-/opt/dista}
ref=$results/answer-one-process.txt
mkdir -p "$results"
first=${HOSTS%%,*}
all="$(echo "$HOSTS" | tr , ' ')"

quiet() {
    i=0
    while [ $i -lt 90 ]; do
        busy=0
        [ "$(awk '{print ($1 < 1.0)}' /proc/loadavg)" = 1 ] || busy=1
        for h in $all; do
            [ "$(ssh -o BatchMode=yes "$h" "awk '{print (\$1 < 1.0)}' /proc/loadavg")" = 1 ] || busy=1
        done
        [ $busy = 0 ] && return
        sleep 2
        i=$((i + 1))
    done
}
run() {
    quiet
    echo "== $(date +%T): $*"
    python3 bench/shuffle/cluster.py --results="$results" --head-ip="$HEAD_IP" --dist="$dist" "$@"
}
same() { [ "$1" = ray ] || echo "--identical-to=$results/answer-hand-$2.txt"; }
timeline() { [ "$1" = ray ] || echo "--timeline"; }
config() {
    case $1 in
    A3) echo "--hosts=$first --per-host=3" ;;
    A4) echo "--hosts=$first --per-host=4" ;;
    B) echo "--hosts=$HOSTS --per-host=1" ;;
    C) echo "--hosts=$HOSTS --per-host=4" ;;
    esac
}

{ date; uptime; for h in $all; do ssh "$h" uptime; done; } >> "$results/uptime.txt"
for part in $parts; do
    case $part in
    ref)
        quiet
        LD_LIBRARY_PATH=$dist/lib CONDA_PREFIX=$dist TAXI_MODE=local "$dist/bin/shuffle" \
            > "$results/one-process.log" 2>&1
        grep -E '^(ANSWER zone_hours|TOP )' "$results/one-process.log" > "$ref" ;;
    check)
        for p in 16 64; do
            run --system=hand --parts=$p $(config B) --config=B --mode=both --passes=1 \
                --reference="$ref" --save-answer="$results/answer-hand-$p.txt" --tag=check
            run --system=flow --parts=$p $(config B) --config=B --mode=both --passes=1 \
                --reference="$ref" $(same flow $p) --tag=check
        done ;;
    speed)
        for c in ${CONFIGS:-A3 A4 B C}; do
            for p in 16 64; do
                for s in ${SYSTEMS:-flow hand ray}; do
                    run --system=$s --parts=$p $(config $c) --config=$c --passes=3 \
                        --reference="$ref" $(same $s $p) $(timeline $s) --tag="${TAG:-speed}"
                done
            done
        done ;;
    esac
done
{ date; uptime; for h in $all; do ssh "$h" uptime; done; } >> "$results/uptime.txt"
