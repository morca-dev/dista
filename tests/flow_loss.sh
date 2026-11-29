#!/bin/bash
# A flow's worker holding finished results is killed: a head, four workers
# and tests/flow_loss_driver.mojo, as separate processes, once per case
# (FLOW_LOSS_CASE; the driver's docstring has the details). Each time the
# script kills a worker by its pid, chosen from the files the tasks write,
# then makes the file `go` that lets the flow go on.
#
# map: the last operator waits, so the batches of the one before pile up on
# the workers; the worker that made the most is killed. The flow reads the
# inputs it lost batches of again: exact, with at least one rerun.
# partition: the last input's partition task waits, so the barrier can't
# pass; the worker that made the most pieces (not the one waiting) is
# killed. The barrier finds the lost pieces and reads their inputs again:
# exact, with at least one rerun at the Partition.
# reduce: the first of one reducer at a time waits; the worker that made
# the most pieces is killed. The flow fails, naming the Reduce and the
# partition, and the head holds nothing after.
set -euo pipefail
mkdir -p build
scripts/mojo-build.sh -I src ${DEP_INC:--I src} tests/flow_loss_driver.mojo -o build/flow-loss-driver

pids=()
cleanup() { kill -9 "${pids[@]}" 2>/dev/null || true; }
trap cleanup EXIT

port_in() {
  for _ in $(seq 100); do
    p=$(sed -n "s/^$2 on port //p" "$1" | head -1)
    [ -n "$p" ] && { echo "$p"; return; }
    sleep 0.1
  done
  echo "no '$2' in $1" >&2; cat "$1" >&2; exit 1
}

# Lines in the files $dir/<name>-*.
lines() { cat "$dir/$1"-* 2>/dev/null | wc -l | tr -d ' '; }

# The pid whose $dir/<name>-<pid> has the most lines, leaving out pid $2.
most() {
  wc -l "$dir/$1"-* | grep -v ' total$' | grep -v "/$1-${2:-none}\$" \
    | sort -rn | head -1 | sed "s|.*/$1-||"
}

# Waits up to a minute for `cond` (a shell expression) to hold.
wait_for() {
  for _ in $(seq 600); do eval "$1" && return; sleep 0.1; done
  echo "FAIL: never $1"; cat "$log-driver.log"; tail -20 "$log-head.log"; exit 1
}

run_case() {
  local name=$1
  log=build/flow-loss-$name
  dir=$PWD/$log.d
  rm -rf "$dir" "$log"-*.log
  mkdir -p "$dir"
  export DISTA_WORKER_SLOTS=4 FLOW_LOSS_DIR=$dir FLOW_LOSS_CASE=$name
  DISTA_ROLE=head DISTA_PORT=0 ./build/flow-loss-driver > "$log-head.log" 2>&1 &
  local head=$!; pids+=($head)
  local port
  port=$(port_in "$log-head.log" "dista head listening")
  local workers=()
  for w in 1 2 3 4; do
    DISTA_ROLE=worker DISTA_HEAD=localhost:$port ./build/flow-loss-driver > "$log-worker$w.log" 2>&1 &
    workers+=($!); pids+=($!)
  done
  DISTA_HEAD=localhost:$port ./build/flow-loss-driver > "$log-driver.log" 2>&1 &
  local driver=$!; pids+=($driver)

  local victim what
  case $name in
    map)
      # The first operator's budget is 8 and the last's 2: once 10 batches
      # are made, the read has stopped, and 8 of them wait on their workers.
      wait_for '[ "$(lines made)" -ge 10 ]'
      sleep 0.5
      victim=$(most made)
      what="made $(wc -l < "$dir/made-$victim" | tr -d ' ') of $(lines made) batches"
      ;;
    partition)
      # Every input but the last has made its 4 pieces, and the last waits.
      wait_for 'ls "$dir"/blocking-* >/dev/null 2>&1 && [ "$(lines pieces)" -ge 28 ]'
      local blocker
      blocker=$(ls "$dir"/blocking-* | head -1 | sed 's|.*/blocking-||')
      victim=$(most pieces "$blocker")
      what="made $(wc -l < "$dir/pieces-$victim" | tr -d ' ') of $(lines pieces) pieces; $blocker waits"
      ;;
    reduce)
      wait_for 'ls "$dir"/reducing-* >/dev/null 2>&1'
      victim=$(most pieces)
      what="made $(wc -l < "$dir/pieces-$victim" | tr -d ' ') of $(lines pieces) pieces"
      ;;
  esac
  local found=0
  for w in "${workers[@]}"; do [ "$w" = "$victim" ] && found=1; done
  [ $found = 1 ] || { echo "FAIL: pid '$victim' isn't one of the workers started here"; exit 1; }
  echo "$name: killing worker $victim, which $what"
  kill -9 "$victim"
  # So the head has seen the worker go before anything moves on.
  sleep 0.5
  touch "$dir/go"

  local status=0
  wait "$driver" || status=$?
  if [ $status != 0 ] || ! grep -q '^PASS flow loss' "$log-driver.log"; then
    echo "FAIL: the $name driver (exit $status)"; cat "$log-driver.log"; tail -20 "$log-head.log"; exit 1
  fi
  grep '^error\|^stats\|^head' "$log-driver.log" || true
  grep '^PASS flow loss' "$log-driver.log"
  kill -9 "$head" "${workers[@]}" 2>/dev/null || true
  wait "$head" "${workers[@]}" 2>/dev/null || true
}

for c in ${FLOW_LOSS_CASES:-map partition reduce}; do
  run_case "$c"
done
