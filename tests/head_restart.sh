#!/bin/bash
# Phase 3's head-restart gate: a head, four workers and a driver as separate
# processes; the head is killed partway through the driver's work and started
# again on the same port. Workers rejoin with their results, the driver
# resumes, and its answers must be exact. That includes an actor's: every
# process shares a checkpoint directory, and the new head restores the actor
# from its newest checkpoint. A stream unfinished at the restart fails with
# "stream interrupted: the head restarted", after the items it had answered.
# Two more workers are in group gpu, with a gpu task and a gpu actor: the
# workers rejoin in their group, the driver sends its groups frame again,
# and both stay on them, the actor restored from its checkpoint too. A flow
# is running too, its streams open: they are interrupted, the flow reads
# their inputs again, and its results must be exact. A flow with a Partition
# runs on two workers of group shuffle, the driver inside its `next` and its
# barrier not passed when the head dies: its partitions must be exact.
set -euo pipefail
mkdir -p build
export DISTA_CHECKPOINT_URI=$PWD/build/restart-checkpoints
rm -rf "$DISTA_CHECKPOINT_URI"
# The driver waits for this file before collecting any answer (see
# tests/restart_driver.mojo), so the head always dies mid-run.
export RESTART_GATE=$PWD/build/restart-gate
rm -f "$RESTART_GATE"
scripts/mojo-build.sh -I src ${DEP_INC:--I src} tests/restart_driver.mojo -o build/restart-driver

pids=()
cleanup() { kill "${pids[@]}" 2>/dev/null || true; }
trap cleanup EXIT

start_head() {
  DISTA_ROLE=head DISTA_PORT=$1 ./build/restart-driver >> build/restart-head.log 2>&1 &
  head=$!
  pids+=($head)
}
: > build/restart-head.log
start_head 0
port=""
for _ in $(seq 100); do
  port=$(sed -n 's/^dista head listening on port //p' build/restart-head.log | head -1)
  [ -n "$port" ] && break
  sleep 0.1
done
[ -n "$port" ] || { echo "head never started"; cat build/restart-head.log; exit 1; }

for _ in 1 2 3 4; do
  DISTA_ROLE=worker DISTA_HEAD=localhost:$port ./build/restart-driver >> build/restart-workers.log 2>&1 &
  pids+=($!)
done
for _ in 1 2; do
  DISTA_GROUP=gpu DISTA_ROLE=worker DISTA_HEAD=localhost:$port ./build/restart-driver >> build/restart-workers.log 2>&1 &
  pids+=($!)
done
for _ in 1 2; do
  DISTA_GROUP=shuffle DISTA_ROLE=worker DISTA_HEAD=localhost:$port ./build/restart-driver >> build/restart-workers.log 2>&1 &
  pids+=($!)
done

DISTA_HEAD=localhost:$port ./build/restart-driver > build/restart-driver.log 2>&1 &
driver=$!
pids+=($driver)
# Once both actors have a checkpoint, so the new head has them to restore
# from.
checkpointed() {
  local n=0 d
  for d in "$DISTA_CHECKPOINT_URI"/*/; do
    [ -n "$(ls -A "$d" 2>/dev/null)" ] && n=$((n + 1))
  done
  [ $n -ge 2 ]
}
for _ in $(seq 300); do
  checkpointed && break
  sleep 0.1
done
checkpointed || { echo "FAIL: the actors never wrote a checkpoint each"; exit 1; }
kill -9 "$head"
sleep 0.5
start_head "$port"
touch "$RESTART_GATE"

status=0
wait "$driver" || status=$?
out=$(grep '^lengths' build/restart-driver.log || true)
echo "driver: $out"
# 400 blobs of 100,000 + i bytes; squares of 0..399.
want="lengths $((400 * 100000 + 399 * 400 / 2)) squares $((399 * 400 * 799 / 6)) counter 300 gpu squares $((99 * 100 * 199 / 6)) gpu counter 200"
if [ $status != 0 ] || [ "$out" != "$want" ]; then
  echo "FAIL: wanted '$want' (driver exit $status)"
  cat build/restart-driver.log; tail -20 build/restart-head.log build/restart-workers.log
  exit 1
fi
grep -q "^stream: [0-9]* items, then stream interrupted: the head restarted$" build/restart-driver.log \
  || { echo "FAIL: the unfinished stream: $(grep '^stream' build/restart-driver.log)"; exit 1; }
grep "^stream" build/restart-driver.log
grep -q "^flow: 240 results exact, [1-9][0-9]* inputs read again$" build/restart-driver.log \
  || { echo "FAIL: the flow: $(grep '^flow' build/restart-driver.log)"; exit 1; }
grep "^flow" build/restart-driver.log
grep -q "^group-by: 12000 keys counted exactly, [0-9]* inputs read again, 1 head restarts in it;" build/restart-driver.log \
  || { echo "FAIL: the group-by: $(grep '^group-by' build/restart-driver.log)"; exit 1; }
grep "^group-by" build/restart-driver.log
grep -q "resuming" build/restart-driver.log || { echo "FAIL: the driver never lost its head"; exit 1; }
grep "restoring actor" build/restart-head.log || { echo "FAIL: the actor wasn't restored from a checkpoint"; exit 1; }
[ "$(grep -c "restoring actor" build/restart-head.log)" -ge 2 ] || { echo "FAIL: both actors weren't restored from a checkpoint"; exit 1; }
echo "PASS head restart: killed mid-run, workers rejoined in their groups, the driver resumed, answers and both actors' counts exact, the stream interrupted, the flows exact"
