#!/bin/sh
# Builds the shuffle benchmark's dista programs in the data environment, at
# once (scripts/mojo-build.sh): build/shuffle, the shuffle written by hand,
# and the same group-by as a flow, whose partition count is fixed when it is
# built, as build/shuffle-flow-<n> for each n in SHUFFLE_PARTS (default
# "16 64"). See bench/shuffle/README.md.
#
# Usage: pixi run -e data build-shuffle
set -eu
mkdir -p build
pids=
scripts/mojo-build.sh -I src $DEP_INC -I deploy deploy/shuffle.mojo \
    -o build/shuffle &
pids="$pids $!"
for n in ${SHUFFLE_PARTS:-16 64}; do
    scripts/mojo-build.sh -I src $DEP_INC -I deploy -D SHUFFLE_PARTS="$n" \
        deploy/shuffle_flow.mojo -o "build/shuffle-flow-$n" &
    pids="$pids $!"
done
status=0
for p in $pids; do
    wait "$p" || status=1
done
exit "$status"
