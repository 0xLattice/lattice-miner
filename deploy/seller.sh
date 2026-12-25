#!/bin/sh
# Sells hosting on the Hearth market (https://hearthnet.io) beside the miner,
# with this machine's processor and a node of its own under $DATA_DIR/seller:
# the miner's node, the GPU and the Nexus rewards are as they would be without
# it. The seller's own miner makes the market's and the leased chains' blocks.
#
# Config (env):
#   SELL        the flags of `hearth sell` ("--max-chains 4 …"); unset or
#               empty sells nothing
#   SELLER_KEY  the seller's private key, 64 hex digits. An offer outlives the
#               machine it was made on, so a box that may be replaced must be
#               given one, for the next box to serve under. Unset, Hearth
#               makes one, which goes with $DATA_DIR. The host of a rented box
#               can read it: it should hold only what the seller earns.
set -u
[ -n "${SELL:-}" ] || exit 0
HEARTH="${HEARTH:-/usr/local/lib/node_modules/@hearthnet/hearth}"
export HOME="${DATA_DIR:-/data}/seller"
mkdir -p "$HOME"
cd "$HOME" || exit 1

# Every line marked, in the output it shares with the miner.
rm -f out; mkfifo out
sed -u 's/^/hearth: /' < out &
exec > out 2>&1
rm -f out

[ -z "${SELLER_KEY:-}" ] || node /usr/local/lib/seller-key.mjs "$HEARTH" || exit 1
unset SELLER_KEY

child="" stopping=""
trap 'stopping=1; [ -z "$child" ] || kill -TERM "$child" 2>/dev/null' TERM INT
while [ -z "$stopping" ]; do
    # Behind the miner whenever they want the same processor.
    # shellcheck disable=SC2086
    nice -n 5 node "$HEARTH/bin/hearth.mjs" sell --resume $SELL &
    child=$!
    status=0
    wait "$child" || status=$?
    [ -z "$stopping" ] || { wait "$child"; break; }
    # Closed, or a market this version cannot read: another start changes nothing.
    case "$status" in 0|78) echo "stopped selling (status $status)"; exit "$status" ;; esac
    echo "exited (status $status): starting again in 30 s"
    sleep 30 & child=$!
    wait "$child"
done
