#!/usr/bin/env bash
# The image's seller, without a GPU: deploy/test-seller.sh <image>. Its node
# has no peers, so nothing here reaches the live market; the tunnel is a real
# one, and Hearth downloads its tools.
set -uo pipefail
image=$1 key=$(printf 'ab%.0s' {1..32}) failed=0
ok() { if eval "$2"; then echo "ok    $1"; else echo "FAIL  $1   [$2]"; failed=1; fi; }
until_() { local n=$1; shift; for ((i = 0; i < n; i++)); do eval "$*" && return 0; sleep 1; done; return 1; }
trap 'docker logs seller 2>&1 | tail -60; docker rm -f seller >/dev/null 2>&1' EXIT
start() {   # $1: volume, the rest: more docker flags
  local volume=$1; shift
  docker rm -f seller >/dev/null 2>&1
  docker run --rm -v "$volume:/data" --entrypoint sh "$image" -c '
    r=/data/seller/.hearth/node; [ -e $r/lattice.json ] && exit; mkdir -p $r && lattice init --root $r >/dev/null &&
    jq ".peers = [] | .webSocket = 0" $r/lattice.json > /tmp/c && cp /tmp/c $r/lattice.json'
  docker run -d --init --name seller -v "$volume:/data" -e SELL="--max-chains 4 --throughput 5000 --storage 100000" "$@" --entrypoint seller "$image" >/dev/null
}
log() { docker logs seller 2>&1; }
url() { log | sed -n 's/^hearth: the node announces \(https[^,]*\),.*/\1/p' | tail -1; }
serving() { [ -n "$(url)" ] && [ "$(url)" != "$1" ] && curl -sf -m 5 "$(url)/api/chain/info?chainPath=Nexus" | grep -q genesisHash; }
address() { log | sed -n 's/^hearth: address //p' | tail -1; }

ok "sells nothing unless told" '[ -z "$(docker run --rm --entrypoint seller "$image" 2>&1)" ]'

start one -e SELLER_KEY="$key"
ok "serves at its announced address" 'until_ 240 "serving none"'; first=$(url) who=$(address); echo "$who at $first"
ok "gets to selling" 'until_ 60 "log | grep -q \"selling hosting on Nexus/hearth\""'
ok "with the terms it was given" 'log | grep -q "up to 5000 bytes a second of blocks and 100000 bytes.*renewals only once it hosts 4"'
ok "never shows its key" '! log | grep -q "$key"'

docker exec seller pkill -9 -x cloudflared
ok "serves again at a new address after its tunnel dies" 'until_ 240 "serving $first"'

t=$SECONDS; docker stop -t 60 seller >/dev/null
ok "stops when asked ($((SECONDS - t)) s)" '[ $((SECONDS - t)) -lt 50 ]'

start one -e SELLER_KEY="$(printf 'cd%.0s' {1..32})"
ok "refuses another key over the one it has" 'until_ 30 "log | grep -q \"holds another key\"" && [ "$(docker wait seller)" = 1 ]'

start two -e SELLER_KEY="$key"
ok "is the same seller on another machine" 'until_ 120 "[ \"\$(address)\" = $who ]"'
ok "and blocks pay the same sponsor" 'until_ 120 "docker exec seller true && [ \"\$(docker exec seller jq -r .address /data/seller/.hearth/node/hearth/sponsor.json)\" = \"\$(docker run --rm -v one:/data --entrypoint jq $image -r .address /data/seller/.hearth/node/hearth/sponsor.json)\" ]"'
[ $failed = 0 ] && trap 'docker rm -f seller >/dev/null 2>&1' EXIT && echo "== PASS"
exit $failed
