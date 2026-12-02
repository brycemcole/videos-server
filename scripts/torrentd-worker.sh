#!/bin/sh
# Rolling-release torrentd worker: shares the VPN network namespace, so it requests its own NAT-PMP
# mapping while listening on that mapping's private port.
set -eu

CACHE_DIR=$1
SOCK=$2
GATEWAY=${NATPMP_GATEWAY:-10.2.0.1}
WORKER_ID=${TORRENT_WORKER_ID:-$SOCK}
# Distinct private port per release so concurrent workers get distinct public mappings.
PRIVATE=$(( $(printf '%s' "$WORKER_ID" | cksum | cut -d' ' -f1) % 50000 + 10000 ))

map_port() {
  port=$(natpmpc -g "$GATEWAY" -a "${PORT:-0}" "$PRIVATE" udp 60 2>/dev/null | sed -n 's/^Mapped public port \([0-9]*\) .*/\1/p')
  [ -n "$port" ] || return 1
  natpmpc -g "$GATEWAY" -a "$port" "$PRIVATE" tcp 60 >/dev/null 2>&1 || true
  printf '%s\n' "$port"
}

export TORRENT_LISTEN_PORT=$PRIVATE
PORT=$(map_port || true)
if [ -n "$PORT" ]; then
  echo "worker: forwarded port $PORT"
else
  echo "worker: no forwarded port initially; will retry"
fi

/usr/local/bin/torrentd "$CACHE_DIR" "$SOCK" &
DAEMON=$!
trap 'kill -TERM $DAEMON 2>/dev/null; wait $DAEMON 2>/dev/null || true; exit 0' TERM INT

while kill -0 "$DAEMON" 2>/dev/null; do
  sleep 30 & wait $! || true
  NEW=$(map_port || true)
  if [ -n "$NEW" ] && [ "$NEW" != "${PORT:-}" ]; then
    echo "worker: mapped public port $NEW to listen port $PRIVATE"
    PORT=$NEW
  fi
done
wait "$DAEMON"
