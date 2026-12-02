#!/bin/sh
# Isolated Proton WireGuard killswitch container running ONLY torrentd.
set -eu

CONF=/config/wg.conf
SOCK=/run/videos/torrentd.sock
CACHE_DIR=${CACHE_DIR:-/home/bryce/stremio-cache}
GW=$(ip route show default | awk '{print $3; exit}')

apply_wg() {
  ADDR=$(sed -n 's/^Address *= *//p' "$CONF" | tr ',' '\n' | tr -d ' ' | grep -m1 '\.')
  ENDPOINT=$(sed -n 's/^Endpoint *= *\([0-9.]*\):\([0-9]*\)/\1 \2/p' "$CONF")
  EP_IP=${ENDPOINT% *}
  EP_PORT=${ENDPOINT#* }

  ip link show wg0 >/dev/null 2>&1 || ip link add wg0 type wireguard 2>/dev/null || WG_PROCESS_FOREGROUND=0 wireguard-go wg0
  # The stripped config holds the private key: owner-only file, removed whether or not setconf succeeds.
  WG_TMP=$(umask 077; mktemp /tmp/wg.XXXXXX)
  grep -vE '^(Address|DNS|ListenPort|FwMark|MTU) *=' "$CONF" > "$WG_TMP" || true
  if ! wg setconf wg0 "$WG_TMP"; then rm -f "$WG_TMP"; return 1; fi
  rm -f "$WG_TMP"
  ip addr replace "$ADDR" dev wg0
  ip link set wg0 mtu 1420 up
  ip route replace "$EP_IP/32" via "$GW" dev eth0
  ip route replace default dev wg0

  nft -f - <<NFT
flush ruleset
table inet killswitch {
  chain output {
    type filter hook output priority 0; policy drop;
    oifname "lo" accept
    oifname "wg0" accept
    oifname "eth0" ip daddr $EP_IP udp dport $EP_PORT accept
    oifname "eth0" ct state established,related accept
  }
  chain input {
    type filter hook input priority 0; policy drop;
    iifname "lo" accept
    iifname "wg0" accept
    iifname "eth0" ip saddr $EP_IP udp sport $EP_PORT accept
    iifname "eth0" ct state established,related accept
  }
}
NFT
  printf 'nameserver 10.2.0.1\nnameserver 1.1.1.1\noptions timeout:2 attempts:2\n' > /etc/resolv.conf
  echo "vpn: configured wg0 -> $EP_IP:$EP_PORT (kernel=$(ip -d link show wg0 | grep -c wireguard || true))"
}

pmp() { natpmpc -g 10.2.0.1 -a 1 0 udp 60 2>/dev/null | sed -n 's/^Mapped public port \([0-9]*\) .*/\1/p'; }

apply_wg
CONF_HASH=$(sha256sum "$CONF" | awk '{print $1}')

FWD=$(pmp || true)
if [ -n "$FWD" ]; then
  natpmpc -g 10.2.0.1 -a "$FWD" "$FWD" tcp 60 >/dev/null 2>&1 || true
  export TORRENT_LISTEN_PORT=$FWD
  echo "vpn: forwarded port $FWD"
else
  echo "vpn: no forwarded port initially; will retry"
fi

mkdir -p /run/videos
chown 1000:1000 /run/videos 2>/dev/null || true
chmod 0700 /run/videos 2>/dev/null || true
su-exec 1000:1000 /usr/local/bin/torrentd "$CACHE_DIR" "$SOCK" &
DAEMON=$!
trap 'kill -TERM $DAEMON 2>/dev/null; wait $DAEMON 2>/dev/null || true; exit 0' TERM INT

fails=0
while kill -0 "$DAEMON" 2>/dev/null; do
  sleep 45 & wait $! || true
  NEW_HASH=$(sha256sum "$CONF" 2>/dev/null | awk '{print $1}' || true)
  if [ -n "$NEW_HASH" ] && [ "$NEW_HASH" != "$CONF_HASH" ]; then
    echo "vpn: wg.conf changed; hot-reloading tunnel in place"
    apply_wg && CONF_HASH="$NEW_HASH"
  fi
  NEW=$(pmp || true)
  if [ -n "$NEW" ]; then
    natpmpc -g 10.2.0.1 -a "$NEW" "$NEW" tcp 60 >/dev/null 2>&1 || true
    if [ "$NEW" != "${FWD:-}" ] && [ -S "$SOCK" ]; then
      printf '{"id":0,"cmd":"set_listen_port","port":%s}\n' "$NEW" | socat -t 2 - "UNIX-CONNECT:$SOCK" >/dev/null 2>&1 || true
      echo "vpn: live-updated forwarded port ${FWD:-none} -> $NEW"
      FWD="$NEW"
    fi
  fi
  last=$(wg show wg0 latest-handshakes | awk '{print $2; exit}')
  if [ -z "$NEW" ] || [ $(( $(date +%s) - ${last:-0} )) -gt 300 ]; then
    fails=$((fails + 1))
  else
    fails=0
  fi
  if [ "$fails" -ge 4 ]; then
    echo "vpn: tunnel stalled ($fails checks); re-applying wg0 in place"
    apply_wg || true
    fails=0
  fi
done
wait "$DAEMON" || true
exit 1
