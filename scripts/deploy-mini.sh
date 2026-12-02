#!/usr/bin/env bash
set -euo pipefail
mode=$1; source_dir=${2:-}; force_torrent=${3:-0}
deploy_dir=$HOME/videos-deploy; release_file=$deploy_dir/staged.json
route_dir=$deploy_dir/routing; route_file=$route_dir/routes.json
network=videos-rollout; edge_ip=172.30.153.254

log() { printf '%s\n' "$*"; }
fail() { log "$*" >&2; exit 1; }
running() { [[ $(docker inspect -f '{{.State.Running}}' "$1" 2>/dev/null) == true ]]; }
deploy_sock() { docker exec "$1" curl -fsS --max-time 4 --unix-socket /tmp/streamd-deploy.sock "${@:2}"; }
jq_update() { local f=$1; shift; jq "$@" "$f" > "$f.tmp" && mv -T "$f.tmp" "$f"; }

if [[ $mode == --check ]]; then
  [[ -f $route_file ]] && jq -r '"Active: " + .active, "Available playback releases: " + (.releases | keys | join(", "))' "$route_file" || log 'Active: legacy'
  [[ -f $release_file ]] && jq -r '"Staged: " + .release' "$release_file" || true
  exit 0
fi

retire_idle_releases() {
  [[ -f $route_file ]] || return 0
  local active_rel lan_addr retired retired_stream retired_torrent retired_root status sealed audit_script audit_log
  active_rel=$(jq -er '.active' "$route_file") || return 0
  [[ $active_rel =~ ^[a-z0-9]+$ ]] || fail "Invalid active release ID."
  audit_script=$deploy_dir/source/$active_rel/scripts/cache_audit.py
  [[ -f $audit_script ]] || fail "Active release has no retirement audit helper; keeping previous releases."
  audit_log=$HOME/videos-state/cache-audit.jsonl
  lan_addr=$(docker port stremio 7477/tcp 2>/dev/null || true)
  mapfile -t retired_releases < <(jq -r --arg active "$active_rel" '.releases | keys[] | select(. != "legacy" and . != $active)' "$route_file")
  for retired in "${retired_releases[@]}"; do
    [[ $retired =~ ^[a-z0-9]+$ ]] || continue
    retired_stream=videos-streamd-$retired; retired_torrent=videos-torrentd-$retired; retired_root=$deploy_dir/releases/$retired
    if running "$retired_stream"; then
      status=$(deploy_sock "$retired_stream" http://localhost/ready 2>/dev/null || true)
      jq -e '.activeRequests == 0 and .retryAfterSeconds == 0' <<<"$status" >/dev/null 2>&1 || continue
      sealed=$(deploy_sock "$retired_stream" -X POST http://localhost/seal 2>/dev/null || true)
      jq -e '.sealed == true and .activeRequests == 0 and .retryAfterSeconds == 0' <<<"$sealed" >/dev/null 2>&1 || continue
    fi
    [[ $retired_root == "$deploy_dir/releases/$retired" && $retired_root != "$deploy_dir/releases/" ]] || fail "Refusing unsafe retired release path: $retired_root"
    # Wait for worker shutdown before inventorying its filesystem; don't delete if logging fails.
    if running "$retired_torrent"; then docker stop "$retired_torrent" >/dev/null; fi
    python3 "$audit_script" inventory "$audit_log" "$retired" "$retired_root" "$active_rel"
    jq_update "$route_file" --arg retired "$retired" 'del(.releases[$retired])'
    [[ -n $lan_addr ]] && { curl -fsS --max-time 4 "http://$lan_addr/healthz" >/dev/null || true; }
    docker rm -f "$retired_stream" "$retired_torrent" >/dev/null 2>&1 || true
    if ! rm -rf -- "$retired_root"; then
      python3 "$audit_script" failed "$audit_log" "$retired" "$retired_root" "$active_rel"
      fail "Could not remove retired playback release $retired."
    fi
    python3 "$audit_script" finished "$audit_log" "$retired" "$retired_root" "$active_rel"
    log "Retired idle playback release $retired"
  done
  if [[ -d $deploy_dir/source ]]; then
    mapfile -t old_sources < <(ls -1t "$deploy_dir/source" 2>/dev/null | grep -vxF "$active_rel" | tail -n +4 || true)
    for snap in "${old_sources[@]}"; do [[ $snap =~ ^[a-z0-9]+$ ]] && rm -rf -- "$deploy_dir/source/$snap"; done
  fi
}

mkdir -p "$deploy_dir"
exec 9>"$deploy_dir/deploy.lock"
flock -n 9 || fail 'Another Videos deploy is running.'

if [[ $mode == --retire ]]; then retire_idle_releases; exit 0; fi

# Match the original source label so the running VPN image can supply an unchanged worker.
vpn_args='--restart unless-stopped \
  --memory=1g --cpus=2 \
  --cap-add NET_ADMIN --device /dev/net/tun \
  --sysctl net.ipv6.conf.all.disable_ipv6=1 \
  --env-file ~/stremio-mini/config/env \
  -v ~/stremio-mini/config:/config:ro,z \
  -v ~/videos-runtime:/run/videos:z \
  -v ~/stremio-cache-internal:/home/bryce/cache:z \
  -e CACHE_DIR=/home/bryce/cache \
  -e CACHE_MIN_FREE_GB=40'

if [[ $mode != --activate ]]; then
  cd "$source_dir"; mkdir -p out
  release=$(python3 -c 'import secrets; print(secrets.token_hex(6))')
  vpn_hash=$({ find torrentd Dockerfile.vpn scripts/vpn-entrypoint.sh scripts/torrentd-worker.sh -type f ! -name .DS_Store -print0 | LC_ALL=C sort -z | xargs -0 sha256sum; printf '%s\n' "$vpn_args"; } | sha256sum | cut -c1-16)
  torrent_image=$(docker inspect -f '{{.Image}}' videos-vpn)
  image_hash=$(docker inspect -f '{{index .Config.Labels "videos.src"}}' videos-vpn)
  if [[ $image_hash != "$vpn_hash" || $force_torrent == 1 ]]; then
    torrent_image=$(docker image inspect -f '{{if eq (index .Config.Labels "videos.src") "'"$vpn_hash"'"}}{{.Id}}{{end}}' videos-torrentd:next 2>/dev/null || true)
    if [[ -z $torrent_image || $force_torrent == 1 ]]; then
      log 'Building torrentd'
      docker run --rm --dns 1.1.1.1 --dns 9.9.9.9 --tmpfs /usr/include:rw,size=512m --tmpfs /work:rw,exec,size=1g \
        -v "$PWD/torrentd:/src/torrentd:ro,z" -v "$PWD/out:/out:z" alpine:3.24 sh -ec '
          apk add --no-cache -q cmake g++ make pkgconf libtorrent-rasterbar-dev nlohmann-json
          cmake -S /src/torrentd -B /work/build -DCMAKE_BUILD_TYPE=Release
          cmake --build /work/build -j"$(nproc)"
          strip /work/build/torrentd && cp /work/build/torrentd /out/torrentd'
      torrent_image=$(docker build -q --network host --label "videos.src=$vpn_hash" -f Dockerfile.vpn -t videos-torrentd:next .)
    fi
  fi
  log 'Building streamd'
  docker run --rm --dns 1.1.1.1 --dns 9.9.9.9 --tmpfs /usr/include:rw,size=512m --tmpfs /work:rw,exec,size=2g --tmpfs /root/.cargo:rw,size=800m \
    -v "$PWD:/src:ro,z" -v "$PWD/out:/out:z" alpine:3.24 sh -ec '
      apk add --no-cache -q rust cargo gcc musl-dev pkgconf
      cp -r /src/Cargo.toml /src/Cargo.lock /src/crates /work/
      cd /work && CARGO_TARGET_DIR=/work/target cargo build --quiet --locked --release --bin streamd
      cp /work/target/release/streamd /out/streamd'
  stream_image=$(docker build -q --network host -f Dockerfile.streamd -t videos-streamd:next .)
  edge_image=$(docker build -q -f Dockerfile.edge -t videos-edge:next .)
  snapshot=$deploy_dir/source/$release; mkdir -p "$snapshot"
  cp -a Cargo.toml Cargo.lock Dockerfile.edge Dockerfile.streamd Dockerfile.vpn config crates edge scripts torrentd "$snapshot"
  jq -n --arg release "$release" --arg stream "$stream_image" --arg torrent "$torrent_image" --arg edge "$edge_image" \
    '{release:$release,stream:$stream,torrent:$torrent,edge:$edge}' > "$release_file.tmp" && mv -T "$release_file.tmp" "$release_file"
  log "Staged release $release"
fi
[[ $mode != --stage ]] || exit 0

[[ -f $release_file ]] || fail 'No rolling release is staged.'
release=$(jq -er '.release | select(test("^[a-z0-9]+$"))' "$release_file")
stream_image=$(jq -er '.stream' "$release_file")
torrent_image=$(jq -er '.torrent' "$release_file")
edge_image=$(jq -er '.edge' "$release_file")

legacy_id=$(docker inspect -f '{{.Id}}' stremio); vpn_id=$(docker inspect -f '{{.Id}}' videos-vpn)
running "$legacy_id" && running "$vpn_id" || fail 'The original playback stack is unavailable.'
lan=$(docker port "$legacy_id" 7477/tcp); tailnet=$(docker port "$legacy_id" 7480/tcp)
lan_ip=${lan%:*}; tailnet_ip=${tailnet%:*}
valid_address() { [[ $1 =~ ^([0-9]{1,3}\.){3}[0-9]{1,3}$ ]]; }
valid_address "$lan_ip" && valid_address "$tailnet_ip" || fail 'Expected one IPv4 binding per listener.'
[[ ${lan##*:} == 7477 && ${tailnet##*:} == 7477 ]] || fail 'Unexpected published ports.'
public_ports=$(docker port "$legacy_id" 7478/tcp)
grep -Fxq '127.0.0.1:7478' <<<"$public_ports" && grep -Fxq "$lan_ip:7478" <<<"$public_ports" || fail 'Unexpected Away bindings.'

mkdir -p "$route_dir"
[[ -f $route_file ]] || { printf '%s\n' '{"active":"legacy","releases":{"legacy":{"host":"legacy-streamd"}}}' > "$route_file.tmp" && mv -T "$route_file.tmp" "$route_file"; }
docker network inspect "$network" >/dev/null 2>&1 || docker network create --subnet "${edge_ip%.*}.0/24" "$network" >/dev/null
docker inspect -f '{{json .NetworkSettings.Networks}}' "$legacy_id" | jq -e --arg network "$network" 'has($network)' >/dev/null || \
  docker network connect --gw-priority -1 --alias legacy-streamd "$network" "$legacy_id"

if [[ $(docker inspect -f '{{.State.Status}}' videos-edge 2>/dev/null || true) == created ]] && ! docker inspect videos-ingress >/dev/null 2>&1; then
  docker rm videos-edge >/dev/null
fi
run_edge() {
  docker run -d --name videos-edge --restart unless-stopped --network "$network" --ip "$edge_ip" --read-only --cap-drop ALL \
    --security-opt no-new-privileges --memory 192m -e VIDEOS_ROUTE_FILE=/routing/routes.json -v "$route_dir:/routing:ro,z" \
    -p 127.0.0.1:17477:7477 -p 127.0.0.1:17478:7478 -p 127.0.0.1:17480:7480 "$1" >/dev/null
}
if ! docker inspect videos-edge >/dev/null 2>&1; then
  [[ -n $edge_image ]] || fail 'The ingress image is missing. Stage a new release.'
  run_edge "$edge_image"
elif ! running videos-edge; then
  docker start videos-edge >/dev/null
fi

header_matches() { curl -fsS -D - -o /dev/null --max-time 4 "http://$1/healthz" | tr -d '\r' | grep -Fix "X-Videos-Release: $2" >/dev/null; }
away_health() {
  local headers
  headers=$(docker exec "$legacy_id" sh -ec 'printf "url = \"http://%s/%s/healthz\"\n" "$1" "$PUBLIC_TOKEN"' sh "$1" | curl -fsS -D - -o /dev/null --max-time 4 --config -) || return 1
  tr -d '\r' <<<"$headers" | grep -Fix "X-Videos-Release: $2" >/dev/null
}

active=$(jq -er '.active' "$route_file")
edge_is_healthy() {
  local expected=$1 attempt
  for (( attempt=0; attempt<15; attempt++ )); do
    if header_matches 127.0.0.1:17477 "$expected" 2>/dev/null &&
      header_matches 127.0.0.1:17480 "$expected" 2>/dev/null &&
      away_health 127.0.0.1:17478 "$expected" 2>/dev/null; then return 0; fi
    sleep 1
  done
  return 1
}
old_edge_image=$(docker inspect -f '{{.Image}}' videos-edge)
if [[ -n $edge_image && $old_edge_image != "$edge_image" ]]; then
  # The ingress rules retain their fixed IP. Recreate only the edge, not the playback workers,
  # and restore the old image and ports if the candidate cannot route the current release.
  log 'Switching ingress image; connections may briefly retry.'
  docker stop -t 12 videos-edge >/dev/null
  if ! docker rm videos-edge >/dev/null; then
    docker start videos-edge >/dev/null || true
    fail 'Could not replace ingress; existing container retained.'
  fi
  if ! run_edge "$edge_image" || ! edge_is_healthy "$active"; then
    docker rm -f videos-edge >/dev/null 2>&1 || true
    if run_edge "$old_edge_image" && edge_is_healthy "$active"; then
      fail 'New ingress failed health checks; restored the previous image.'
    fi
    fail "Ingress recovery failed; previous image retained: $old_edge_image"
  fi
fi
edge_is_healthy "$active" || fail 'LAN, Tailscale or Away ingress health check failed.'

if ! running videos-ingress; then
  cat > "$route_dir/ingress.nft" <<NFT
destroy table ip videos_rollout
table ip videos_rollout {
  chain incoming {
    type nat hook prerouting priority -110; policy accept;
    ip daddr $lan_ip tcp dport 7477 dnat to $edge_ip:7477
    ip daddr $tailnet_ip tcp dport 7477 dnat to $edge_ip:7480
    ip daddr $lan_ip tcp dport 7478 dnat to $edge_ip:7478
  }
  chain localhost {
    type nat hook output priority -110; policy accept;
    ip daddr $lan_ip tcp dport 7477 dnat to $edge_ip:7477
    ip daddr $tailnet_ip tcp dport 7477 dnat to $edge_ip:7480
    ip daddr $lan_ip tcp dport 7478 dnat to $edge_ip:7478
    ip daddr 127.0.0.1 tcp dport 7478 redirect to :17478
  }
}
NFT
  network_rules=(--network host --cap-drop ALL --cap-add NET_ADMIN --security-opt no-new-privileges)
  docker run --rm -i "${network_rules[@]}" --entrypoint nft "$torrent_image" -c -f - < "$route_dir/ingress.nft"
  docker inspect videos-ingress >/dev/null 2>&1 && docker rm videos-ingress >/dev/null
  docker run -d --name videos-ingress --restart unless-stopped "${network_rules[@]}" -v "$route_dir:/routing:ro,z" \
    --entrypoint /bin/sh "$torrent_image" -ec '
      while :; do
        if ! nft list table ip videos_rollout >/dev/null 2>&1 && wget -T 2 -qO /dev/null http://127.0.0.1:17477/healthz; then
          nft -f /routing/ingress.nft
        fi
        sleep 2
      done' >/dev/null
  for (( attempt=0; attempt<15; attempt++ )); do header_matches "$lan" "$active" 2>/dev/null && break; sleep 1; done
  if ! header_matches "$lan" "$active" || ! header_matches "$tailnet" "$active" || ! away_health 127.0.0.1:7478 "$active" || ! away_health "$lan_ip:7478" "$active"; then
    docker stop videos-ingress >/dev/null
    docker run --rm "${network_rules[@]}" --entrypoint nft "$torrent_image" delete table ip videos_rollout || true
    fail 'Ingress did not pass verification. New connections use the original bindings again.'
  fi
  log 'Stable ingress verified on the original ports'
fi

if [[ $active == "$release" ]]; then rm -f "$release_file"; exit 0; fi

release_root=$deploy_dir/releases/$release; stream_name=videos-streamd-$release; torrent_name=videos-torrentd-$release
pending=$release_root/runtime/pending; mkdir -p "$release_root"/{runtime,cache,media}; chmod 700 "$release_root/runtime"
retained() { jq -e --arg release "$release" '.releases | has($release)' "$route_file" >/dev/null; }
if retained; then fail "Release $release has already served clients. Stage a new release to retry."; fi

cleanup() {
  local rc=$?; trap - EXIT HUP INT TERM
  retained || docker rm -f "$stream_name" "$torrent_name" >/dev/null 2>&1 || true
  exit "$rc"
}
trap cleanup EXIT
trap 'exit 130' HUP INT TERM

for c in "$stream_name" "$torrent_name"; do docker inspect "$c" >/dev/null 2>&1 && docker rm -f "$c" >/dev/null; done

if [[ ! -f $release_root/media/media.db ]]; then
  if [[ $active == legacy ]]; then from_db=$HOME/videos-state/videos.db; from_cache=$HOME/stremio-cache-internal
  else from_db=$deploy_dir/releases/$active/media/media.db; from_cache=$deploy_dir/releases/$active/cache; fi
  CACHE_AUDIT_LOG="$HOME/videos-state/cache-audit.jsonl" CACHE_FROM_RELEASE="$active" CACHE_TO_RELEASE="$release" \
    python3 "$source_dir/scripts/seed-release-cache.py" "$from_db" "$release_root/media/media.db" "$from_cache" "$release_root/cache"
fi
touch "$pending"

docker run -d --name "$torrent_name" --restart unless-stopped --network "container:$vpn_id" --security-opt no-new-privileges \
  --cap-drop ALL --user 1000:1000 --memory=768m --cpus=2 --env-file "$HOME/stremio-mini/config/env" \
  -e TORRENT_WORKER_ID="$release" -e CACHE_MIN_FREE_GB=40 -v "$release_root/runtime:/run/videos:z" -v "$release_root/cache:/home/bryce/cache:z" \
  --entrypoint /sbin/tini "$torrent_image" -- /bin/sh /usr/local/bin/torrentd-worker.sh /home/bryce/cache /run/videos/torrentd.sock >/dev/null

library=/srv/wd-passport/stremio-cache
if [[ -d $library ]]; then library_args=(-e FALLBACK_CACHE_DIR=/home/bryce/stremio-cache -v "$library:/home/bryce/stremio-cache:ro")
else library_args=(-e FALLBACK_CACHE_DIR=); log "WD library $library is not mounted; this release will only use the SSD cache."; fi

docker run -d --name "$stream_name" --restart unless-stopped --network "$network" --user 1000:1000 --memory=2g --cpus=4 \
  --dns 1.1.1.1 --dns 9.9.9.9 --tmpfs /tmp/live:rw,size=512m,uid=1000,gid=1000,mode=0755 --add-host=host.docker.internal:host-gateway \
  --env-file "$HOME/stremio-mini/config/env" -e STREAMD_RELEASE="$release" -e RELEASE_ROUTING_FILE=/routing/routes.json \
  -e STATE_DIR=/state -e MEDIA_STATE_DIR=/media-state -e LIVE_DIR=/tmp/live -e TORRENTD_SOCK=/run/videos/torrentd.sock \
  -e DEPLOY_PENDING_FILE=/run/videos/pending -e POLICY_FILE=/app/config/policy.toml -e CHANNELS_FILE=/app/config/channels.json \
  -e CACHE_DIR=/home/bryce/cache \
  -e CACHE_MIN_FREE_GB=40 -e CACHE_MAX_GB=40 "${library_args[@]}" \
  -v "$route_dir:/routing:ro,z" -v "$release_root/runtime:/run/videos:z" -v "$release_root/media:/media-state:z" \
  -v "$HOME/videos-state:/state:z" -v "$release_root/cache:/home/bryce/cache:z" -v "$HOME/media:/home/bryce/media:ro,z" "$stream_image" >/dev/null

candidate_ip=$(docker inspect -f '{{(index .NetworkSettings.Networks "videos-rollout").IPAddress}}' "$stream_name")
for (( attempt=0; attempt<20; attempt++ )); do
  curl -fs --max-time 3 "http://$candidate_ip:7477/healthz" | jq -e '.ok and .torrentd.version' >/dev/null && break
  sleep 1
done
curl -fs --max-time 4 "http://$candidate_ip:7477/healthz" | jq -e '.ok and .torrentd.version' >/dev/null || fail 'Candidate torrent worker or LAN health check failed.'
deploy_sock "$stream_name" http://localhost/ready | jq -e '.sealed == true and .activeRequests == 0' >/dev/null || fail 'Candidate playback opened before verification.'
for endpoint in api/continue api/mylist api/channels; do
  curl -fsS --max-time 25 "http://$candidate_ip:7477/$endpoint" | jq -e 'type == "object" or type == "array"' >/dev/null || fail "Candidate failed /$endpoint."
done
curl -fsS --max-time 4 "http://$candidate_ip:7480/healthz" | jq -e '.ok' >/dev/null
docker exec "$stream_name" sh -ec 'printf "url = \"http://127.0.0.1:%s/%s/healthz\"\n" "${PUBLIC_PORT:-7478}" "$PUBLIC_TOKEN" | curl -fs --max-time 4 --config -' | jq -e '.ok' >/dev/null || fail 'Candidate failed authenticated Away health.'

rm "$pending"
jq_update "$route_file" --arg release "$release" --arg host "$stream_name" '.releases[$release] = {host:$host} | .active = $release'

if ! edge_is_healthy "$release" || ! header_matches "$lan" "$release" || ! header_matches "$tailnet" "$release" || ! away_health 127.0.0.1:7478 "$release"; then
  jq_update "$route_file" --arg old "$active" '.active = $old'
  fail "New requests returned to $active. Both releases remain available for playback."
fi
log "Activated release $release. Existing playback releases remain online."
rm -f "$release_file"
# Keep the preceding release available for explicit rollback/retirement.
