#!/bin/zsh
set -euo pipefail
cd "${0:A:h}/.."

usage() {
  cat <<'HELP'
Usage: scripts/deploy.sh [--check | --stage | --activate | --retire]
  (no flag)    build, verify and promote while existing playback keeps running
  --check      show the live release and staged build
  --stage      build images without changing traffic
  --activate   verify and promote the staged build
  --retire     retire idle older playback releases and prune old source snapshots
FORCE_TORRENT=1 rebuilds the torrent worker image for the new release.
HELP
}

mode=${1:-deploy}
force_torrent=${FORCE_TORRENT:-0}
case "$mode" in
  deploy|--stage|--activate) ;;
  --check|--retire) dev mini "bash -s -- $mode" < scripts/deploy-mini.sh; exit ;;
  -h|--help) usage; exit 0 ;;
  *) usage >&2; exit 2 ;;
esac
[[ $force_torrent == [01] ]] || { print -u2 'FORCE_TORRENT must be 0 or 1.'; exit 2; }

upload=$(dev mini 'mkdir -p ~/videos-deploy && mktemp -d ~/videos-deploy/upload.XXXXXXXX')
scratch=$(mktemp -d)
trap 'rm -rf -- "$scratch"; dev mini "rm -rf -- $upload" || true' EXIT
tar cf - --exclude target --exclude .git --exclude .DS_Store . | dev mini "tar xf - -C $upload"
if [[ $mode != --activate ]] && ! dev mini 'docker inspect videos-edge >/dev/null 2>&1'; then
  arch=$(dev mini uname -m)
  case "$arch" in
    aarch64) goarch=arm64 ;;
    x86_64) goarch=amd64 ;;
    *) print -u2 "Unsupported Mini architecture $arch"; exit 1 ;;
  esac
  CGO_ENABLED=0 GOOS=linux GOARCH=$goarch go build -trimpath -o "$scratch/videos-edge" ./edge/main.go
  tar cf - -C "$scratch" videos-edge | dev mini "mkdir -p $upload/out && tar xf - -C $upload/out"
fi
dev mini "bash $upload/scripts/deploy-mini.sh $mode $upload $force_torrent"
