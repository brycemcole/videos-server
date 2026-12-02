# Local verification

Run these directly, not through GitHub Actions. Do not point tests at the
production cache, database, VPN, or filesystem.

From this repository, run the native checks:

```sh
cargo check --locked --all-targets
cargo test --locked
FFPROBE_BIN="$(command -v ffprobe)" cargo test --locked generated_vod_repairs -- --ignored
go vet edge/main.go edge/main_test.go
go test -race -count=1 edge/main.go edge/main_test.go
python3 -m unittest scripts/test_seed_release_cache.py -v
zsh -n scripts/deploy.sh
for script in scripts/*.sh; do
  [ "$script" = scripts/deploy.sh ] || bash -n "$script"
done
```

The opt-in media test uses FFmpeg to generate a two-audio-track clip, serves it
through the real prepare and VOD routes, removes a segment, then verifies that
preparation rebuilds a playable package and preserves the original clip.

Build the Linux-only torrent worker in a clean Linux environment with CMake,
a C++20 compiler, `pkg-config`, libtorrent-rasterbar development files and
nlohmann-json installed. To verify the worker never unlinks an episode during
deselection or detach, run:

```sh
cmake -S torrentd -B /tmp/videos-torrentd-build -DCMAKE_BUILD_TYPE=Release
cmake --build /tmp/videos-torrentd-build -j2
python3 scripts/test_torrent_payload.py /tmp/videos-torrentd-build/torrentd
```

The smoke test uses a temporary cache, two generated files, a Unix socket and a
loopback-only worker. For AddressSanitizer and UndefinedBehaviorSanitizer, use a
compiler that has these runtimes installed and a separate build directory.
