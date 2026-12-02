# Playback cache lifecycle

Videos keeps viewing progress separately from the cached media. Successful HLS packaging
does not remove the original media by default. Recently played titles get a 24-hour
grace period from routine cache-cap cleanup, including the next predicted episode when
the running server knows that relationship. The current/next active playback guard
still applies under disk pressure; a storage-reserve cleanup can override the 24-hour
grace for inactive entries. The read-only external library is not cache cleanup territory.

On the Mini, cache lifecycle events are appended to
`~/videos-state/cache-audit.jsonl`, outside disposable release directories. Each event
has a timestamp, release, reason, and media ID when known. For example:

```sh
jq -c 'select(.mediaId == "series:tt0149460:9:2")' ~/videos-state/cache-audit.jsonl
```

An eviction records its intent before removing a file, then records the outcome.
If intent cannot be written, the file stays put. The worker can deselect a file
or detach a torrent, but streamd owns deletion of episode payloads. Disposable live HLS
segments and worker scratch metadata are regenerated and are not logged individually.

A rollout records which episodes and representations were carried over, or why a cache
entry was excluded. A live, incomplete torrent is not copied as a complete file: the
piece map and media may still be changing. Its old filesystem remains with the old
release until retirement, when the retire tool audits its media rows and physical
cache paths before removing them. The new release can still need to redownload it.

The audit file is local only; there is no new HTTP endpoint. Keep archived copies if
you need the history after log rotation or host migration.
