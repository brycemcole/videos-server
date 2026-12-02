"""Shared, host-only cache audit, separate from any deploy's disposable directories."""
import json
import os
import pathlib
import sqlite3
import sys
import time


def _append(out, release, event, reason, media_id=None, **details):
    line = (json.dumps(dict(atMs=time.time_ns() // 1_000_000, release=release, event=event,
                            reason=reason, mediaId=media_id, details=details)) + "\n").encode()
    if out.write(line) != len(line):
        raise OSError("short cache audit write")


def record(log_path, release, event, reason, media_id=None, **details):
    with open(log_path, "ab", buffering=0) as out:
        _append(out, release, event, reason, media_id, **details)
        os.fsync(out.fileno())


def inventory(path, release, root, next_release):
    root = pathlib.Path(root)
    reason = "retired idle playback release"
    with open(path, "ab", buffering=0) as out:
        _append(out, release, "release_retirement_started", reason, path=str(root), nextRelease=next_release)
        db = root / "media" / "media.db"
        if db.is_file():
            with sqlite3.connect(f"{db.resolve().as_uri()}?mode=ro", uri=True) as conn:
                for key, state, src, mp4, srt, vod in conn.execute(
                    "SELECT id,state,source_path,mp4_path,srt_path,vod_ready FROM media_items"
                ):
                    _append(out, release, "retiring_media_record", reason, key,
                           state=state, source=src, mp4=mp4, subtitles=srt, vodReady=bool(vod),
                           nextRelease=next_release)
        # This includes orphaned/failed sources that no longer have a media record.
        cache = root / "cache"
        if cache.is_dir():
            # Walk errors must stop retirement, not create an incomplete inventory.
            def raise_error(exc):
                raise exc
            for base, dirs, files in os.walk(cache, onerror=raise_error, followlinks=False):
                for name in files + [name for name in dirs if (pathlib.Path(base) / name).is_symlink()]:
                    _append(out, release, "retiring_cache_path", reason,
                           path=str((pathlib.Path(base) / name).relative_to(root)), nextRelease=next_release)
        os.fsync(out.fileno())


if __name__ == "__main__":
    operation, log, release, root, next_release = sys.argv[1:]
    if operation == "inventory":
        inventory(log, release, root, next_release)
    elif operation in ("finished", "failed"):
        record(log, release, f"release_retirement_{operation}", "retired idle playback release",
               path=root, nextRelease=next_release)
    else:
        sys.exit("unknown cache audit operation")
