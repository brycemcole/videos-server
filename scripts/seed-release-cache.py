import hashlib
import json
import pathlib
import shutil
import sqlite3
import subprocess
import sys


source_db, target_db, source_cache, target_cache = map(pathlib.Path, sys.argv[1:])
cache_mount = pathlib.PurePosixPath("/home/bryce/cache")

with sqlite3.connect(f"{source_db.as_uri()}?mode=ro", uri=True) as db:
    db.row_factory = sqlite3.Row
    tables = dict(db.execute(
        "SELECT name, sql FROM sqlite_master WHERE type='table' "
        "AND name IN ('media_items', 'media_aliases')"
    ))
    items = db.execute("SELECT * FROM media_items WHERE state = 'complete'").fetchall()
    aliases = db.execute("SELECT alias, target FROM media_aliases").fetchall()

def cached_file(value):
    if not value:
        return None
    try:
        relative = pathlib.PurePosixPath(value).relative_to(cache_mount)
        origin = (source_cache / relative).resolve(strict=True)
        if ".." in relative.parts or not origin.is_relative_to(source_cache) or not origin.is_file():
            return None
        target = target_cache / relative
        if not target.exists():
            target.parent.mkdir(parents=True, exist_ok=True)
            subprocess.run(
                ["cp", "--reflink=always", "--preserve=mode,timestamps", "--", origin, target],
                check=True,
                stderr=subprocess.DEVNULL,
            )
        return value
    except (ValueError, OSError, subprocess.CalledProcessError):
        return None

def vod_package(item):
    digest = hashlib.sha1(item["id"].encode()).hexdigest()[:16]
    source = source_cache / "vod" / digest
    target = target_cache / "vod" / digest
    try:
        meta = json.loads((source / "session.json").read_text())
        if meta["v"] != 3 or meta["id"] != item["id"] or meta["infoHash"] != item["info_hash"]:
            return False
        playlist = source / ("v/index.m3u8" if meta.get("renditions") else "index.m3u8")
        if "#EXT-X-ENDLIST" not in playlist.read_text():
            return False
        target.parent.mkdir(exist_ok=True)
        subprocess.run(
            ["cp", "-a", "--reflink=always", "--", source, target],
            check=True,
            stderr=subprocess.DEVNULL,
        )
        return True
    except (ValueError, KeyError, OSError, subprocess.CalledProcessError):
        if target.is_dir():
            shutil.rmtree(target)
        return False

retained = set()
with sqlite3.connect(target_db) as db:
    for sql in tables.values():
        db.execute(sql)
    for row in items:
        item = dict(row)
        if item["id"].startswith("series:tt0149460:") and not item.get("episode_title_verified"):
            continue
        item["source_path"] = cached_file(item["source_path"])
        item["mp4_path"] = cached_file(item["mp4_path"])
        item["srt_path"] = cached_file(item["srt_path"])
        item["vod_ready"] = int(vod_package(item))
        item["vod_dir"] = None
        if not (item["source_path"] or item["mp4_path"] or item["vod_ready"]):
            continue
        columns = ", ".join(item)
        bindings = ", ".join("?" for _ in item)
        db.execute(f"INSERT INTO media_items ({columns}) VALUES ({bindings})", tuple(item.values()))
        retained.add(item["id"])
    db.executemany("INSERT INTO media_aliases VALUES (?, ?)", (
        (alias, target) for alias, target in aliases if target in retained
    ))
print(f"Carried over {len(retained)} completed media records")
