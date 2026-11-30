import hashlib, json, pathlib, shutil, sqlite3, subprocess, sys

source_db, target_db, source_cache, target_cache = map(pathlib.Path, sys.argv[1:])
cache_mount = pathlib.PurePosixPath("/home/bryce/cache")

with sqlite3.connect(f"{source_db.as_uri()}?mode=ro", uri=True) as db:
    db.row_factory = sqlite3.Row
    sql = db.execute("SELECT sql FROM sqlite_master WHERE type='table' AND name='media_items'").fetchone()[0]
    items = db.execute("SELECT * FROM media_items WHERE state = 'complete'").fetchall()

def reflink_cp(args):
    subprocess.run(["cp", "--reflink=always", *args], check=True, stderr=subprocess.DEVNULL)

def cached_file(value):
    if not value:
        return None
    try:
        rel = pathlib.PurePosixPath(value).relative_to(cache_mount)
        origin = (source_cache / rel).resolve(strict=True)
        if ".." in rel.parts or not origin.is_relative_to(source_cache) or not origin.is_file():
            return None
        target = target_cache / rel
        if not target.exists():
            target.parent.mkdir(parents=True, exist_ok=True)
            reflink_cp(["--preserve=mode,timestamps", "--", origin, target])
        return value
    except (ValueError, OSError, subprocess.CalledProcessError):
        return None

def vod_package(item):
    digest = hashlib.sha1(item["id"].encode()).hexdigest()[:16]
    src, dst = source_cache / "vod" / digest, target_cache / "vod" / digest
    try:
        meta = json.loads((src / "session.json").read_text())
        if meta["v"] != 3 or meta["id"] != item["id"] or meta["infoHash"] != item["info_hash"]:
            return False
        playlist = src / ("v/index.m3u8" if meta.get("renditions") else "index.m3u8")
        if "#EXT-X-ENDLIST" not in playlist.read_text():
            return False
        dst.parent.mkdir(exist_ok=True)
        reflink_cp(["-a", "--", src, dst])
        return True
    except (ValueError, KeyError, OSError, subprocess.CalledProcessError):
        if dst.is_dir():
            shutil.rmtree(dst)
        return False

retained = 0
with sqlite3.connect(target_db) as db:
    db.execute(sql)
    for row in items:
        item = dict(row)
        if item["id"].startswith("series:tt0149460:") and not item.get("episode_title_verified"):
            continue
        for col in ("source_path", "mp4_path", "srt_path"):
            item[col] = cached_file(item[col])
        item["vod_ready"], item["vod_dir"] = int(vod_package(item)), None
        if not (item["source_path"] or item["mp4_path"] or item["vod_ready"]):
            continue
        cols, binds = ", ".join(item), ", ".join("?" for _ in item)
        db.execute(f"INSERT INTO media_items ({cols}) VALUES ({binds})", tuple(item.values()))
        retained += 1
print(f"Carried over {retained} completed media records")
