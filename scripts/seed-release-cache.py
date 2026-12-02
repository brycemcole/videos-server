import hashlib, json, os, pathlib, shutil, sqlite3, subprocess, sys

from cache_audit import record

CACHE_MOUNT = pathlib.PurePosixPath("/home/bryce/cache")
RESERVE_BYTES = int(os.environ.get("SEED_RESERVE_BYTES", 2 * 1024**3))


class Seeder:
    def __init__(self, source_cache, target_cache):
        self.source_cache = pathlib.Path(source_cache).resolve()
        self.target_cache = pathlib.Path(target_cache)
        self.target_cache.mkdir(parents=True, exist_ok=True)
        self.cloned = self.copied = self.skipped = 0

    def free_bytes(self):
        return shutil.disk_usage(self.target_cache).free

    def reflink(self, src, dst, recursive):
        flags = "-a" if recursive else "--preserve=mode,timestamps"
        subprocess.run(["cp", "--reflink=always", flags, "--", src, dst], check=True,
                       stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

    @staticmethod
    def size_of(path):
        if path.is_file():
            return path.stat().st_size
        return sum(p.stat().st_size for p in path.rglob("*") if p.is_file() and not p.is_symlink())

    def copy(self, src, dst):
        """Copy a file or tree to dst atomically: reflink if possible, else a plain copy when space allows."""
        recursive = src.is_dir()
        tmp = dst.with_name(f".{dst.name}.seeding")
        self.discard(tmp)
        dst.parent.mkdir(parents=True, exist_ok=True)
        try:
            try:
                self.reflink(src, tmp, recursive)
                self.cloned += 1
            except (subprocess.CalledProcessError, OSError):
                self.discard(tmp)
                need = self.size_of(src)
                if need + RESERVE_BYTES > self.free_bytes():
                    print(f"skipping {src}: {need} bytes would leave less than {RESERVE_BYTES} free", file=sys.stderr)
                    self.skipped += 1
                    return False
                if recursive:
                    shutil.copytree(src, tmp, symlinks=True)
                else:
                    shutil.copy2(src, tmp)
                self.copied += 1
            self.discard(dst)
            os.replace(tmp, dst)
            return True
        except OSError as exc:
            print(f"could not copy {src}: {exc}", file=sys.stderr)
            self.skipped += 1
            return False
        finally:
            self.discard(tmp)

    @staticmethod
    def discard(path):
        if path.is_dir() and not path.is_symlink():
            shutil.rmtree(path, ignore_errors=True)
        elif path.exists() or path.is_symlink():
            path.unlink()

    def cached_file(self, value):
        if not value:
            return None
        try:
            rel = pathlib.PurePosixPath(value).relative_to(CACHE_MOUNT)
            if ".." in rel.parts:
                return None
            origin = (self.source_cache / rel).resolve(strict=True)
            if not origin.is_relative_to(self.source_cache) or not origin.is_file():
                return None
            target = self.target_cache / rel
            if target.exists() or self.copy(origin, target):
                return value
        except (ValueError, OSError):
            pass
        return None

    def vod_package(self, item):
        digest = hashlib.sha1(item["id"].encode()).hexdigest()[:16]
        src, dst = self.source_cache / "vod" / digest, self.target_cache / "vod" / digest
        try:
            meta = json.loads((src / "session.json").read_text())
            if meta["v"] != 3 or meta["id"] != item["id"] or meta["infoHash"] != item["info_hash"]:
                return False
            playlist = src / ("v/index.m3u8" if meta.get("renditions") else "index.m3u8")
            if "#EXT-X-ENDLIST" not in playlist.read_text():
                return False
            return self.copy(src, dst)
        except (ValueError, KeyError, OSError):
            return False


def seed(source_db, target_db, source_cache, target_cache, audit=None, source_release="legacy", target_release=None):
    source_db, target_db = pathlib.Path(source_db).resolve(), pathlib.Path(target_db)
    seeder = Seeder(source_cache, target_cache)
    src = sqlite3.connect(f"{source_db.as_uri()}?mode=ro", uri=True)
    try:
        src.row_factory = sqlite3.Row
        sql = src.execute("SELECT sql FROM sqlite_master WHERE type='table' AND name='media_items'").fetchone()[0]
        items = src.execute("SELECT * FROM media_items").fetchall()
    finally:
        src.close()

    # Build beside the target and rename at the end so an interrupted run is never mistaken for a seeded database.
    target_db.parent.mkdir(parents=True, exist_ok=True)
    partial = target_db.with_name(target_db.name + ".seeding")
    for stale in (partial, *(partial.with_name(partial.name + s) for s in ("-journal", "-wal", "-shm"))):
        stale.unlink(missing_ok=True)
    retained = 0
    out = sqlite3.connect(partial)
    try:
        out.execute(sql)
        def log(item, event, reason, paths):
            if audit:
                record(audit, source_release, event, reason, item["id"], nextRelease=target_release,
                       state=item["state"], paths=paths, vodReady=bool(item["vod_ready"]))
        for row in items:
            item = dict(row)
            paths = {col: item[col] for col in ("source_path", "mp4_path", "srt_path") if item[col]}
            if item["state"] != "complete":
                log(item, "rollout_not_carried", "incomplete torrent is not a consistent cross-release snapshot", paths)
                continue
            if item["id"].startswith("series:tt0149460:") and not item.get("episode_title_verified"):
                log(item, "rollout_not_carried", "episode identity was not verified", paths)
                continue
            for col in ("source_path", "mp4_path", "srt_path"):
                item[col] = seeder.cached_file(item[col])
            item["vod_ready"], item["vod_dir"] = int(seeder.vod_package(item)), None
            if not (item["source_path"] or item["mp4_path"] or item["vod_ready"]):
                log(row, "rollout_not_carried", "no eligible local source or complete VOD package was copied", paths)
                continue
            if any(item[col] != value for col, value in paths.items()) or (row["vod_ready"] and not item["vod_ready"]):
                log(row, "rollout_partially_carried", "one or more cached representations were not copied", paths)
            log(item, "rollout_carried", "copied verified playable cache", {col: item[col] for col in paths if item[col]})
            cols, binds = ", ".join(item), ", ".join("?" for _ in item)
            out.execute(f"INSERT INTO media_items ({cols}) VALUES ({binds})", tuple(item.values()))
            retained += 1
        out.commit()
    except BaseException:
        out.close()
        partial.unlink(missing_ok=True)
        raise
    out.close()
    os.replace(partial, target_db)
    print(f"Carried over {retained} completed media records "
          f"({seeder.cloned} cloned, {seeder.copied} copied, {seeder.skipped} skipped)")
    return retained


if __name__ == "__main__":
    if len(sys.argv) != 5:
        sys.exit("usage: seed-release-cache.py SOURCE_DB TARGET_DB SOURCE_CACHE TARGET_CACHE")
    seed(*sys.argv[1:], audit=os.environ.get("CACHE_AUDIT_LOG"),
         source_release=os.environ.get("CACHE_FROM_RELEASE", "legacy"), target_release=os.environ.get("CACHE_TO_RELEASE"))
