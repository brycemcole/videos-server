import hashlib, importlib.util, json, pathlib, sqlite3, subprocess, sys, tempfile, unittest
from unittest import mock

HERE = pathlib.Path(__file__).parent
sys.path.insert(0, str(HERE))
from cache_audit import inventory
spec = importlib.util.spec_from_file_location("seed_release_cache", HERE / "seed-release-cache.py")
seed_mod = importlib.util.module_from_spec(spec)
spec.loader.exec_module(seed_mod)

SCHEMA = ("CREATE TABLE media_items (id TEXT, info_hash TEXT, state TEXT, source_path TEXT, mp4_path TEXT, "
          "srt_path TEXT, vod_ready INTEGER, vod_dir TEXT, episode_title_verified INTEGER)")


class SeedTests(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.root = pathlib.Path(self._tmp.name)
        self.src_cache, self.dst_cache = self.root / "src-cache", self.root / "dst-cache"
        (self.src_cache / "dl").mkdir(parents=True)
        (self.src_cache / "dl" / "a.mp4").write_bytes(b"x" * 4096)
        digest = hashlib.sha1(b"item2").hexdigest()[:16]
        pkg = self.src_cache / "vod" / digest
        pkg.mkdir(parents=True)
        (pkg / "session.json").write_text(json.dumps({"v": 3, "id": "item2", "infoHash": "h2"}))
        (pkg / "index.m3u8").write_text("#EXTM3U\n#EXT-X-ENDLIST\n")
        self.src_db, self.dst_db = self.root / "src.db", self.root / "out" / "media.db"
        with sqlite3.connect(self.src_db) as db:
            db.execute(SCHEMA)
            db.execute("INSERT INTO media_items VALUES ('item1','h1','complete','/home/bryce/cache/dl/a.mp4',NULL,NULL,0,NULL,1)")
            db.execute("INSERT INTO media_items VALUES ('item2','h2','complete',NULL,NULL,NULL,0,NULL,1)")
            db.execute("INSERT INTO media_items VALUES ('item3','h3','complete','/home/bryce/cache/../etc/passwd',NULL,NULL,0,NULL,1)")
            db.execute("INSERT INTO media_items VALUES ('item4','h4','downloading','/home/bryce/cache/dl/a.mp4',NULL,NULL,0,NULL,1)")
        self.pkg_digest = digest

    def tearDown(self):
        self._tmp.cleanup()

    def run_seed(self):
        return seed_mod.seed(self.src_db, self.dst_db, self.src_cache, self.dst_cache)

    def rows(self):
        with sqlite3.connect(self.dst_db) as db:
            return {r[0]: r for r in db.execute("SELECT id, source_path, vod_ready FROM media_items")}

    def assert_seeded(self):
        self.assertEqual(set(self.rows()), {"item1", "item2"})
        self.assertEqual((self.dst_cache / "dl" / "a.mp4").stat().st_size, 4096)
        self.assertTrue((self.dst_cache / "vod" / self.pkg_digest / "index.m3u8").is_file())
        self.assertEqual(list(self.dst_cache.rglob("*.seeding")), [])
        self.assertFalse(self.dst_db.with_name("media.db.seeding").exists())

    def test_falls_back_to_plain_copy_when_reflink_unsupported(self):
        err = subprocess.CalledProcessError(1, "cp")
        with mock.patch.object(seed_mod.Seeder, "reflink", side_effect=err):
            self.run_seed()
        self.assert_seeded()

    def test_default_path_works_on_this_filesystem(self):
        self.run_seed()
        self.assert_seeded()

    def test_skips_copy_when_capacity_is_short(self):
        err = subprocess.CalledProcessError(1, "cp")
        with mock.patch.object(seed_mod.Seeder, "reflink", side_effect=err), \
             mock.patch.object(seed_mod.Seeder, "free_bytes", return_value=0):
            self.run_seed()
        self.assertEqual(self.rows(), {})
        self.assertFalse((self.dst_cache / "dl" / "a.mp4").exists())
        self.assertEqual(list(self.dst_cache.rglob(".*.seeding")), [])

    def test_failed_run_leaves_no_database(self):
        with mock.patch.object(seed_mod.Seeder, "vod_package", side_effect=RuntimeError("boom")):
            with self.assertRaises(RuntimeError):
                self.run_seed()
        self.assertFalse(self.dst_db.exists())
        self.assertFalse(self.dst_db.with_name("media.db.seeding").exists())

    def test_existing_vod_dir_is_replaced_not_nested(self):
        old = self.dst_cache / "vod" / self.pkg_digest
        old.mkdir(parents=True)
        (old / "stale").write_text("x")
        self.run_seed()
        self.assertFalse((old / "stale").exists())
        self.assertFalse((old / self.pkg_digest).exists())

    def test_records_rollout_decision_per_episode_and_keeps_original(self):
        log = self.root / "cache-audit.jsonl"
        seed_mod.seed(self.src_db, self.dst_db, self.src_cache, self.dst_cache,
                      audit=log, source_release="old", target_release="new")
        events = {e["mediaId"]: e for e in map(json.loads, log.read_text().splitlines())}
        self.assertEqual(events["item1"]["event"], "rollout_carried")
        self.assertEqual(events["item4"]["event"], "rollout_not_carried")
        self.assertIn("incomplete torrent", events["item4"]["reason"])
        self.assertEqual(events["item4"]["details"]["nextRelease"], "new")
        self.assertEqual(events["item4"]["details"]["paths"]["source_path"], "/home/bryce/cache/dl/a.mp4")
        self.assertTrue((self.src_cache / "dl" / "a.mp4").is_file())

    def test_audit_failure_prevents_seed_database_publication(self):
        with self.assertRaises(IsADirectoryError):
            seed_mod.seed(self.src_db, self.dst_db, self.src_cache, self.dst_cache, audit=self.root)
        self.assertFalse(self.dst_db.exists())
        self.assertTrue((self.src_cache / "dl" / "a.mp4").is_file())

    def test_retirement_inventory_includes_uncatalogued_files(self):
        root = self.root / "old"
        (root / "cache").mkdir(parents=True)
        (root / "media").mkdir()
        (root / "cache" / "orphan.mkv").touch()
        import shutil
        shutil.copyfile(self.src_db, root / "media" / "media.db")
        log = self.root / "cache-audit.jsonl"
        inventory(log, "old", root, "new")
        events = list(map(json.loads, log.read_text().splitlines()))
        self.assertTrue(any(e["mediaId"] == "item4" and e["details"]["state"] == "downloading" for e in events))
        self.assertTrue(any(e["event"] == "retiring_cache_path" and e["details"]["path"] == "cache/orphan.mkv" for e in events))
        self.assertTrue((root / "cache" / "orphan.mkv").is_file())


if __name__ == "__main__":
    unittest.main()
