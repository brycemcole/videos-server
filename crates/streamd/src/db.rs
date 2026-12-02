use anyhow::Result;
use rusqlite::{params, Connection, OptionalExtension, Params, Row};
use serde::{Deserialize, Serialize};
use std::path::Path;
use std::sync::{Arc, Mutex, MutexGuard};

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct MediaRecord {
    pub id: String,
    pub media_type: String,
    pub imdb_id: String,
    pub info_hash: String,
    pub file_index: i32,
    pub filename: String,
    pub provider: String,
    pub seeders: i32,
    pub resolution: Option<i32>,
    pub source_path: Option<String>,
    pub mp4_path: Option<String>,
    pub srt_path: Option<String>,
    pub vod_ready: bool,
    pub source_dropped: bool,
    pub state: String,
    pub reason: String,
    pub bytes: i64,
    pub total_bytes: i64,
    pub file_offset: i64,
    pub piece_length: i64,
    pub pinned: bool,
    pub staged_at: i64,
    pub ready_at: Option<i64>,
    pub last_touched_at: Option<i64>,
    pub watched_at: Option<i64>,
    pub evict_at: Option<i64>,
    pub error: Option<String>,
    pub error_at: Option<i64>,
    #[serde(default)]
    pub episode_title_verified: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HistoryEntry {
    pub id: String,
    #[serde(rename = "type")] pub media_type: String,
    pub name: Option<String>,
    pub providers: Vec<String>,
    pub opens: i64,
    #[serde(rename = "firstAt")] pub first_at: i64,
    #[serde(rename = "lastAt")] pub last_at: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MyListItem {
    #[serde(rename = "type")] pub media_type: String,
    pub id: String,
    pub name: String,
    pub poster: Option<String>,
    #[serde(rename = "addedAt")] pub added_at: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProgressEntry {
    #[serde(rename = "type")] pub media_type: String,
    pub id: String,
    pub show_id: String,
    pub position: f64,
    pub duration: f64,
    pub watched: bool,
    pub reset: bool,
    pub updated_at: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct IncidentRecord {
    pub id: String,
    pub fingerprint: String,
    pub source: String,
    pub diagnostic_id: String,
    pub code: String,
    pub message: String,
    pub media_type: Option<String>,
    pub media_id: Option<String>,
    pub platform: Option<String>,
    #[serde(skip_serializing)] pub payload_json: String,
    pub status: String,
    pub created_at: i64,
    pub dispatched_at: Option<i64>,
    pub resolved_at: Option<i64>,
}

#[derive(Clone)]
pub struct Db {
    conn: Arc<Mutex<Connection>>,
    media: Arc<Mutex<Connection>>,
}

pub fn now_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

/// Runs blocking SQLite or filesystem work without stalling a Tokio worker.
/// Falls back to running inline on current-thread runtimes and outside a runtime.
pub fn blocking<R>(f: impl FnOnce() -> R) -> R {
    match tokio::runtime::Handle::try_current() {
        Ok(h) if h.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread => tokio::task::block_in_place(f),
        _ => f(),
    }
}

fn lock(m: &Mutex<Connection>) -> MutexGuard<'_, Connection> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

fn query_vec<T, P: Params>(db: &Mutex<Connection>, sql: &str, p: P, f: impl FnMut(&Row<'_>) -> rusqlite::Result<T>) -> Vec<T> {
    let c = lock(db);
    let Ok(mut stmt) = c.prepare(sql) else { return vec![] };
    stmt.query_map(p, f).ok().map(|it| it.flatten().collect()).unwrap_or_default()
}

fn map_progress(r: &Row<'_>) -> rusqlite::Result<ProgressEntry> {
    Ok(ProgressEntry {
        id: r.get(0)?, media_type: r.get(1)?, show_id: r.get(2)?, position: r.get(3)?, duration: r.get(4)?,
        watched: r.get::<_, i32>(5)? != 0, reset: r.get::<_, i32>(6)? != 0, updated_at: r.get(7)?,
    })
}

const PRAGMAS: &str = "PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL; PRAGMA busy_timeout=5000; PRAGMA temp_store=MEMORY; PRAGMA foreign_keys=ON;";

const MEDIA_SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS media_items (
    id TEXT PRIMARY KEY, media_type TEXT NOT NULL, imdb_id TEXT NOT NULL, info_hash TEXT NOT NULL,
    file_index INTEGER NOT NULL, filename TEXT NOT NULL DEFAULT '', provider TEXT NOT NULL DEFAULT '',
    seeders INTEGER NOT NULL DEFAULT 0, resolution INTEGER, source_path TEXT, mp4_path TEXT,
    srt_path TEXT, srt_lang TEXT, vod_dir TEXT, vod_ready INTEGER NOT NULL DEFAULT 0,
    source_dropped INTEGER NOT NULL DEFAULT 0, verified_audio TEXT, state TEXT NOT NULL,
    reason TEXT NOT NULL DEFAULT 'predict', bytes INTEGER NOT NULL DEFAULT 0,
    total_bytes INTEGER NOT NULL DEFAULT 0, file_offset INTEGER NOT NULL DEFAULT 0,
    piece_length INTEGER NOT NULL DEFAULT 0, pinned INTEGER NOT NULL DEFAULT 0, pin_rank INTEGER,
    staged_at INTEGER NOT NULL, ready_at INTEGER, last_touched_at INTEGER, watched_at INTEGER,
    evict_at INTEGER, error TEXT, error_at INTEGER, probe_json TEXT
);
CREATE INDEX IF NOT EXISTS idx_media_hash ON media_items(info_hash);
CREATE INDEX IF NOT EXISTS idx_media_imdb ON media_items(imdb_id);
CREATE TABLE IF NOT EXISTS source_failures (info_hash TEXT PRIMARY KEY, until_ms INTEGER NOT NULL, reason TEXT NOT NULL DEFAULT '');";

const STATE_SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS search_cache (cache_key TEXT PRIMARY KEY, payload_json TEXT NOT NULL, fetched_at INTEGER NOT NULL, expires_at INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS cinemeta_cache (cache_key TEXT PRIMARY KEY, payload_json TEXT NOT NULL, fetched_at INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS history (id TEXT PRIMARY KEY, media_type TEXT NOT NULL, name TEXT, providers_json TEXT NOT NULL DEFAULT '[]', opens INTEGER NOT NULL DEFAULT 1, first_at INTEGER NOT NULL, last_at INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS mylist_items (id TEXT PRIMARY KEY, media_type TEXT NOT NULL, name TEXT NOT NULL, poster TEXT, added_at INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS app_mylist_snapshot (id INTEGER PRIMARY KEY CHECK (id = 1), revision INTEGER NOT NULL, items TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS mylist_progress (id TEXT PRIMARY KEY, media_type TEXT NOT NULL, show_id TEXT NOT NULL, position REAL NOT NULL DEFAULT 0, duration REAL NOT NULL DEFAULT 0, watched INTEGER NOT NULL DEFAULT 0, reset_flag INTEGER NOT NULL DEFAULT 0, updated_at INTEGER NOT NULL);
CREATE INDEX IF NOT EXISTS idx_progress_show ON mylist_progress(show_id);
CREATE TABLE IF NOT EXISTS incidents (id TEXT PRIMARY KEY, fingerprint TEXT NOT NULL, source TEXT NOT NULL, diagnostic_id TEXT NOT NULL, code TEXT NOT NULL, message TEXT NOT NULL, media_type TEXT, media_id TEXT, platform TEXT, payload_json TEXT NOT NULL, status TEXT NOT NULL, created_at INTEGER NOT NULL, dispatched_at INTEGER, resolved_at INTEGER);
CREATE INDEX IF NOT EXISTS idx_incidents_created ON incidents(created_at DESC);";

impl Db {
    pub fn open(state_dir: &Path, media_state_dir: Option<&Path>) -> Result<Self> {
        let open_conn = |dir: &Path, file: &str| -> Result<Arc<Mutex<Connection>>> {
            std::fs::create_dir_all(dir)?;
            let c = Connection::open(dir.join(file))?;
            c.execute_batch(PRAGMAS)?;
            Ok(Arc::new(Mutex::new(c)))
        };
        let conn = open_conn(state_dir, "videos.db")?;
        let media = match media_state_dir {
            Some(dir) => open_conn(dir, "media.db")?,
            None => conn.clone(),
        };
        {
            let m = lock(&media);
            m.execute_batch(MEDIA_SCHEMA)?;
            let has_col: bool = m.query_row("SELECT EXISTS(SELECT 1 FROM pragma_table_info('media_items') WHERE name='episode_title_verified')", [], |r| r.get(0))?;
            if !has_col { m.execute("ALTER TABLE media_items ADD COLUMN episode_title_verified INTEGER NOT NULL DEFAULT 0", [])?; }
        }
        lock(&conn).execute_batch(STATE_SCHEMA)?;
        Ok(Self { conn, media })
    }

    pub fn upsert_media(&self, r: &MediaRecord) -> Result<()> {
        blocking(|| lock(&self.media).execute(
            "INSERT INTO media_items (
                id, media_type, imdb_id, info_hash, file_index, filename, provider, seeders, resolution,
                source_path, mp4_path, srt_path, vod_ready, source_dropped, state, reason, bytes, total_bytes,
                file_offset, piece_length, pinned, staged_at, ready_at, last_touched_at, watched_at, evict_at,
                error, error_at, episode_title_verified
             ) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17,?18,?19,?20,?21,?22,?23,?24,?25,?26,?27,?28,?29)
             ON CONFLICT(id) DO UPDATE SET
                info_hash=excluded.info_hash, file_index=excluded.file_index, filename=excluded.filename,
                provider=excluded.provider, seeders=excluded.seeders, resolution=excluded.resolution,
                source_path=excluded.source_path, mp4_path=excluded.mp4_path, srt_path=excluded.srt_path,
                vod_ready=excluded.vod_ready, source_dropped=excluded.source_dropped, state=excluded.state,
                reason=excluded.reason, bytes=excluded.bytes, total_bytes=excluded.total_bytes,
                file_offset=excluded.file_offset, piece_length=excluded.piece_length, pinned=excluded.pinned,
                staged_at=excluded.staged_at, ready_at=excluded.ready_at, last_touched_at=excluded.last_touched_at,
                watched_at=excluded.watched_at, evict_at=excluded.evict_at, error=excluded.error,
                error_at=excluded.error_at, episode_title_verified=excluded.episode_title_verified",
            params![
                r.id, r.media_type, r.imdb_id, r.info_hash, r.file_index, r.filename, r.provider, r.seeders,
                r.resolution, r.source_path, r.mp4_path, r.srt_path, r.vod_ready as i32, r.source_dropped as i32,
                r.state, r.reason, r.bytes, r.total_bytes, r.file_offset, r.piece_length, r.pinned as i32,
                r.staged_at, r.ready_at, r.last_touched_at, r.watched_at, r.evict_at, r.error, r.error_at,
                r.episode_title_verified
            ],
        ))?;
        Ok(())
    }

    pub fn delete_media(&self, id: &str) -> Result<()> {
        blocking(|| lock(&self.media).execute("DELETE FROM media_items WHERE id = ?1", params![id]))?;
        Ok(())
    }

    pub fn list_media(&self) -> Vec<MediaRecord> {
        query_vec(&self.media,
            "SELECT id, media_type, imdb_id, info_hash, file_index, filename, provider, seeders, resolution,
                    source_path, mp4_path, srt_path, vod_ready, source_dropped, state, reason, bytes, total_bytes,
                    file_offset, piece_length, pinned, staged_at, ready_at, last_touched_at, watched_at, evict_at,
                    error, error_at, episode_title_verified
             FROM media_items ORDER BY staged_at DESC", [], |r| Ok(MediaRecord {
                id: r.get(0)?, media_type: r.get(1)?, imdb_id: r.get(2)?, info_hash: r.get(3)?,
                file_index: r.get(4)?, filename: r.get(5)?, provider: r.get(6)?, seeders: r.get(7)?,
                resolution: r.get(8)?, source_path: r.get(9)?, mp4_path: r.get(10)?, srt_path: r.get(11)?,
                vod_ready: r.get::<_, i32>(12)? != 0, source_dropped: r.get::<_, i32>(13)? != 0,
                state: r.get(14)?, reason: r.get(15)?, bytes: r.get(16)?, total_bytes: r.get(17)?,
                file_offset: r.get(18)?, piece_length: r.get(19)?, pinned: r.get::<_, i32>(20)? != 0,
                staged_at: r.get(21)?, ready_at: r.get(22)?, last_touched_at: r.get(23)?, watched_at: r.get(24)?,
                evict_at: r.get(25)?, error: r.get(26)?, error_at: r.get(27)?, episode_title_verified: r.get(28)?,
            }))
    }

    pub fn set_source_failure(&self, info_hash: &str, until_ms: i64, reason: &str) {
        let _ = lock(&self.media).execute(
            "INSERT OR REPLACE INTO source_failures (info_hash, until_ms, reason) VALUES (?1, ?2, ?3)",
            params![info_hash, until_ms, reason],
        );
    }

    pub fn list_active_failures(&self, now: i64) -> Vec<(String, i64, String)> {
        let _ = lock(&self.media).execute("DELETE FROM source_failures WHERE until_ms <= ?1", params![now]);
        query_vec(&self.media, "SELECT info_hash, until_ms, reason FROM source_failures", [], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
    }

    pub fn get_search_cache(&self, key: &str, now: i64) -> Option<(String, bool)> {
        lock(&self.conn)
            .query_row("SELECT payload_json, expires_at FROM search_cache WHERE cache_key = ?1", params![key], |r| Ok((r.get(0)?, r.get::<_, i64>(1)? > now)))
            .optional().ok().flatten()
    }

    pub fn put_search_cache(&self, key: &str, payload: &str, now: i64, ttl_ms: i64) {
        blocking(|| {
        let c = lock(&self.conn);
        let _ = c.execute("INSERT OR REPLACE INTO search_cache VALUES (?1,?2,?3,?4)", params![key, payload, now, now + ttl_ms]);
        let _ = c.execute("DELETE FROM search_cache WHERE cache_key NOT IN (SELECT cache_key FROM search_cache ORDER BY fetched_at DESC LIMIT 2000)", []);
        })
    }

    pub fn get_cinemeta(&self, key: &str) -> Option<(String, i64)> {
        lock(&self.conn)
            .query_row("SELECT payload_json, fetched_at FROM cinemeta_cache WHERE cache_key = ?1", params![key], |r| Ok((r.get(0)?, r.get(1)?)))
            .optional().ok().flatten()
    }

    pub fn put_cinemeta(&self, key: &str, payload: &str, fetched_at: i64) {
        blocking(|| {
        let c = lock(&self.conn);
        let _ = c.execute("INSERT OR REPLACE INTO cinemeta_cache VALUES (?1,?2,?3)", params![key, payload, fetched_at]);
        let _ = c.execute("DELETE FROM cinemeta_cache WHERE cache_key NOT IN (SELECT cache_key FROM cinemeta_cache ORDER BY fetched_at DESC LIMIT 1000)", []);
        })
    }

    pub fn record_history(&self, media_type: &str, id: &str, name: Option<&str>, provider: Option<&str>) {
        let now = now_ms();
        let c = lock(&self.conn);
        let ex: Option<(Option<String>, String, i64, i64)> = c
            .query_row("SELECT name, providers_json, opens, first_at FROM history WHERE id = ?1", params![id], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))
            .optional().ok().flatten();
        let (final_name, provs, opens, first_at): (Option<String>, Vec<String>, i64, i64) = match ex {
            Some((on, pj, oo, f)) => (name.map(str::to_string).or(on), provider.map(|p| vec![p.to_string()]).unwrap_or_else(|| serde_json::from_str(&pj).unwrap_or_default()), oo + 1, f),
            None => (name.map(str::to_string), provider.map(|p| vec![p.to_string()]).unwrap_or_default(), 1, now),
        };
        let pj = serde_json::to_string(&provs).unwrap_or_else(|_| "[]".into());
        let _ = c.execute("INSERT OR REPLACE INTO history VALUES (?1,?2,?3,?4,?5,?6,?7)", params![id, media_type, final_name, pj, opens, first_at, now]);
    }

    pub fn list_history(&self, limit: usize) -> Vec<HistoryEntry> {
        query_vec(&self.conn, "SELECT id, media_type, name, providers_json, opens, first_at, last_at FROM history ORDER BY last_at DESC LIMIT ?1", params![limit as i64], |r| Ok(HistoryEntry {
            id: r.get(0)?, media_type: r.get(1)?, name: r.get(2)?,
            providers: serde_json::from_str(&r.get::<_, String>(3)?).unwrap_or_default(),
            opens: r.get(4)?, first_at: r.get(5)?, last_at: r.get(6)?,
        }))
    }

    pub fn known_torrents(&self, imdb_id: &str) -> Vec<(String, String, Option<i32>)> {
        query_vec(&self.media, "SELECT DISTINCT lower(info_hash), provider, resolution FROM media_items WHERE imdb_id = ?1 AND info_hash != ''", params![imdb_id], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
    }

    pub fn provider_affinity(&self, imdb_id: &str) -> Vec<String> {
        lock(&self.conn)
            .query_row("SELECT providers_json FROM history WHERE (id = ?1 OR id LIKE ?2) AND providers_json != '[]' ORDER BY last_at DESC LIMIT 1", params![imdb_id, format!("{imdb_id}:%")], |r| r.get::<_, String>(0))
            .optional().ok().flatten().and_then(|s| serde_json::from_str(&s).ok()).unwrap_or_default()
    }

    pub fn has_mylist(&self, show_id: &str) -> bool {
        lock(&self.conn).query_row("SELECT 1 FROM mylist_items WHERE id = ?1", params![show_id], |_| Ok(true)).optional().ok().flatten().unwrap_or(false)
    }

    pub fn replace_app_mylist(&self, revision: i64, items: &[MyListItem]) -> Result<bool> {
        let writes = lock(&self.conn).execute(
            "INSERT INTO app_mylist_snapshot(id, revision, items) VALUES (1, ?1, ?2)
             ON CONFLICT(id) DO UPDATE SET revision = excluded.revision, items = excluded.items
             WHERE excluded.revision >= app_mylist_snapshot.revision
               AND (excluded.revision > app_mylist_snapshot.revision OR excluded.items <> app_mylist_snapshot.items)",
            params![revision, serde_json::to_string(items)?],
        )?;
        Ok(writes > 0)
    }

    pub fn list_mylist_for_prefetch(&self) -> Vec<MyListItem> {
        let snapshot = {
            let conn = lock(&self.conn);
            conn.query_row("SELECT items FROM app_mylist_snapshot WHERE id = 1", [], |r| r.get::<_, String>(0))
                .optional().ok().flatten()
        }; // Release the connection before the fallback tries to lock it again.
        snapshot.and_then(|s| serde_json::from_str(&s).ok())
            .unwrap_or_else(|| self.list_mylist())
    }

    pub fn list_mylist(&self) -> Vec<MyListItem> {
        query_vec(&self.conn, "SELECT id, media_type, name, poster, added_at FROM mylist_items ORDER BY added_at DESC", [], |r| Ok(MyListItem {
            id: r.get(0)?, media_type: r.get(1)?, name: r.get(2)?, poster: r.get(3)?, added_at: r.get(4)?,
        }))
    }

    pub fn progress_for_show(&self, show_id: &str) -> Vec<ProgressEntry> {
        query_vec(&self.conn, "SELECT id, media_type, show_id, position, duration, watched, reset_flag, updated_at FROM mylist_progress WHERE show_id = ?1 ORDER BY updated_at DESC", params![show_id], map_progress)
    }

    pub fn all_progress(&self) -> Vec<ProgressEntry> {
        query_vec(&self.conn, "SELECT id, media_type, show_id, position, duration, watched, reset_flag, updated_at FROM mylist_progress ORDER BY updated_at DESC", [], map_progress)
    }

    pub fn insert_incident(&self, r: &IncidentRecord) -> Result<()> {
        let c = lock(&self.conn);
        c.execute(
            "INSERT OR REPLACE INTO incidents VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14)",
            params![r.id, r.fingerprint, r.source, r.diagnostic_id, r.code, r.message, r.media_type, r.media_id, r.platform, r.payload_json, r.status, r.created_at, r.dispatched_at, r.resolved_at],
        )?;
        let _ = c.execute("DELETE FROM incidents WHERE id NOT IN (SELECT id FROM incidents ORDER BY created_at DESC LIMIT 200)", []);
        Ok(())
    }

    pub fn resolve_incident(&self, id: &str, now: i64) -> bool {
        lock(&self.conn).execute("UPDATE incidents SET status='resolved', resolved_at=?2 WHERE id=?1", params![id, now]).is_ok_and(|n| n > 0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp(tag: &str) -> std::path::PathBuf {
        std::env::temp_dir().join(format!("streamd-db-{tag}-{}-{}", std::process::id(), now_ms()))
    }

    fn rec(id: &str, imdb: &str, hash: &str) -> MediaRecord {
        MediaRecord { id: id.into(), media_type: "movie".into(), imdb_id: imdb.into(), info_hash: hash.into(), provider: "P".into(), resolution: Some(1080), state: "complete".into(), staged_at: 1, ..Default::default() }
    }

    #[test]
    fn known_torrents_reads_the_media_database() {
        let (state, media) = (temp("state"), temp("media"));
        let db = Db::open(&state, Some(&media)).unwrap();
        db.upsert_media(&rec("movie:tt1", "tt1", "ABCDEF")).unwrap();
        db.upsert_media(&rec("movie:tt2", "tt2", "123456")).unwrap();
        assert_eq!(db.known_torrents("tt1"), vec![("abcdef".to_string(), "P".to_string(), Some(1080))]);
        assert!(db.known_torrents("tt3").is_empty());
        let _ = (std::fs::remove_dir_all(state), std::fs::remove_dir_all(media));
    }

    #[test]
    fn known_torrents_works_with_a_single_shared_database() {
        let dir = temp("single");
        let db = Db::open(&dir, None).unwrap();
        db.upsert_media(&rec("movie:tt1", "tt1", "aa")).unwrap();
        assert_eq!(db.known_torrents("tt1").len(), 1);
        let _ = std::fs::remove_dir_all(dir);
    }

    fn prefetch_with_deadline(db: Db) -> Vec<MyListItem> {
        let (send, recv) = std::sync::mpsc::channel();
        std::thread::spawn(move || { let _ = send.send(db.list_mylist_for_prefetch()); });
        recv.recv_timeout(std::time::Duration::from_secs(2))
            .expect("prefetch must not deadlock when reading the legacy My List")
    }

    fn db_with_legacy_mylist(dir: &Path) -> Db {
        let db = Db::open(dir, None).unwrap();
        lock(&db.conn).execute(
            "INSERT INTO mylist_items VALUES ('tt123', 'movie', 'Legacy item', NULL, 42)", [],
        ).unwrap();
        db
    }

    #[test]
    fn prefetch_uses_legacy_mylist_when_snapshot_is_missing() {
        let dir = temp("prefetch-missing");
        let items = prefetch_with_deadline(db_with_legacy_mylist(&dir));
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].id, "tt123");
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn prefetch_uses_legacy_mylist_when_snapshot_is_malformed() {
        let dir = temp("prefetch-malformed");
        let db = db_with_legacy_mylist(&dir);
        lock(&db.conn).execute(
            "INSERT INTO app_mylist_snapshot VALUES (1, 1, ?1)", ["{malformed"],
        ).unwrap();
        let items = prefetch_with_deadline(db);
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].id, "tt123");
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn prefetch_respects_a_valid_empty_snapshot() {
        let dir = temp("prefetch-empty");
        let db = db_with_legacy_mylist(&dir);
        db.replace_app_mylist(1, &[]).unwrap();
        assert!(prefetch_with_deadline(db).is_empty());
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn poisoned_connection_lock_does_not_panic() {
        let dir = temp("poison");
        let db = Db::open(&dir, None).unwrap();
        let conn = db.conn.clone();
        let _ = std::thread::spawn(move || { let _g = conn.lock().unwrap(); panic!("poison"); }).join();
        db.upsert_media(&rec("movie:tt1", "tt1", "aa")).unwrap();
        assert_eq!(db.list_media().len(), 1);
        let _ = std::fs::remove_dir_all(dir);
    }
}
