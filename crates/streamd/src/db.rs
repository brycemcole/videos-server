use anyhow::Result;
use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use std::path::Path;
use std::sync::{Arc, Mutex};
use tracing::{info, warn};

#[derive(Debug, Clone, Serialize, Deserialize)]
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
    pub srt_lang: Option<String>,
    pub vod_dir: Option<String>,
    pub vod_ready: bool,
    pub source_dropped: bool,
    pub verified_audio: Option<String>,
    pub state: String,
    pub reason: String,
    pub bytes: i64,
    pub total_bytes: i64,
    pub file_offset: i64,
    pub piece_length: i64,
    pub pinned: bool,
    pub pin_rank: Option<i32>,
    pub staged_at: i64,
    pub ready_at: Option<i64>,
    pub last_touched_at: Option<i64>,
    pub watched_at: Option<i64>,
    pub evict_at: Option<i64>,
    pub error: Option<String>,
    pub error_at: Option<i64>,
    pub probe_json: Option<String>,
    #[serde(default)]
    pub episode_title_verified: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HistoryEntry {
    pub id: String,
    #[serde(rename = "type")]
    pub media_type: String,
    pub name: Option<String>,
    pub providers: Vec<String>,
    pub opens: i64,
    #[serde(rename = "firstAt")]
    pub first_at: i64,
    #[serde(rename = "lastAt")]
    pub last_at: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MyListItem {
    #[serde(rename = "type")]
    pub media_type: String,
    pub id: String,
    pub name: String,
    pub poster: Option<String>,
    #[serde(rename = "addedAt")]
    pub added_at: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProgressEntry {
    #[serde(rename = "type")]
    pub media_type: String,
    pub id: String,
    #[serde(rename = "showId")]
    pub show_id: String,
    pub position: f64,
    pub duration: f64,
    pub watched: bool,
    pub reset: bool,
    #[serde(rename = "updatedAt")]
    pub updated_at: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProfileItem {
    pub id: String,
    pub name: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IncidentRecord {
    pub id: String,
    pub fingerprint: String,
    pub source: String,
    #[serde(rename = "diagnosticId")]
    pub diagnostic_id: String,
    pub code: String,
    pub message: String,
    #[serde(rename = "mediaType")]
    pub media_type: Option<String>,
    #[serde(rename = "mediaId")]
    pub media_id: Option<String>,
    pub platform: Option<String>,
    #[serde(skip_serializing)]
    pub payload_json: String,
    pub status: String,
    #[serde(rename = "createdAt")]
    pub created_at: i64,
    #[serde(rename = "dispatchedAt")]
    pub dispatched_at: Option<i64>,
    #[serde(rename = "resolvedAt")]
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

impl Db {
    pub fn open(state_dir: &Path, media_state_dir: Option<&Path>) -> Result<Self> {
        std::fs::create_dir_all(state_dir)?;
        let path = state_dir.join("videos.db");
        let conn = Connection::open(path)?;
        let pragmas = "PRAGMA journal_mode = WAL;
             PRAGMA synchronous = NORMAL;
             PRAGMA busy_timeout = 5000;
             PRAGMA temp_store = MEMORY;
             PRAGMA foreign_keys = ON;";
        conn.execute_batch(pragmas)?;
        let conn = Arc::new(Mutex::new(conn));

        let media = if let Some(dir) = media_state_dir {
            std::fs::create_dir_all(dir)?;
            let media = Connection::open(dir.join("media.db"))?;
            media.execute_batch(pragmas)?;
            Arc::new(Mutex::new(media))
        } else {
            conn.clone()
        };
        media.lock().unwrap().execute_batch(
            "CREATE TABLE IF NOT EXISTS media_items (
                 id TEXT PRIMARY KEY,
                 media_type TEXT NOT NULL,
                 imdb_id TEXT NOT NULL,
                 info_hash TEXT NOT NULL,
                 file_index INTEGER NOT NULL,
                 filename TEXT NOT NULL DEFAULT '',
                 provider TEXT NOT NULL DEFAULT '',
                 seeders INTEGER NOT NULL DEFAULT 0,
                 resolution INTEGER,
                 source_path TEXT,
                 mp4_path TEXT,
                 srt_path TEXT,
                 srt_lang TEXT,
                 vod_dir TEXT,
                 vod_ready INTEGER NOT NULL DEFAULT 0,
                 source_dropped INTEGER NOT NULL DEFAULT 0,
                 verified_audio TEXT,
                 state TEXT NOT NULL,
                 reason TEXT NOT NULL DEFAULT 'predict',
                 bytes INTEGER NOT NULL DEFAULT 0,
                 total_bytes INTEGER NOT NULL DEFAULT 0,
                 file_offset INTEGER NOT NULL DEFAULT 0,
                 piece_length INTEGER NOT NULL DEFAULT 0,
                 pinned INTEGER NOT NULL DEFAULT 0,
                 pin_rank INTEGER,
                 staged_at INTEGER NOT NULL,
                 ready_at INTEGER,
                 last_touched_at INTEGER,
                 watched_at INTEGER,
                 evict_at INTEGER,
                 error TEXT,
                 error_at INTEGER,
                 probe_json TEXT
             );
             CREATE INDEX IF NOT EXISTS idx_media_hash ON media_items(info_hash);
             CREATE INDEX IF NOT EXISTS idx_media_imdb ON media_items(imdb_id);

             CREATE TABLE IF NOT EXISTS media_aliases (
                 alias TEXT PRIMARY KEY,
                 target TEXT NOT NULL
             );

             CREATE TABLE IF NOT EXISTS source_failures (
                 info_hash TEXT PRIMARY KEY,
                 until_ms INTEGER NOT NULL,
                 reason TEXT NOT NULL DEFAULT ''
             );",
        )?;

        {
            let media = media.lock().unwrap();
            let has_column: bool = media.query_row(
                "SELECT EXISTS(SELECT 1 FROM pragma_table_info('media_items') WHERE name = 'episode_title_verified')",
                [],
                |row| row.get(0),
            )?;
            if !has_column {
                media.execute(
                    "ALTER TABLE media_items ADD COLUMN episode_title_verified INTEGER NOT NULL DEFAULT 0",
                    [],
                )?;
            }
        }

        conn.lock().unwrap().execute_batch(
            "CREATE TABLE IF NOT EXISTS search_cache (
                 cache_key TEXT PRIMARY KEY,
                 payload_json TEXT NOT NULL,
                 fetched_at INTEGER NOT NULL,
                 expires_at INTEGER NOT NULL
             );

             CREATE TABLE IF NOT EXISTS cinemeta_cache (
                 cache_key TEXT PRIMARY KEY,
                 payload_json TEXT NOT NULL,
                 fetched_at INTEGER NOT NULL
             );

             CREATE TABLE IF NOT EXISTS history (
                 id TEXT PRIMARY KEY,
                 media_type TEXT NOT NULL,
                 name TEXT,
                 providers_json TEXT NOT NULL DEFAULT '[]',
                 opens INTEGER NOT NULL DEFAULT 1,
                 first_at INTEGER NOT NULL,
                 last_at INTEGER NOT NULL
             );

             CREATE TABLE IF NOT EXISTS mylist_items (
                 id TEXT PRIMARY KEY,
                 media_type TEXT NOT NULL,
                 name TEXT NOT NULL,
                 poster TEXT,
                 added_at INTEGER NOT NULL
             );

             CREATE TABLE IF NOT EXISTS app_mylist_snapshot (
                 id INTEGER PRIMARY KEY CHECK (id = 1),
                 revision INTEGER NOT NULL,
                 items TEXT NOT NULL
             );

             CREATE TABLE IF NOT EXISTS mylist_progress (
                 id TEXT PRIMARY KEY,
                 media_type TEXT NOT NULL,
                 show_id TEXT NOT NULL,
                 position REAL NOT NULL DEFAULT 0,
                 duration REAL NOT NULL DEFAULT 0,
                 watched INTEGER NOT NULL DEFAULT 0,
                 reset_flag INTEGER NOT NULL DEFAULT 0,
                 updated_at INTEGER NOT NULL
             );
             CREATE INDEX IF NOT EXISTS idx_progress_show ON mylist_progress(show_id);

             CREATE TABLE IF NOT EXISTS profiles (
                 id TEXT PRIMARY KEY,
                 name TEXT NOT NULL
             );

             CREATE TABLE IF NOT EXISTS kv_meta (
                 k TEXT PRIMARY KEY,
                 v TEXT NOT NULL
             );

             CREATE TABLE IF NOT EXISTS incidents (
                 id TEXT PRIMARY KEY,
                 fingerprint TEXT NOT NULL,
                 source TEXT NOT NULL,
                 diagnostic_id TEXT NOT NULL,
                 code TEXT NOT NULL,
                 message TEXT NOT NULL,
                 media_type TEXT,
                 media_id TEXT,
                 platform TEXT,
                 payload_json TEXT NOT NULL,
                 status TEXT NOT NULL,
                 created_at INTEGER NOT NULL,
                 dispatched_at INTEGER,
                 resolved_at INTEGER
             );
             CREATE INDEX IF NOT EXISTS idx_incidents_created ON incidents(created_at DESC);
            ",
        )?;

        conn.lock().unwrap().execute(
            "INSERT OR IGNORE INTO profiles (id, name) VALUES ('default', 'Home')",
            [],
        )?;

        Ok(Self { conn, media })
    }

    /// One-time migration from legacy Node JSON files on /srv/wd-passport/stremio-cache.
    pub fn migrate_legacy_if_needed(&self, cache_dir: &Path) {
        let done: Option<String> = {
            let c = self.conn.lock().unwrap();
            c.query_row("SELECT v FROM kv_meta WHERE k = 'legacy_migrated_v1'", [], |r| r.get(0))
                .optional()
                .ok()
                .flatten()
        };
        if done.is_some() {
            return;
        }

        let mut migrated_items = 0usize;
        let cache_json = cache_dir.join("cache.json");
        if let Ok(text) = std::fs::read_to_string(&cache_json) {
            if let Ok(val) = serde_json::from_str::<serde_json::Value>(&text) {
                let items = val.get("items").and_then(|v| v.as_object()).or_else(|| val.as_object());
                if let Some(map) = items {
                    for (id, rec) in map {
                        let state = rec.get("state").and_then(|v| v.as_str()).unwrap_or("");
                        if state != "complete" {
                            continue;
                        }
                        let media_type = rec.get("type").and_then(|v| v.as_str()).unwrap_or("series").to_string();
                        let imdb_id = rec.get("imdbId").and_then(|v| v.as_str())
                            .map(str::to_string)
                            .unwrap_or_else(|| id.split(':').nth(1).unwrap_or("").to_string());
                        let info_hash = rec.get("infoHash").and_then(|v| v.as_str()).unwrap_or("").to_lowercase();
                        let file_index = rec.get("fileIndex").and_then(|v| v.as_i64()).unwrap_or(0) as i32;
                        let source_path = rec.get("path").and_then(|v| v.as_str()).map(str::to_string);
                        let mp4_path = rec.get("mp4").and_then(|v| v.as_str()).map(str::to_string);
                        let valid_source = source_path.as_deref().map(|p| Path::new(p).exists()).unwrap_or(false);
                        let valid_mp4 = mp4_path.as_deref().map(|p| Path::new(p).exists()).unwrap_or(false);
                        if !valid_source && !valid_mp4 {
                            continue;
                        }
                        let record = MediaRecord {
                            id: id.clone(),
                            media_type,
                            imdb_id,
                            info_hash,
                            file_index,
                            filename: rec.get("filename").and_then(|v| v.as_str()).unwrap_or("").to_string(),
                            provider: rec.get("provider").and_then(|v| v.as_str()).unwrap_or("").to_string(),
                            seeders: rec.get("seeders").and_then(|v| v.as_i64()).unwrap_or(0) as i32,
                            resolution: rec.get("resolution").and_then(|v| v.as_i64()).map(|n| n as i32),
                            source_path: if valid_source { source_path } else { mp4_path.clone() },
                            mp4_path: if valid_mp4 { mp4_path } else { None },
                            srt_path: rec.get("subtitles").and_then(|v| v.as_str()).filter(|p| Path::new(p).exists()).map(str::to_string),
                            srt_lang: rec.get("subtitleLang").and_then(|v| v.as_str()).map(str::to_string),
                            vod_dir: None,
                            vod_ready: false,
                            source_dropped: rec.get("sourceDropped").and_then(|v| v.as_bool()).unwrap_or(false),
                            verified_audio: rec.get("verifiedAudio").and_then(|v| v.as_str()).map(str::to_string),
                            state: "complete".to_string(),
                            reason: rec.get("reason").and_then(|v| v.as_str()).unwrap_or("predict").to_string(),
                            bytes: rec.get("bytes").and_then(|v| v.as_i64()).unwrap_or(0),
                            total_bytes: rec.get("totalBytes").and_then(|v| v.as_i64()).unwrap_or(0),
                            file_offset: rec.get("fileOffset").and_then(|v| v.as_i64()).unwrap_or(0),
                            piece_length: rec.get("pieceLength").and_then(|v| v.as_i64()).unwrap_or(0),
                            pinned: rec.get("pinned").and_then(|v| v.as_bool()).unwrap_or(false),
                            pin_rank: rec.get("pinRank").and_then(|v| v.as_i64()).map(|n| n as i32),
                            staged_at: rec.get("stagedAt").and_then(|v| v.as_i64()).unwrap_or_else(now_ms),
                            ready_at: rec.get("readyAt").and_then(|v| v.as_i64()),
                            last_touched_at: rec.get("lastTouchedAt").and_then(|v| v.as_i64()),
                            watched_at: rec.get("watchedAt").and_then(|v| v.as_i64()),
                            evict_at: rec.get("evictAt").and_then(|v| v.as_i64()),
                            error: None,
                            error_at: None,
                            probe_json: None,
                            episode_title_verified: false,
                        };
                        if self.upsert_media(&record).is_ok() {
                            migrated_items += 1;
                        }
                    }
                }
                if let Some(aliases) = val.get("aliases").and_then(|v| v.as_object()) {
                    for (a, t) in aliases {
                        if let Some(ts) = t.as_str() {
                            let _ = self.set_alias(a, ts);
                        }
                    }
                }
            }
        }

        // Migrate history.json
        if let Ok(text) = std::fs::read_to_string(cache_dir.join("history.json")) {
            if let Ok(map) = serde_json::from_str::<serde_json::Map<String, serde_json::Value>>(&text) {
                let c = self.conn.lock().unwrap();
                for (id, v) in map {
                    let t = v.get("type").and_then(|x| x.as_str()).unwrap_or("series");
                    let name = v.get("name").and_then(|x| x.as_str());
                    let provs = v.get("providers").map(|x| x.to_string()).unwrap_or_else(|| "[]".into());
                    let opens = v.get("opens").and_then(|x| x.as_i64()).unwrap_or(1);
                    let first_at = v.get("firstAt").and_then(|x| x.as_i64()).unwrap_or_else(now_ms);
                    let last_at = v.get("lastAt").and_then(|x| x.as_i64()).unwrap_or(first_at);
                    let _ = c.execute(
                        "INSERT OR IGNORE INTO history (id, media_type, name, providers_json, opens, first_at, last_at)
                         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
                        params![id, t, name, provs, opens, first_at, last_at],
                    );
                }
            }
        }

        // Migrate mylist.json
        if let Ok(text) = std::fs::read_to_string(cache_dir.join("mylist.json")) {
            if let Ok(val) = serde_json::from_str::<serde_json::Value>(&text) {
                let c = self.conn.lock().unwrap();
                if let Some(items) = val.get("items").and_then(|x| x.as_object()) {
                    for (id, v) in items {
                        let t = v.get("type").and_then(|x| x.as_str()).unwrap_or("series");
                        let name = v.get("name").and_then(|x| x.as_str()).unwrap_or(id);
                        let poster = v.get("poster").and_then(|x| x.as_str());
                        let added = v.get("addedAt").and_then(|x| x.as_i64()).unwrap_or_else(now_ms);
                        let _ = c.execute(
                            "INSERT OR IGNORE INTO mylist_items (id, media_type, name, poster, added_at)
                             VALUES (?1, ?2, ?3, ?4, ?5)",
                            params![id, t, name, poster, added],
                        );
                    }
                }
                if let Some(prog) = val.get("progress").and_then(|x| x.as_object()) {
                    for (id, v) in prog {
                        let t = v.get("type").and_then(|x| x.as_str()).unwrap_or("series");
                        let show_id = v.get("showId").and_then(|x| x.as_str()).unwrap_or(id.split(':').next().unwrap_or(id));
                        let pos = v.get("position").and_then(|x| x.as_f64()).unwrap_or(0.0);
                        let dur = v.get("duration").and_then(|x| x.as_f64()).unwrap_or(0.0);
                        let watched = v.get("watched").and_then(|x| x.as_bool()).unwrap_or(false) as i32;
                        let reset = v.get("reset").and_then(|x| x.as_bool()).unwrap_or(false) as i32;
                        let updated = v.get("updatedAt").and_then(|x| x.as_i64()).unwrap_or_else(now_ms);
                        let _ = c.execute(
                            "INSERT OR IGNORE INTO mylist_progress (id, media_type, show_id, position, duration, watched, reset_flag, updated_at)
                             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
                            params![id, t, show_id, pos, dur, watched, reset, updated],
                        );
                    }
                }
            }
        }

        // Migrate profiles.json
        if let Ok(text) = std::fs::read_to_string(cache_dir.join("profiles.json")) {
            if let Ok(val) = serde_json::from_str::<serde_json::Value>(&text) {
                if let Some(arr) = val.get("profiles").and_then(|x| x.as_array()) {
                    let c = self.conn.lock().unwrap();
                    for p in arr {
                        if let (Some(id), Some(name)) = (p.get("id").and_then(|x| x.as_str()), p.get("name").and_then(|x| x.as_str())) {
                            let _ = c.execute("INSERT OR IGNORE INTO profiles (id, name) VALUES (?1, ?2)", params![id, name]);
                        }
                    }
                }
            }
        }

        // Migrate cinemeta.json
        if let Ok(text) = std::fs::read_to_string(cache_dir.join("cinemeta.json")) {
            if let Ok(map) = serde_json::from_str::<serde_json::Map<String, serde_json::Value>>(&text) {
                let c = self.conn.lock().unwrap();
                let now = now_ms();
                for (k, v) in map {
                    let _ = c.execute(
                        "INSERT OR IGNORE INTO cinemeta_cache (cache_key, payload_json, fetched_at) VALUES (?1, ?2, ?3)",
                        params![k, v.to_string(), now - 3600_000],
                    );
                }
            }
        }

        let c = self.conn.lock().unwrap();
        if let Err(e) = c.execute(
            "INSERT OR REPLACE INTO kv_meta (k, v) VALUES ('legacy_migrated_v1', ?1)",
            params![now_ms().to_string()],
        ) {
            warn!("failed marking legacy migration: {e}");
        }
        info!("legacy JSON migration complete ({migrated_items} cached media records imported)");
    }

    pub fn upsert_media(&self, r: &MediaRecord) -> Result<()> {
        let c = self.media.lock().unwrap();
        c.execute(
            "INSERT INTO media_items (
                id, media_type, imdb_id, info_hash, file_index, filename, provider, seeders,
                resolution, source_path, mp4_path, srt_path, srt_lang, vod_dir, vod_ready,
                source_dropped, verified_audio, state, reason, bytes, total_bytes, file_offset,
                piece_length, pinned, pin_rank, staged_at, ready_at, last_touched_at,
                watched_at, evict_at, error, error_at, probe_json, episode_title_verified
             ) VALUES (
                ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8,
                ?9, ?10, ?11, ?12, ?13, ?14, ?15,
                ?16, ?17, ?18, ?19, ?20, ?21, ?22,
                ?23, ?24, ?25, ?26, ?27, ?28,
                ?29, ?30, ?31, ?32, ?33, ?34
             )
             ON CONFLICT(id) DO UPDATE SET
                info_hash=excluded.info_hash, file_index=excluded.file_index, filename=excluded.filename,
                provider=excluded.provider, seeders=excluded.seeders, resolution=excluded.resolution,
                source_path=excluded.source_path, mp4_path=excluded.mp4_path, srt_path=excluded.srt_path,
                srt_lang=excluded.srt_lang, vod_dir=excluded.vod_dir, vod_ready=excluded.vod_ready,
                source_dropped=excluded.source_dropped, verified_audio=excluded.verified_audio,
                state=excluded.state, reason=excluded.reason, bytes=excluded.bytes,
                total_bytes=excluded.total_bytes, file_offset=excluded.file_offset,
                piece_length=excluded.piece_length, pinned=excluded.pinned, pin_rank=excluded.pin_rank,
                staged_at=excluded.staged_at, ready_at=excluded.ready_at, last_touched_at=excluded.last_touched_at,
                watched_at=excluded.watched_at, evict_at=excluded.evict_at, error=excluded.error,
                error_at=excluded.error_at, probe_json=excluded.probe_json,
                episode_title_verified=excluded.episode_title_verified",
            params![
                r.id, r.media_type, r.imdb_id, r.info_hash, r.file_index, r.filename, r.provider, r.seeders,
                r.resolution, r.source_path, r.mp4_path, r.srt_path, r.srt_lang, r.vod_dir, r.vod_ready as i32,
                r.source_dropped as i32, r.verified_audio, r.state, r.reason, r.bytes, r.total_bytes, r.file_offset,
                r.piece_length, r.pinned as i32, r.pin_rank, r.staged_at, r.ready_at, r.last_touched_at,
                r.watched_at, r.evict_at, r.error, r.error_at, r.probe_json, r.episode_title_verified
            ],
        )?;
        Ok(())
    }

    pub fn delete_media(&self, id: &str) -> Result<()> {
        let c = self.media.lock().unwrap();
        c.execute("DELETE FROM media_items WHERE id = ?1", params![id])?;
        c.execute("DELETE FROM media_aliases WHERE target = ?1 OR alias = ?1", params![id])?;
        Ok(())
    }

    pub fn list_media(&self) -> Result<Vec<MediaRecord>> {
        let c = self.media.lock().unwrap();
        let mut stmt = c.prepare(
            "SELECT id, media_type, imdb_id, info_hash, file_index, filename, provider, seeders,
                    resolution, source_path, mp4_path, srt_path, srt_lang, vod_dir, vod_ready,
                    source_dropped, verified_audio, state, reason, bytes, total_bytes, file_offset,
                    piece_length, pinned, pin_rank, staged_at, ready_at, last_touched_at,
                    watched_at, evict_at, error, error_at, probe_json, episode_title_verified
             FROM media_items ORDER BY staged_at DESC",
        )?;
        let rows = stmt.query_map([], |row| {
            Ok(MediaRecord {
                id: row.get(0)?,
                media_type: row.get(1)?,
                imdb_id: row.get(2)?,
                info_hash: row.get(3)?,
                file_index: row.get(4)?,
                filename: row.get(5)?,
                provider: row.get(6)?,
                seeders: row.get(7)?,
                resolution: row.get(8)?,
                source_path: row.get(9)?,
                mp4_path: row.get(10)?,
                srt_path: row.get(11)?,
                srt_lang: row.get(12)?,
                vod_dir: row.get(13)?,
                vod_ready: row.get::<_, i32>(14)? != 0,
                source_dropped: row.get::<_, i32>(15)? != 0,
                verified_audio: row.get(16)?,
                state: row.get(17)?,
                reason: row.get(18)?,
                bytes: row.get(19)?,
                total_bytes: row.get(20)?,
                file_offset: row.get(21)?,
                piece_length: row.get(22)?,
                pinned: row.get::<_, i32>(23)? != 0,
                pin_rank: row.get(24)?,
                staged_at: row.get(25)?,
                ready_at: row.get(26)?,
                last_touched_at: row.get(27)?,
                watched_at: row.get(28)?,
                evict_at: row.get(29)?,
                error: row.get(30)?,
                error_at: row.get(31)?,
                probe_json: row.get(32)?,
                episode_title_verified: row.get(33)?,
            })
        })?;
        let mut out = Vec::new();
        for r in rows {
            out.push(r?);
        }
        Ok(out)
    }

    pub fn set_alias(&self, alias: &str, target: &str) -> Result<()> {
        let c = self.media.lock().unwrap();
        c.execute(
            "INSERT OR REPLACE INTO media_aliases (alias, target) VALUES (?1, ?2)",
            params![alias, target],
        )?;
        Ok(())
    }

    pub fn list_aliases(&self) -> Result<Vec<(String, String)>> {
        let c = self.media.lock().unwrap();
        let mut stmt = c.prepare("SELECT alias, target FROM media_aliases")?;
        let rows = stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?;
        Ok(rows.filter_map(|r| r.ok()).collect())
    }

    pub fn delete_alias(&self, alias: &str) -> Result<()> {
        let c = self.media.lock().unwrap();
        c.execute("DELETE FROM media_aliases WHERE alias = ?1", params![alias])?;
        Ok(())
    }

    pub fn set_source_failure(&self, info_hash: &str, until_ms: i64, reason: &str) -> Result<()> {
        let c = self.media.lock().unwrap();
        c.execute(
            "INSERT OR REPLACE INTO source_failures (info_hash, until_ms, reason) VALUES (?1, ?2, ?3)",
            params![info_hash, until_ms, reason],
        )?;
        Ok(())
    }

    pub fn list_active_failures(&self, now: i64) -> Result<Vec<(String, i64, String)>> {
        let c = self.media.lock().unwrap();
        c.execute("DELETE FROM source_failures WHERE until_ms <= ?1", params![now])?;
        let mut stmt = c.prepare("SELECT info_hash, until_ms, reason FROM source_failures")?;
        let rows = stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?;
        Ok(rows.filter_map(|r| r.ok()).collect())
    }

    pub fn get_search_cache(&self, key: &str, now: i64) -> Option<(String, bool)> {
        let c = self.conn.lock().unwrap();
        c.query_row(
            "SELECT payload_json, expires_at FROM search_cache WHERE cache_key = ?1",
            params![key],
            |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?)),
        )
        .optional()
        .ok()
        .flatten()
        .map(|(json, exp)| (json, exp > now))
    }

    pub fn put_search_cache(&self, key: &str, payload: &str, now: i64, ttl_ms: i64) {
        let c = self.conn.lock().unwrap();
        let _ = c.execute(
            "INSERT OR REPLACE INTO search_cache (cache_key, payload_json, fetched_at, expires_at) VALUES (?1, ?2, ?3, ?4)",
            params![key, payload, now, now + ttl_ms],
        );
        let _ = c.execute(
            "DELETE FROM search_cache WHERE cache_key NOT IN (SELECT cache_key FROM search_cache ORDER BY fetched_at DESC LIMIT 2000)",
            [],
        );
    }

    pub fn get_cinemeta(&self, key: &str) -> Option<(String, i64)> {
        let c = self.conn.lock().unwrap();
        c.query_row(
            "SELECT payload_json, fetched_at FROM cinemeta_cache WHERE cache_key = ?1",
            params![key],
            |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?)),
        )
        .optional()
        .ok()
        .flatten()
    }

    pub fn put_cinemeta(&self, key: &str, payload: &str, fetched_at: i64) {
        let c = self.conn.lock().unwrap();
        let _ = c.execute(
            "INSERT OR REPLACE INTO cinemeta_cache (cache_key, payload_json, fetched_at) VALUES (?1, ?2, ?3)",
            params![key, payload, fetched_at],
        );
        let _ = c.execute(
            "DELETE FROM cinemeta_cache WHERE cache_key NOT IN (SELECT cache_key FROM cinemeta_cache ORDER BY fetched_at DESC LIMIT 1000)",
            [],
        );
    }

    pub fn record_history(&self, media_type: &str, id: &str, name: Option<&str>, provider: Option<&str>) -> HistoryEntry {
        let now = now_ms();
        let c = self.conn.lock().unwrap();
        let existing: Option<(Option<String>, String, i64, i64)> = c
            .query_row(
                "SELECT name, providers_json, opens, first_at FROM history WHERE id = ?1",
                params![id],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )
            .optional()
            .ok()
            .flatten();
        let (final_name, providers, opens, first_at) = if let Some((old_name, prov_json, old_opens, first)) = existing {
            let provs = provider
                .map(|p| vec![p.to_string()])
                .unwrap_or_else(|| serde_json::from_str(&prov_json).unwrap_or_default());
            (name.map(str::to_string).or(old_name), provs, old_opens + 1, first)
        } else {
            (name.map(str::to_string), provider.map(|p| vec![p.to_string()]).unwrap_or_default(), 1, now)
        };
        let prov_json = serde_json::to_string(&providers).unwrap_or_else(|_| "[]".into());
        let _ = c.execute(
            "INSERT OR REPLACE INTO history (id, media_type, name, providers_json, opens, first_at, last_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
            params![id, media_type, final_name, prov_json, opens, first_at, now],
        );
        HistoryEntry {
            id: id.to_string(),
            media_type: media_type.to_string(),
            name: final_name,
            providers,
            opens,
            first_at,
            last_at: now,
        }
    }

    pub fn list_history(&self, limit: usize) -> Vec<HistoryEntry> {
        let c = self.conn.lock().unwrap();
        let mut stmt = match c.prepare(
            "SELECT id, media_type, name, providers_json, opens, first_at, last_at
             FROM history ORDER BY last_at DESC LIMIT ?1",
        ) {
            Ok(s) => s,
            Err(_) => return vec![],
        };
        stmt.query_map(params![limit as i64], |r| {
            let prov_json: String = r.get(3)?;
            Ok(HistoryEntry {
                id: r.get(0)?,
                media_type: r.get(1)?,
                name: r.get(2)?,
                providers: serde_json::from_str(&prov_json).unwrap_or_default(),
                opens: r.get(4)?,
                first_at: r.get(5)?,
                last_at: r.get(6)?,
            })
        })
        .ok()
        .map(|it| it.filter_map(|x| x.ok()).collect())
        .unwrap_or_default()
    }

    /// Torrents recorded for a title in the shared database, including ones from earlier
    /// releases whose files live on the fallback library.
    pub fn known_torrents(&self, imdb_id: &str) -> Vec<(String, String, Option<i32>)> {
        let c = self.conn.lock().unwrap();
        let Ok(mut stmt) = c.prepare(
            "SELECT DISTINCT lower(info_hash), provider, resolution FROM media_items
             WHERE imdb_id = ?1 AND info_hash != ''",
        ) else {
            return Vec::new();
        };
        stmt.query_map(params![imdb_id], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
            .map(|rows| rows.flatten().collect())
            .unwrap_or_default()
    }

    pub fn provider_affinity(&self, imdb_id: &str) -> Vec<String> {
        let c = self.conn.lock().unwrap();
        let pattern = format!("{imdb_id}:%");
        c.query_row(
            "SELECT providers_json FROM history WHERE (id = ?1 OR id LIKE ?2) AND providers_json != '[]'
             ORDER BY last_at DESC LIMIT 1",
            params![imdb_id, pattern],
            |r| r.get::<_, String>(0),
        )
        .optional()
        .ok()
        .flatten()
        .and_then(|s| serde_json::from_str(&s).ok())
        .unwrap_or_default()
    }

    pub fn list_profiles(&self) -> Vec<ProfileItem> {
        let c = self.conn.lock().unwrap();
        let mut stmt = match c.prepare("SELECT id, name FROM profiles") {
            Ok(s) => s,
            Err(_) => return vec![ProfileItem { id: "default".into(), name: "Home".into() }],
        };
        stmt.query_map([], |r| Ok(ProfileItem { id: r.get(0)?, name: r.get(1)? }))
            .ok()
            .map(|it| it.filter_map(|x| x.ok()).collect())
            .unwrap_or_default()
    }

    pub fn merge_profiles(&self, items: &[ProfileItem]) -> Result<Vec<ProfileItem>> {
        let c = self.conn.lock().unwrap();
        for p in items {
            c.execute(
                "INSERT OR IGNORE INTO profiles (id, name) VALUES (?1, ?2)",
                params![p.id, p.name.trim()],
            )?;
        }
        drop(c);
        Ok(self.list_profiles())
    }

    pub fn add_mylist(&self, media_type: &str, id: &str, name: &str, poster: Option<&str>) {
        let show_id = id.split(':').next().unwrap_or(id);
        let c = self.conn.lock().unwrap();
        let existing_added: Option<i64> = c
            .query_row("SELECT added_at FROM mylist_items WHERE id = ?1", params![show_id], |r| r.get(0))
            .optional()
            .ok()
            .flatten();
        let _ = c.execute(
            "INSERT OR REPLACE INTO mylist_items (id, media_type, name, poster, added_at)
             VALUES (?1, ?2, ?3, ?4, ?5)",
            params![show_id, media_type, name, poster, existing_added.unwrap_or_else(now_ms)],
        );
    }

    pub fn remove_mylist(&self, id: &str) -> bool {
        let show_id = id.split(':').next().unwrap_or(id);
        let c = self.conn.lock().unwrap();
        c.execute("DELETE FROM mylist_items WHERE id = ?1", params![show_id])
            .map(|n| n > 0)
            .unwrap_or(false)
    }

    pub fn has_mylist(&self, show_id: &str) -> bool {
        let c = self.conn.lock().unwrap();
        c.query_row("SELECT 1 FROM mylist_items WHERE id = ?1", params![show_id], |_| Ok(true))
            .optional()
            .ok()
            .flatten()
            .unwrap_or(false)
    }

    pub fn replace_app_mylist(&self, revision: i64, items: &[MyListItem]) -> Result<bool> {
        let payload = serde_json::to_string(items)?;
        let c = self.conn.lock().unwrap();
        let writes = c.execute(
            "INSERT INTO app_mylist_snapshot(id, revision, items) VALUES (1, ?1, ?2)
             ON CONFLICT(id) DO UPDATE SET revision = excluded.revision, items = excluded.items
             WHERE excluded.revision >= app_mylist_snapshot.revision
               AND (excluded.revision > app_mylist_snapshot.revision OR excluded.items <> app_mylist_snapshot.items)",
            params![revision, payload],
        )?;
        Ok(writes > 0)
    }

    pub fn list_mylist_for_prefetch(&self) -> Vec<MyListItem> {
        let payload = self.conn.lock().unwrap().query_row(
            "SELECT items FROM app_mylist_snapshot WHERE id = 1", [], |row| row.get::<_, String>(0),
        ).optional().ok().flatten();
        payload.and_then(|items| serde_json::from_str(&items).ok()).unwrap_or_else(|| self.list_mylist())
    }

    pub fn list_mylist(&self) -> Vec<MyListItem> {
        let c = self.conn.lock().unwrap();
        let mut stmt = match c.prepare("SELECT id, media_type, name, poster, added_at FROM mylist_items ORDER BY added_at DESC") {
            Ok(s) => s,
            Err(_) => return vec![],
        };
        stmt.query_map([], |r| {
            Ok(MyListItem {
                id: r.get(0)?,
                media_type: r.get(1)?,
                name: r.get(2)?,
                poster: r.get(3)?,
                added_at: r.get(4)?,
            })
        })
        .ok()
        .map(|it| it.filter_map(|x| x.ok()).collect())
        .unwrap_or_default()
    }

    pub fn record_progress(&self, entry: &ProgressEntry) -> ProgressEntry {
        let c = self.conn.lock().unwrap();
        let prev: Option<ProgressEntry> = c
            .query_row(
                "SELECT id, media_type, show_id, position, duration, watched, reset_flag, updated_at
                 FROM mylist_progress WHERE id = ?1",
                params![entry.id],
                |r| {
                    Ok(ProgressEntry {
                        id: r.get(0)?,
                        media_type: r.get(1)?,
                        show_id: r.get(2)?,
                        position: r.get(3)?,
                        duration: r.get(4)?,
                        watched: r.get::<_, i32>(5)? != 0,
                        reset: r.get::<_, i32>(6)? != 0,
                        updated_at: r.get(7)?,
                    })
                },
            )
            .optional()
            .ok()
            .flatten();
        if let Some(p) = &prev {
            if p.updated_at > entry.updated_at {
                return p.clone();
            }
        }
        let _ = c.execute(
            "INSERT OR REPLACE INTO mylist_progress (id, media_type, show_id, position, duration, watched, reset_flag, updated_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
            params![
                entry.id, entry.media_type, entry.show_id, entry.position, entry.duration,
                entry.watched as i32, entry.reset as i32, entry.updated_at
            ],
        );
        entry.clone()
    }

    pub fn progress_for_show(&self, show_id: &str) -> Vec<ProgressEntry> {
        let c = self.conn.lock().unwrap();
        let mut stmt = match c.prepare(
            "SELECT id, media_type, show_id, position, duration, watched, reset_flag, updated_at
             FROM mylist_progress WHERE show_id = ?1 ORDER BY updated_at DESC",
        ) {
            Ok(s) => s,
            Err(_) => return vec![],
        };
        stmt.query_map(params![show_id], |r| {
            Ok(ProgressEntry {
                id: r.get(0)?,
                media_type: r.get(1)?,
                show_id: r.get(2)?,
                position: r.get(3)?,
                duration: r.get(4)?,
                watched: r.get::<_, i32>(5)? != 0,
                reset: r.get::<_, i32>(6)? != 0,
                updated_at: r.get(7)?,
            })
        })
        .ok()
        .map(|it| it.filter_map(|x| x.ok()).collect())
        .unwrap_or_default()
    }

    pub fn all_progress(&self) -> Vec<ProgressEntry> {
        let c = self.conn.lock().unwrap();
        let mut stmt = match c.prepare(
            "SELECT id, media_type, show_id, position, duration, watched, reset_flag, updated_at
             FROM mylist_progress ORDER BY updated_at DESC",
        ) {
            Ok(s) => s,
            Err(_) => return vec![],
        };
        stmt.query_map([], |r| {
            Ok(ProgressEntry {
                id: r.get(0)?,
                media_type: r.get(1)?,
                show_id: r.get(2)?,
                position: r.get(3)?,
                duration: r.get(4)?,
                watched: r.get::<_, i32>(5)? != 0,
                reset: r.get::<_, i32>(6)? != 0,
                updated_at: r.get(7)?,
            })
        })
        .ok()
        .map(|it| it.filter_map(|x| x.ok()).collect())
        .unwrap_or_default()
    }

    pub fn insert_incident(&self, r: &IncidentRecord) -> Result<()> {
        let c = self.conn.lock().unwrap();
        c.execute(
            "INSERT OR REPLACE INTO incidents (
                id, fingerprint, source, diagnostic_id, code, message, media_type, media_id,
                platform, payload_json, status, created_at, dispatched_at, resolved_at
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14)",
            params![
                r.id, r.fingerprint, r.source, r.diagnostic_id, r.code, r.message, r.media_type,
                r.media_id, r.platform, r.payload_json, r.status, r.created_at, r.dispatched_at,
                r.resolved_at
            ],
        )?;
        let _ = c.execute(
            "DELETE FROM incidents WHERE id NOT IN (SELECT id FROM incidents ORDER BY created_at DESC LIMIT 200)",
            [],
        );
        Ok(())
    }

    pub fn list_incidents(&self, limit: usize) -> Vec<IncidentRecord> {
        let c = self.conn.lock().unwrap();
        let mut stmt = match c.prepare(
            "SELECT id, fingerprint, source, diagnostic_id, code, message, media_type, media_id,
                    platform, payload_json, status, created_at, dispatched_at, resolved_at
             FROM incidents ORDER BY created_at DESC LIMIT ?1",
        ) {
            Ok(s) => s,
            Err(_) => return vec![],
        };
        stmt.query_map(params![limit as i64], |r| {
            Ok(IncidentRecord {
                id: r.get(0)?,
                fingerprint: r.get(1)?,
                source: r.get(2)?,
                diagnostic_id: r.get(3)?,
                code: r.get(4)?,
                message: r.get(5)?,
                media_type: r.get(6)?,
                media_id: r.get(7)?,
                platform: r.get(8)?,
                payload_json: r.get(9)?,
                status: r.get(10)?,
                created_at: r.get(11)?,
                dispatched_at: r.get(12)?,
                resolved_at: r.get(13)?,
            })
        })
        .ok()
        .map(|it| it.filter_map(|x| x.ok()).collect())
        .unwrap_or_default()
    }

    pub fn resolve_incident(&self, id: &str, now: i64) -> bool {
        let c = self.conn.lock().unwrap();
        c.execute(
            "UPDATE incidents SET status = 'resolved', resolved_at = ?2 WHERE id = ?1",
            params![id, now],
        )
        .map(|n| n > 0)
        .unwrap_or(false)
    }
}
