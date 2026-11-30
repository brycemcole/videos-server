use crate::cinemeta::{parse_series_id, CinemetaClient};
use crate::db::{now_ms, Db};
use chrono::{Datelike, Offset, TimeZone, Utc};
use chrono_tz::Tz;
use dashmap::DashMap;
use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use std::path::Path;
use std::sync::Arc;

const EPOCH_MS: i64 = 1_767_243_600_000;
const LINEUP_TTL_MS: i64 = 6 * 3600 * 1000;
const UPCOMING: usize = 40;

#[derive(Debug, Clone, Deserialize)]
pub struct ChannelWindow {
    pub from: String,
    pub to: String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct ChannelHours {
    pub from: i64,
    pub to: i64,
}

#[derive(Debug, Clone, Deserialize)]
pub struct ChannelItemDef {
    pub movie: Option<String>,
    pub episode: Option<String>,
    pub series: Option<String>,
    pub name: Option<String>,
    pub seasons: Option<Vec<i32>>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct ChannelDef {
    pub id: String,
    pub name: String,
    #[serde(default)]
    pub description: String,
    #[serde(default)]
    pub order: Option<String>,
    pub window: Option<ChannelWindow>,
    pub hours: Option<ChannelHours>,
    pub items: Vec<ChannelItemDef>,
}

#[derive(Debug, Clone)]
pub struct LineupSlot {
    pub media_type: String,
    pub id: String,
    pub show: String,
    pub title: String,
    pub poster: Option<String>,
    pub minutes: i64,
}

#[derive(Debug, Clone)]
pub struct BuiltLineup {
    pub slots: Vec<LineupSlot>,
    pub starts: Vec<i64>,
    pub cycle_ms: i64,
    pub poster: Option<String>,
    pub complete: bool,
}

#[derive(Debug, Clone, Serialize)]
pub struct ApiChannelSlot {
    #[serde(rename = "type")]
    pub media_type: String,
    pub id: String,
    pub title: String,
    pub show: String,
    pub poster: Option<String>,
    pub start: i64,
    pub minutes: i64,
}

#[derive(Debug, Clone, Serialize)]
pub struct ApiChannel {
    pub id: String,
    pub name: String,
    pub description: String,
    pub poster: Option<String>,
    #[serde(rename = "onAir")]
    pub on_air: bool,
    #[serde(rename = "opensAt")]
    pub opens_at: Option<i64>,
    pub slots: Vec<ApiChannelSlot>,
}

#[derive(Debug, Clone)]
pub struct ResolvedChannelSlot {
    pub channel: ChannelDef,
    pub slot: LineupSlot,
    pub next: LineupSlot,
    pub start_ms: i64,
    pub live: bool,
}

#[derive(Clone)]
pub struct Channels {
    defs: Arc<Vec<ChannelDef>>,
    tz: Tz,
    cinemeta: CinemetaClient,
    db: Db,
    lineups: Arc<DashMap<String, (BuiltLineup, i64)>>,
}

impl Channels {
    pub fn load(file: &Path, tz_name: &str, cinemeta: CinemetaClient, db: Db) -> Self {
        let tz: Tz = tz_name.parse().unwrap_or(chrono_tz::America::New_York);
        let defs: Vec<ChannelDef> = std::fs::read_to_string(file)
            .ok()
            .and_then(|s| serde_json::from_str(&s).ok())
            .unwrap_or_default();
        Self {
            defs: Arc::new(defs),
            tz,
            cinemeta,
            db,
            lineups: Arc::new(DashMap::new()),
        }
    }

    fn zone_offset_ms(&self, utc_ms: i64) -> i64 {
        let dt = Utc
            .timestamp_millis_opt(utc_ms)
            .single()
            .unwrap_or_else(Utc::now)
            .with_timezone(&self.tz);
        (dt.offset().fix().local_minus_utc() as i64) * 1000
    }

    fn in_window(&self, win: Option<&ChannelWindow>, utc_ms: i64) -> bool {
        let Some(w) = win else { return true };
        let md = |s: &str| -> u32 {
            let mut it = s.split('-').filter_map(|x| x.parse::<u32>().ok());
            it.next().unwrap_or(1) * 100 + it.next().unwrap_or(1)
        };
        let dt = Utc
            .timestamp_millis_opt(utc_ms)
            .single()
            .unwrap_or_else(Utc::now)
            .with_timezone(&self.tz);
        let today = dt.month() * 100 + dt.day();
        let from = md(&w.from);
        let to = md(&w.to);
        if from <= to {
            today >= from && today <= to
        } else {
            today >= from || today <= to
        }
    }

    fn visible(&self, now: i64) -> Vec<ChannelDef> {
        self.defs
            .iter()
            .filter(|c| self.in_window(c.window.as_ref(), now))
            .cloned()
            .collect()
    }

    async fn expand_item(&self, item: &ChannelItemDef) -> Vec<LineupSlot> {
        if let Some(movie) = &item.movie {
            let meta = self.cinemeta.get_meta("movie", movie).await;
            let name = item
                .name
                .clone()
                .or_else(|| meta.as_ref().and_then(|m| m.name.clone()))
                .unwrap_or_else(|| movie.clone());
            return vec![LineupSlot {
                media_type: "movie".into(),
                id: movie.clone(),
                show: name.clone(),
                title: name,
                poster: meta.as_ref().and_then(|m| m.poster.clone()),
                minutes: parse_minutes(meta.as_ref().and_then(|m| m.runtime.as_deref()), 90),
            }];
        }
        if let Some(ep) = &item.episode {
            let Some(parsed) = parse_series_id(ep) else {
                return vec![];
            };
            let meta = self.cinemeta.get_meta("series", &parsed.imdb_id).await;
            let show = meta
                .as_ref()
                .and_then(|m| m.name.clone())
                .or_else(|| item.name.clone())
                .unwrap_or_else(|| parsed.imdb_id.clone());
            let vname = meta
                .as_ref()
                .and_then(|m| m.videos.as_ref())
                .and_then(|vs| {
                    vs.iter()
                        .find(|v| v.season == Some(parsed.season) && v.episode == Some(parsed.episode))
                })
                .and_then(|v| v.display_name().map(str::to_string))
                .unwrap_or_else(|| format!("S{}E{}", parsed.season, parsed.episode));
            return vec![LineupSlot {
                media_type: "series".into(),
                id: ep.clone(),
                show: show.clone(),
                title: item.name.clone().unwrap_or_else(|| format!("{show} · {vname}")),
                poster: meta.as_ref().and_then(|m| m.poster.clone()),
                minutes: parse_minutes(meta.as_ref().and_then(|m| m.runtime.as_deref()), 22),
            }];
        }
        if let Some(series) = &item.series {
            let Some(meta) = self.cinemeta.get_meta("series", series).await else {
                return vec![];
            };
            let seasons: Option<HashSet<i32>> = item.seasons.as_ref().map(|v| v.iter().copied().collect());
            let now = now_ms();
            let mins = parse_minutes(meta.runtime.as_deref(), 22);
            let show = meta.name.clone().unwrap_or_else(|| series.clone());
            let mut vids: Vec<_> = meta
                .videos
                .as_deref()
                .unwrap_or(&[])
                .iter()
                .filter(|v| {
                    let s = v.season.unwrap_or(0);
                    let e = v.episode.unwrap_or(0);
                    s > 0
                        && e >= 0
                        && seasons.as_ref().map(|set| set.contains(&s)).unwrap_or(true)
                        && crate::cinemeta::aired(v, now)
                })
                .collect();
            vids.sort_by_key(|v| (v.season.unwrap_or(0), v.episode.unwrap_or(0)));
            return vids
                .into_iter()
                .map(|v| {
                    let s = v.season.unwrap_or(1);
                    let e = v.episode.unwrap_or(1);
                    let ename = v.display_name().unwrap_or("");
                    LineupSlot {
                        media_type: "series".into(),
                        id: format!("{series}:{s}:{e}"),
                        show: show.clone(),
                        title: format!("{show} · S{s}E{e} {ename}").trim().to_string(),
                        poster: meta.poster.clone(),
                        minutes: mins,
                    }
                })
                .collect();
        }
        vec![]
    }

    async fn lineup(&self, def: &ChannelDef) -> Option<BuiltLineup> {
        let now = now_ms();
        if let Some(hit) = self.lineups.get(&def.id) {
            if now - hit.1 < LINEUP_TTL_MS {
                return Some(hit.0.clone());
            }
        }
        let mut groups = Vec::new();
        let mut complete = true;
        for item in &def.items {
            let g = self.expand_item(item).await;
            if g.is_empty() {
                complete = false;
            } else {
                groups.push(g);
            }
        }
        if groups.is_empty() {
            return None;
        }
        let poster = groups[0][0].poster.clone();
        let mut rng = SeededRng::new(&def.id);
        let slots = if def.order.as_deref() == Some("shuffle") {
            let mut flat: Vec<LineupSlot> = groups.into_iter().flatten().collect();
            rng.shuffle(&mut flat);
            flat
        } else {
            let queues: Vec<Vec<LineupSlot>> = groups
                .into_iter()
                .map(|mut g| {
                    rng.shuffle(&mut g);
                    g
                })
                .collect();
            let longest = queues.iter().map(|q| q.len()).max().unwrap_or(0);
            let mut out = Vec::new();
            for round in 0..longest {
                let mut idxs: Vec<usize> = (0..queues.len()).collect();
                rng.shuffle(&mut idxs);
                for qi in idxs {
                    let q = &queues[qi];
                    out.push(q[round % q.len()].clone());
                }
            }
            out
        };
        let mut starts = Vec::with_capacity(slots.len());
        let mut t = 0i64;
        for s in &slots {
            starts.push(t);
            t += s.minutes * 60_000;
        }
        let built = BuiltLineup {
            slots,
            starts,
            cycle_ms: t.max(60_000),
            poster,
            complete,
        };
        let stamp = if complete {
            now
        } else {
            now - LINEUP_TTL_MS + 120_000
        };
        self.lineups.insert(def.id.clone(), (built.clone(), stamp));
        Some(built)
    }

    fn air_time(&self, def: &ChannelDef, utc_ms: i64) -> (i64, bool, i64) {
        let local = |ms: i64| ms + self.zone_offset_ms(ms);
        let wall = |lms: i64| lms - self.zone_offset_ms(lms);
        let epoch = local(EPOCH_MS);
        let Some(h) = &def.hours else {
            return (local(utc_ms) - epoch, true, utc_ms);
        };
        let from = h.from * 3_600_000;
        let len = ((((h.to - h.from) % 24 + 24) % 24).max(1)) * 3_600_000;
        let day = 86_400_000i64;
        let s0 = local(utc_ms) - epoch - from;
        let d = s0.div_euclid(day);
        let within = s0.rem_euclid(day);
        let on_air = within < len;
        let next_on = if on_air {
            utc_ms
        } else {
            wall(epoch + from + (d + 1) * day)
        };
        let air = d * len + within.min(len);
        (air, on_air, next_on)
    }

    fn air_to_wall(&self, def: &ChannelDef, air: i64) -> i64 {
        let local = |ms: i64| ms + self.zone_offset_ms(ms);
        let wall = |lms: i64| lms - self.zone_offset_ms(lms);
        let epoch = local(EPOCH_MS);
        let Some(h) = &def.hours else {
            return wall(air + epoch);
        };
        let from = h.from * 3_600_000;
        let len = ((((h.to - h.from) % 24 + 24) % 24).max(1)) * 3_600_000;
        let day = 86_400_000i64;
        let d = air.div_euclid(len);
        let rem = air.rem_euclid(len);
        wall(epoch + from + d * day + rem)
    }

    fn now_playing(&self, lineup: &BuiltLineup, def: &ChannelDef, utc_ms: i64) -> (i64, i64) {
        let n = lineup.slots.len() as i64;
        let (elapsed, _, _) = self.air_time(def, utc_ms);
        let cycle = elapsed.div_euclid(lineup.cycle_ms);
        let offset = elapsed.rem_euclid(lineup.cycle_ms);
        let mut i = 0usize;
        while i + 1 < lineup.slots.len() && lineup.starts[i + 1] <= offset {
            i += 1;
        }
        (cycle * n + i as i64, offset - lineup.starts[i])
    }

    fn start_of(&self, lineup: &BuiltLineup, def: &ChannelDef, absolute: i64) -> i64 {
        let n = lineup.slots.len() as i64;
        let cycle = absolute.div_euclid(n);
        let idx = absolute.rem_euclid(n) as usize;
        self.air_to_wall(def, cycle * lineup.cycle_ms + lineup.starts[idx])
    }

    async fn history_channel(&self, count: usize, now: i64) -> Option<ApiChannel> {
        let mut seen = HashSet::new();
        let mut slots = Vec::new();
        for entry in self.db.list_history(40) {
            if slots.len() >= count {
                break;
            }
            let (mtype, id) = if entry.media_type == "series" {
                let Some(p) = parse_series_id(&entry.id) else {
                    continue;
                };
                if !seen.insert(p.imdb_id.clone()) {
                    continue;
                }
                let next_id = self
                    .cinemeta
                    .next_episode(&entry.id)
                    .await
                    .map(|n| n.id)
                    .unwrap_or_else(|| entry.id.clone());
                ("series", next_id)
            } else if entry.media_type == "movie" {
                if !seen.insert(entry.id.clone()) {
                    continue;
                }
                ("movie", entry.id.clone())
            } else {
                continue;
            };
            let def = if mtype == "movie" {
                ChannelItemDef {
                    movie: Some(id),
                    episode: None,
                    series: None,
                    name: entry.name.clone(),
                    seasons: None,
                }
            } else {
                ChannelItemDef {
                    movie: None,
                    episode: Some(id),
                    series: None,
                    name: None,
                    seasons: None,
                }
            };
            if let Some(s) = self.expand_item(&def).await.into_iter().next() {
                slots.push(s);
            }
        }
        if slots.is_empty() {
            return None;
        }
        let mut t = now;
        let api_slots: Vec<ApiChannelSlot> = slots
            .into_iter()
            .map(|s| {
                let row = ApiChannelSlot {
                    media_type: s.media_type,
                    id: s.id,
                    title: s.title,
                    show: s.show,
                    poster: s.poster,
                    start: t,
                    minutes: s.minutes,
                };
                t += s.minutes * 60_000;
                row
            })
            .collect();
        Some(ApiChannel {
            id: "for-you".into(),
            name: "For You".into(),
            description: "Picked up from what you've been watching.".into(),
            poster: api_slots[0].poster.clone(),
            on_air: true,
            opens_at: None,
            slots: api_slots,
        })
    }

    pub async fn summary(&self, count: usize) -> Vec<ApiChannel> {
        let now = now_ms();
        let mut out = Vec::new();
        if let Some(fy) = self.history_channel(count, now).await {
            out.push(fy);
        }
        for def in self.visible(now) {
            let Some(lineup) = self.lineup(&def).await else {
                continue;
            };
            let (_, on_air, at) = self.air_time(&def, now);
            let (abs, elapsed_ms) = self.now_playing(&lineup, &def, at);
            let n = lineup.slots.len() as i64;
            let mut slots = Vec::with_capacity(count);
            for k in 0..count {
                let idx = (abs + k as i64).rem_euclid(n) as usize;
                let s = &lineup.slots[idx];
                let start = if k == 0 {
                    at - elapsed_ms
                } else {
                    self.start_of(&lineup, &def, abs + k as i64)
                };
                slots.push(ApiChannelSlot {
                    media_type: s.media_type.clone(),
                    id: s.id.clone(),
                    title: s.title.clone(),
                    show: s.show.clone(),
                    poster: s.poster.clone(),
                    start,
                    minutes: s.minutes,
                });
            }
            out.push(ApiChannel {
                id: def.id.clone(),
                name: def.name.clone(),
                description: def.description.clone(),
                poster: lineup.poster.clone(),
                on_air,
                opens_at: if on_air { None } else { Some(at) },
                slots,
            });
        }
        out
    }

    pub async fn resolve(&self, pichan_id: &str) -> Option<ResolvedChannelSlot> {
        let rest = pichan_id.strip_prefix("pichan:")?;
        let mut parts = rest.splitn(2, ':');
        let chan_id = parts.next()?;
        let slot_spec = parts.next();
        let def = self.defs.iter().find(|c| c.id == chan_id)?.clone();
        let lineup = self.lineup(&def).await?;
        let n = lineup.slots.len() as i64;
        let now = now_ms();
        let (abs, live) = match slot_spec {
            None | Some("live") => (self.now_playing(&lineup, &def, now).0, true),
            Some(num) => (num.parse::<i64>().ok()?, false),
        };
        let slot = lineup.slots[abs.rem_euclid(n) as usize].clone();
        let next = lineup.slots[(abs + 1).rem_euclid(n) as usize].clone();
        let start_ms = self.start_of(&lineup, &def, abs);
        Some(ResolvedChannelSlot {
            channel: def,
            slot,
            next,
            start_ms,
            live,
        })
    }

    pub async fn catalog(&self) -> serde_json::Value {
        let now = now_ms();
        let mut metas = Vec::new();
        for def in self.visible(now) {
            let Some(lineup) = self.lineup(&def).await else { continue };
            let (abs, _) = self.now_playing(&lineup, &def, now);
            let idx = abs.rem_euclid(lineup.slots.len() as i64) as usize;
            metas.push(serde_json::json!({
                "id": format!("pichan:{}", def.id),
                "type": "series",
                "name": def.name,
                "poster": lineup.poster,
                "description": format!("On now: {}", lineup.slots[idx].title),
            }));
        }
        serde_json::json!({ "metas": metas, "cacheMaxAge": 300 })
    }

    pub async fn meta(&self, channel_id: &str) -> Option<serde_json::Value> {
        let def = self.defs.iter().find(|c| c.id == channel_id)?.clone();
        let lineup = self.lineup(&def).await?;
        let now = now_ms();
        let (_, _, at) = self.air_time(&def, now);
        let (abs, _) = self.now_playing(&lineup, &def, at);
        let n = lineup.slots.len() as i64;
        let mut videos = Vec::with_capacity(UPCOMING);
        for k in 0..UPCOMING {
            let a = abs + k as i64;
            let slot = &lineup.slots[a.rem_euclid(n) as usize];
            let start = self.start_of(&lineup, &def, a);
            let dt = Utc.timestamp_millis_opt(start).single().unwrap_or_else(Utc::now).with_timezone(&self.tz);
            let label = if k == 0 {
                "On now".to_string()
            } else {
                dt.format("%-I:%M %p").to_string()
            };
            videos.push(serde_json::json!({
                "id": format!("pichan:{}:{}", channel_id, if k == 0 { "live".to_string() } else { a.to_string() }),
                "season": 1,
                "episode": k + 1,
                "title": format!("{label} · {}", slot.title),
                "released": dt.to_rfc3339(),
                "thumbnail": slot.poster,
            }));
        }
        let now_slot = &lineup.slots[abs.rem_euclid(n) as usize];
        Some(serde_json::json!({
            "id": format!("pichan:{channel_id}"),
            "type": "series",
            "name": def.name,
            "poster": lineup.poster,
            "background": now_slot.poster,
            "description": format!("{}\nOn now: {}", def.description, now_slot.title).trim(),
            "videos": videos
        }))
    }
}

fn parse_minutes(runtime: Option<&str>, fallback: i64) -> i64 {
    let Some(s) = runtime else { return fallback };
    let digits: String = s.chars().skip_while(|c| !c.is_ascii_digit()).take_while(|c| c.is_ascii_digit()).collect();
    match digits.parse::<i64>() {
        Ok(n) if (5..=240).contains(&n) => n,
        _ => fallback,
    }
}

struct SeededRng(u32);

impl SeededRng {
    fn new(seed: &str) -> Self {
        let mut h: u32 = 2166136261;
        for b in seed.encode_utf16() {
            h = (h ^ (b as u32)).wrapping_mul(16777619);
        }
        Self(h)
    }

    fn next_f64(&mut self) -> f64 {
        self.0 = (self.0 ^ (self.0 >> 15)).wrapping_mul(2246822507);
        self.0 = (self.0 ^ (self.0 >> 13)).wrapping_mul(3266489909);
        self.0 ^= self.0 >> 16;
        (self.0 as f64) / 4294967296.0
    }

    fn shuffle<T>(&mut self, list: &mut [T]) {
        if list.len() < 2 {
            return;
        }
        for i in (1..list.len()).rev() {
            let j = (self.next_f64() * ((i + 1) as f64)) as usize;
            list.swap(i, j.min(i));
        }
    }
}
