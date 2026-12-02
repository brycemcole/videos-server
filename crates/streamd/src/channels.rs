use crate::cinemeta::{aired, parse_series_id, CinemetaClient};
use crate::db::{now_ms, Db};
use chrono::{Datelike, Offset, TimeZone, Utc};
use chrono_tz::Tz;
use dashmap::DashMap;
use futures_util::StreamExt;
use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use std::path::Path;
use std::sync::Arc;

const EPOCH_MS: i64 = 1_767_243_600_000;
const LINEUP_TTL_MS: i64 = 6 * 3600 * 1000;
const DAY_MS: i64 = 86_400_000;

#[derive(Debug, Clone, Deserialize)]
pub struct ChannelWindow { pub from: String, pub to: String }
#[derive(Debug, Clone, Deserialize)]
pub struct ChannelHours { pub from: i64, pub to: i64 }

#[derive(Debug, Clone, Default, Deserialize)]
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
    #[serde(default)] pub description: String,
    #[serde(default)] pub order: Option<String>,
    pub window: Option<ChannelWindow>,
    pub hours: Option<ChannelHours>,
    pub items: Vec<ChannelItemDef>,
}

#[derive(Debug, Clone)]
struct LineupSlot {
    media_type: String,
    id: String,
    show: String,
    title: String,
    poster: Option<String>,
    minutes: i64,
}

#[derive(Debug, Clone)]
struct BuiltLineup {
    slots: Vec<LineupSlot>,
    starts: Vec<i64>,
    cycle_ms: i64,
    poster: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct ApiChannelSlot {
    #[serde(rename = "type")] pub media_type: String,
    pub id: String,
    pub title: String,
    pub show: String,
    pub poster: Option<String>,
    pub start: i64,
    pub minutes: i64,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ApiChannel {
    pub id: String,
    pub name: String,
    pub description: String,
    pub poster: Option<String>,
    pub on_air: bool,
    pub opens_at: Option<i64>,
    pub slots: Vec<ApiChannelSlot>,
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
        let tz = tz_name.parse().unwrap_or(chrono_tz::America::New_York);
        let defs = std::fs::read_to_string(file).ok().and_then(|s| serde_json::from_str(&s).ok()).unwrap_or_default();
        Self { defs: Arc::new(defs), tz, cinemeta, db, lineups: Arc::new(DashMap::new()) }
    }

    fn local_dt(&self, utc_ms: i64) -> chrono::DateTime<Tz> {
        Utc.timestamp_millis_opt(utc_ms).single().unwrap_or_else(Utc::now).with_timezone(&self.tz)
    }

    fn zone_offset_ms(&self, utc_ms: i64) -> i64 {
        (self.local_dt(utc_ms).offset().fix().local_minus_utc() as i64) * 1000
    }

    fn in_window(&self, win: Option<&ChannelWindow>, utc_ms: i64) -> bool {
        let Some(w) = win else { return true };
        let md = |s: &str| {
            let mut it = s.split('-').filter_map(|x| x.parse::<u32>().ok());
            it.next().unwrap_or(1) * 100 + it.next().unwrap_or(1)
        };
        let dt = self.local_dt(utc_ms);
        let (today, from, to) = (dt.month() * 100 + dt.day(), md(&w.from), md(&w.to));
        if from <= to { today >= from && today <= to } else { today >= from || today <= to }
    }

    async fn expand_item(&self, item: &ChannelItemDef) -> Vec<LineupSlot> {
        if let Some(movie) = &item.movie {
            let meta = self.cinemeta.get_meta("movie", movie).await;
            let name = item.name.clone().or_else(|| meta.as_ref().and_then(|m| m.name.clone())).unwrap_or_else(|| movie.clone());
            return vec![LineupSlot {
                media_type: "movie".into(), id: movie.clone(), show: name.clone(), title: name,
                poster: meta.as_ref().and_then(|m| m.poster.clone()),
                minutes: parse_minutes(meta.as_ref().and_then(|m| m.runtime.as_deref()), 90),
            }];
        }
        if let Some(ep) = &item.episode {
            let Some(p) = parse_series_id(ep) else { return vec![] };
            let meta = self.cinemeta.get_meta("series", &p.imdb_id).await;
            let show = meta.as_ref().and_then(|m| m.name.clone()).or_else(|| item.name.clone()).unwrap_or_else(|| p.imdb_id.clone());
            let vname = meta.as_ref().and_then(|m| m.videos.as_ref())
                .and_then(|vs| vs.iter().find(|v| v.season == Some(p.season) && v.episode == Some(p.episode)))
                .and_then(|v| v.display_name().map(str::to_string))
                .unwrap_or_else(|| format!("S{}E{}", p.season, p.episode));
            return vec![LineupSlot {
                media_type: "series".into(), id: ep.clone(), show: show.clone(),
                title: item.name.clone().unwrap_or_else(|| format!("{show} · {vname}")),
                poster: meta.as_ref().and_then(|m| m.poster.clone()),
                minutes: parse_minutes(meta.as_ref().and_then(|m| m.runtime.as_deref()), 22),
            }];
        }
        let Some(series) = &item.series else { return vec![] };
        let Some(meta) = self.cinemeta.get_meta("series", series).await else { return vec![] };
        let seasons: Option<HashSet<i32>> = item.seasons.as_ref().map(|v| v.iter().copied().collect());
        let (now, mins, show) = (now_ms(), parse_minutes(meta.runtime.as_deref(), 22), meta.name.clone().unwrap_or_else(|| series.clone()));
        let mut vids: Vec<_> = meta.videos.as_deref().unwrap_or(&[]).iter()
            .filter(|v| {
                let (s, e) = (v.season.unwrap_or(0), v.episode.unwrap_or(0));
                s > 0 && e >= 0 && seasons.as_ref().is_none_or(|set| set.contains(&s)) && aired(v, now)
            })
            .collect();
        vids.sort_by_key(|v| (v.season.unwrap_or(0), v.episode.unwrap_or(0)));
        vids.into_iter().map(|v| {
            let (s, e) = (v.season.unwrap_or(1), v.episode.unwrap_or(1));
            LineupSlot {
                media_type: "series".into(), id: format!("{series}:{s}:{e}"), show: show.clone(),
                title: format!("{show} · S{s}E{e} {}", v.display_name().unwrap_or("")).trim().to_string(),
                poster: meta.poster.clone(), minutes: mins,
            }
        }).collect()
    }

    async fn lineup(&self, def: &ChannelDef) -> Option<BuiltLineup> {
        let now = now_ms();
        if let Some(hit) = self.lineups.get(&def.id) {
            if now - hit.1 < LINEUP_TTL_MS { return Some(hit.0.clone()); }
        }
        let (mut groups, mut complete) = (Vec::new(), true);
        // Cold lineups need one Cinemeta lookup per item; fetch a few at a time and keep definition order.
        let mut pending = Vec::with_capacity(def.items.len());
        for item in &def.items { pending.push(self.expand_item(item)); }
        let expanded: Vec<Vec<LineupSlot>> = futures_util::stream::iter(pending).buffered(EXPAND_CONCURRENCY).collect().await;
        for g in expanded {
            if g.is_empty() { complete = false; } else { groups.push(g); }
        }
        let poster = groups.first()?.first()?.poster.clone();
        let mut rng = SeededRng::new(&def.id);
        let slots = if def.order.as_deref() == Some("shuffle") {
            let mut flat: Vec<LineupSlot> = groups.into_iter().flatten().collect();
            rng.shuffle(&mut flat);
            flat
        } else {
            let queues: Vec<Vec<LineupSlot>> = groups.into_iter().map(|mut g| { rng.shuffle(&mut g); g }).collect();
            let longest = queues.iter().map(Vec::len).max().unwrap_or(0);
            let mut out = Vec::new();
            for round in 0..longest {
                let mut idxs: Vec<usize> = (0..queues.len()).collect();
                rng.shuffle(&mut idxs);
                for qi in idxs { out.push(queues[qi][round % queues[qi].len()].clone()); }
            }
            out
        };
        let mut t = 0i64;
        let starts: Vec<i64> = slots.iter().map(|s| { let cur = t; t += s.minutes * 60_000; cur }).collect();
        let built = BuiltLineup { slots, starts, cycle_ms: t.max(60_000), poster };
        let stamp = if complete { now } else { now - LINEUP_TTL_MS + 120_000 };
        self.lineups.insert(def.id.clone(), (built.clone(), stamp));
        Some(built)
    }

    fn air_hours(h: &ChannelHours) -> (i64, i64) {
        (h.from * 3_600_000, (((h.to - h.from) % 24 + 24) % 24).max(1) * 3_600_000)
    }

    fn air_time(&self, def: &ChannelDef, utc_ms: i64) -> (i64, bool, i64) {
        let local = |ms: i64| ms + self.zone_offset_ms(ms);
        let epoch = local(EPOCH_MS);
        let Some(h) = &def.hours else { return (local(utc_ms) - epoch, true, utc_ms); };
        let (from, len) = Self::air_hours(h);
        let s0 = local(utc_ms) - epoch - from;
        let (d, within) = (s0.div_euclid(DAY_MS), s0.rem_euclid(DAY_MS));
        let on_air = within < len;
        let next_on = if on_air { utc_ms } else {
            let lms = epoch + from + (d + 1) * DAY_MS;
            lms - self.zone_offset_ms(lms)
        };
        (d * len + within.min(len), on_air, next_on)
    }

    fn air_to_wall(&self, def: &ChannelDef, air: i64) -> i64 {
        let epoch = EPOCH_MS + self.zone_offset_ms(EPOCH_MS);
        let lms = match &def.hours {
            None => air + epoch,
            Some(h) => {
                let (from, len) = Self::air_hours(h);
                epoch + from + air.div_euclid(len) * DAY_MS + air.rem_euclid(len)
            }
        };
        lms - self.zone_offset_ms(lms)
    }

    fn now_playing(&self, lineup: &BuiltLineup, def: &ChannelDef, utc_ms: i64) -> (i64, i64) {
        let (elapsed, _, _) = self.air_time(def, utc_ms);
        let (cycle, offset) = (elapsed.div_euclid(lineup.cycle_ms), elapsed.rem_euclid(lineup.cycle_ms));
        let idx = lineup.starts.partition_point(|&s| s <= offset).saturating_sub(1);
        (cycle * lineup.slots.len() as i64 + idx as i64, offset - lineup.starts[idx])
    }

    fn start_of(&self, lineup: &BuiltLineup, def: &ChannelDef, abs: i64) -> i64 {
        let n = lineup.slots.len() as i64;
        self.air_to_wall(def, abs.div_euclid(n) * lineup.cycle_ms + lineup.starts[abs.rem_euclid(n) as usize])
    }

    async fn history_channel(&self, count: usize, now: i64) -> Option<ApiChannel> {
        let (mut seen, mut slots) = (HashSet::new(), Vec::new());
        for entry in self.db.list_history(40) {
            if slots.len() >= count { break; }
            let def = match entry.media_type.as_str() {
                "series" => {
                    let Some(p) = parse_series_id(&entry.id) else { continue };
                    if !seen.insert(p.imdb_id) { continue; }
                    let next_id = self.cinemeta.next_episode(&entry.id).await.unwrap_or(entry.id);
                    ChannelItemDef { episode: Some(next_id), ..Default::default() }
                }
                "movie" if seen.insert(entry.id.clone()) => {
                    ChannelItemDef { movie: Some(entry.id), name: entry.name, ..Default::default() }
                }
                _ => continue,
            };
            if let Some(s) = self.expand_item(&def).await.into_iter().next() { slots.push(s); }
        }
        if slots.is_empty() { return None; }
        let mut t = now;
        let api_slots: Vec<ApiChannelSlot> = slots.into_iter().map(|s| {
            let start = t;
            t += s.minutes * 60_000;
            ApiChannelSlot { media_type: s.media_type, id: s.id, title: s.title, show: s.show, poster: s.poster, start, minutes: s.minutes }
        }).collect();
        Some(ApiChannel {
            id: "for-you".into(), name: "For You".into(),
            description: "Picked up from what you've been watching.".into(),
            poster: api_slots[0].poster.clone(), on_air: true, opens_at: None, slots: api_slots,
        })
    }

    pub async fn summary(&self, count: usize) -> Vec<ApiChannel> {
        let now = now_ms();
        let mut out: Vec<ApiChannel> = self.history_channel(count, now).await.into_iter().collect();
        for def in self.defs.iter().filter(|c| self.in_window(c.window.as_ref(), now)) {
            let Some(lineup) = self.lineup(def).await else { continue };
            let (_, on_air, at) = self.air_time(def, now);
            let (abs, elapsed_ms) = self.now_playing(&lineup, def, at);
            let n = lineup.slots.len() as i64;
            let slots = (0..count).map(|k| {
                let s = &lineup.slots[(abs + k as i64).rem_euclid(n) as usize];
                let start = if k == 0 { at - elapsed_ms } else { self.start_of(&lineup, def, abs + k as i64) };
                ApiChannelSlot {
                    media_type: s.media_type.clone(), id: s.id.clone(), title: s.title.clone(),
                    show: s.show.clone(), poster: s.poster.clone(), start, minutes: s.minutes,
                }
            }).collect();
            out.push(ApiChannel {
                id: def.id.clone(), name: def.name.clone(), description: def.description.clone(),
                poster: lineup.poster.clone(), on_air, opens_at: (!on_air).then_some(at), slots,
            });
        }
        out
    }
}

const EXPAND_CONCURRENCY: usize = 6;

fn parse_minutes(runtime: Option<&str>, fallback: i64) -> i64 {
    runtime.and_then(|s| s.chars().skip_while(|c| !c.is_ascii_digit()).take_while(|c| c.is_ascii_digit()).collect::<String>().parse().ok())
        .filter(|n| (5..=240).contains(n))
        .unwrap_or(fallback)
}

struct SeededRng(u32);
impl SeededRng {
    fn new(seed: &str) -> Self {
        Self(seed.encode_utf16().fold(2166136261u32, |h, b| (h ^ b as u32).wrapping_mul(16777619)))
    }
    fn next_f64(&mut self) -> f64 {
        self.0 = (self.0 ^ (self.0 >> 15)).wrapping_mul(2246822507);
        self.0 = (self.0 ^ (self.0 >> 13)).wrapping_mul(3266489909);
        self.0 ^= self.0 >> 16;
        self.0 as f64 / 4294967296.0
    }
    fn shuffle<T>(&mut self, list: &mut [T]) {
        for i in (1..list.len()).rev() {
            let j = (self.next_f64() * (i + 1) as f64) as usize;
            list.swap(i, j.min(i));
        }
    }
}
