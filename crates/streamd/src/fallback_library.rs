use crate::torrent_client::TorrentFileInfo;
use std::collections::BTreeMap;
use std::path::{Component, Path, PathBuf};

enum Bencode {
    Int(i64),
    Bytes(Vec<u8>),
    List(Vec<Bencode>),
    Dict(BTreeMap<Vec<u8>, Bencode>),
}

impl Bencode {
    fn get(&self, key: &str) -> Option<&Bencode> {
        match self {
            Bencode::Dict(map) => map.get(key.as_bytes()),
            _ => None,
        }
    }

    fn int(&self) -> Option<i64> {
        match self {
            Bencode::Int(value) => Some(*value),
            _ => None,
        }
    }

    fn text(&self) -> Option<String> {
        match self {
            Bencode::Bytes(bytes) => Some(String::from_utf8_lossy(bytes).into_owned()),
            _ => None,
        }
    }

    fn list(&self) -> Option<&[Bencode]> {
        match self {
            Bencode::List(items) => Some(items),
            _ => None,
        }
    }
}

fn parse(data: &[u8], pos: &mut usize, depth: usize) -> Option<Bencode> {
    if depth > 64 {
        return None;
    }
    match *data.get(*pos)? {
        b'i' => {
            let end = *pos + data[*pos..].iter().position(|&b| b == b'e')?;
            let value = std::str::from_utf8(&data[*pos + 1..end]).ok()?.parse().ok()?;
            *pos = end + 1;
            Some(Bencode::Int(value))
        }
        b'l' => {
            *pos += 1;
            let mut items = Vec::new();
            while *data.get(*pos)? != b'e' {
                items.push(parse(data, pos, depth + 1)?);
            }
            *pos += 1;
            Some(Bencode::List(items))
        }
        b'd' => {
            *pos += 1;
            let mut map = BTreeMap::new();
            while *data.get(*pos)? != b'e' {
                let Bencode::Bytes(key) = parse(data, pos, depth + 1)? else {
                    return None;
                };
                map.insert(key, parse(data, pos, depth + 1)?);
            }
            *pos += 1;
            Some(Bencode::Dict(map))
        }
        b'0'..=b'9' => {
            let colon = *pos + data[*pos..].iter().position(|&b| b == b':')?;
            let len: usize = std::str::from_utf8(&data[*pos..colon]).ok()?.parse().ok()?;
            let start = colon + 1;
            let bytes = data.get(start..start.checked_add(len)?)?.to_vec();
            *pos = start + len;
            Some(Bencode::Bytes(bytes))
        }
        _ => None,
    }
}

fn safe_join(root: &Path, parts: &[String]) -> Option<PathBuf> {
    let mut path = root.to_path_buf();
    for part in parts {
        let rel = Path::new(part);
        if part.is_empty() || !rel.components().all(|c| matches!(c, Component::Normal(_))) {
            return None;
        }
        path.push(rel);
    }
    Some(path)
}

/// Files of a torrent whose `.torrent` sits in the fallback library, with `completed`
/// set only when the file on disk has the full length.
pub fn torrent_files(dir: &Path, info_hash: &str) -> Option<Vec<TorrentFileInfo>> {
    if info_hash.len() != 40 || !info_hash.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    let data = std::fs::read(dir.join(format!("{}.torrent", info_hash.to_ascii_lowercase()))).ok()?;
    let mut pos = 0;
    let root = parse(&data, &mut pos, 0)?;
    let info = root.get("info")?;
    let name = info.get("name.utf-8").or_else(|| info.get("name"))?.text()?;

    let mut entries = Vec::new();
    if let Some(files) = info.get("files").and_then(Bencode::list) {
        for file in files {
            let length = file.get("length")?.int()?;
            let parts = file
                .get("path.utf-8")
                .or_else(|| file.get("path"))?
                .list()?
                .iter()
                .map(Bencode::text)
                .collect::<Option<Vec<_>>>()?;
            let mut full = vec![name.clone()];
            full.extend(parts);
            entries.push((full, length));
        }
    } else {
        entries.push((vec![name], info.get("length")?.int()?));
    }

    let mut offset = 0i64;
    let mut out = Vec::with_capacity(entries.len());
    for (index, (parts, length)) in entries.into_iter().enumerate() {
        let Some(path) = safe_join(dir, &parts) else {
            offset += length;
            continue;
        };
        let on_disk = std::fs::metadata(&path).ok().filter(|m| m.is_file()).map(|m| m.len() as i64);
        out.push(TorrentFileInfo {
            index: index as i32,
            path: path.to_string_lossy().into_owned(),
            length,
            offset,
            completed: if on_disk == Some(length) { length } else { 0 },
            selected: false,
        });
        offset += length;
    }
    Some(out)
}
