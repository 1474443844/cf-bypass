use std::collections::HashMap;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use sha2::{Digest, Sha256};

pub const MAX_ENTRY: usize = 2 * 1024 * 1024;
pub const MAX_BYTES: usize = 64 * 1024 * 1024;

#[derive(Clone)]
pub struct CachedResponse {
    pub status: u16,
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
    pub stored: Instant,
    pub ttl: Duration,
}

struct Slot {
    entry: CachedResponse,
    bytes: usize,
}

/// Process-local cache of safe GET responses. Survives Chrome cache wipes.
pub struct AssetCache {
    inner: Mutex<Store>,
}

struct Store {
    map: HashMap<String, Slot>,
    bytes: usize,
}

impl AssetCache {
    pub fn new() -> Self {
        Self {
            inner: Mutex::new(Store {
                map: HashMap::new(),
                bytes: 0,
            }),
        }
    }

    pub fn get(&self, key: &str) -> Option<CachedResponse> {
        let mut guard = self.inner.lock().ok()?;
        let fresh = guard
            .map
            .get(key)
            .map(|slot| slot.entry.stored.elapsed() < slot.entry.ttl)?;
        if !fresh {
            if let Some(slot) = guard.map.remove(key) {
                guard.bytes = guard.bytes.saturating_sub(slot.bytes);
            }
            return None;
        }
        guard.map.get(key).map(|slot| slot.entry.clone())
    }

    pub fn insert(&self, key: String, entry: CachedResponse) {
        if entry.body.len() > MAX_ENTRY || entry.ttl.is_zero() {
            return;
        }
        let bytes = entry.body.len();
        let mut guard = match self.inner.lock() {
            Ok(guard) => guard,
            Err(_) => return,
        };
        if let Some(prev) = guard.map.remove(&key) {
            guard.bytes = guard.bytes.saturating_sub(prev.bytes);
        }
        while guard.bytes + bytes > MAX_BYTES {
            let oldest = guard
                .map
                .iter()
                .min_by_key(|(_, slot)| slot.entry.stored)
                .map(|(key, _)| key.clone());
            match oldest {
                Some(old) => {
                    if let Some(slot) = guard.map.remove(&old) {
                        guard.bytes = guard.bytes.saturating_sub(slot.bytes);
                    }
                }
                None => return,
            }
        }
        guard.bytes += bytes;
        guard.map.insert(key, Slot { entry, bytes });
    }
}

impl Default for AssetCache {
    fn default() -> Self {
        Self::new()
    }
}

pub fn cache_key(method: &str, url: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(method.as_bytes());
    hasher.update(b" ");
    hasher.update(url.as_bytes());
    hex::encode(hasher.finalize())
}

/// Only header-declared public freshness is cacheable. Challenge URLs are not.
pub fn cache_ttl(url: &str, headers: &[(String, String)]) -> Option<Duration> {
    if !cacheable_url(url) {
        return None;
    }
    let mut cache_control = String::new();
    let mut expires = String::new();
    for (name, value) in headers {
        if name.eq_ignore_ascii_case("cache-control") {
            cache_control = value.clone();
        } else if name.eq_ignore_ascii_case("expires") {
            expires = value.clone();
        }
    }
    ttl_from_headers(&cache_control, &expires)
}

fn cacheable_url(url: &str) -> bool {
    let Ok(parsed) = url::Url::parse(url) else {
        return false;
    };
    if parsed.scheme() != "https" {
        return false;
    }
    let host = parsed.host_str().unwrap_or("");
    if host != "challenges.cloudflare.com" {
        return false;
    }
    let path = parsed.path();
    if path.contains("/turnstile/v0/api.js") {
        return true;
    }
    // Widget shell and static assets. Live challenge flow lives under /flow/.
    path.starts_with("/cdn-cgi/challenge-platform/") && !path.contains("/flow/")
}

fn ttl_from_headers(cache_control: &str, expires: &str) -> Option<Duration> {
    let mut max_age = None;
    let mut forbid = false;
    for part in cache_control.split(',') {
        let part = part.trim();
        let lower = part.to_ascii_lowercase();
        if lower == "no-store" || lower == "private" || lower.starts_with("private") {
            forbid = true;
        }
        if let Some(value) = lower.strip_prefix("max-age=") {
            if let Ok(secs) = value.trim().parse::<u64>() {
                max_age = Some(Duration::from_secs(secs));
            }
        }
    }
    if forbid {
        return None;
    }
    if max_age.is_some() {
        return max_age.filter(|age| !age.is_zero());
    }
    if expires.is_empty() {
        return None;
    }
    httpdate_ttl(expires)
}

fn httpdate_ttl(value: &str) -> Option<Duration> {
    let Ok(date) = httpdate::parse_http_date(value) else {
        return None;
    };
    date.duration_since(std::time::SystemTime::now()).ok()
}
