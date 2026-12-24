use std::time::Duration;

use crate::cache::{cache_key, cache_ttl, AssetCache, CachedResponse};

#[test]
fn caches_only_declared_public_assets() {
    let headers = vec![("cache-control".into(), "public, max-age=3600".into())];
    let ttl = cache_ttl(
        "https://challenges.cloudflare.com/turnstile/v0/api.js",
        &headers,
    );
    assert_eq!(ttl, Some(Duration::from_secs(3600)));

    assert!(cache_ttl(
        "https://challenges.cloudflare.com/cdn-cgi/challenge-platform/h/g/flow/ov1/abc",
        &headers,
    )
    .is_none());
    assert!(cache_ttl("https://example.com/turnstile/v0/api.js", &headers).is_none());
    assert!(cache_ttl(
        "https://challenges.cloudflare.com/turnstile/v0/api.js",
        &[("cache-control".into(), "no-store".into())],
    )
    .is_none());
}

#[test]
fn replay_survives_until_ttl() {
    let cache = AssetCache::new();
    let key = cache_key(
        "GET",
        "https://challenges.cloudflare.com/turnstile/v0/api.js",
    );
    cache.insert(
        key.clone(),
        CachedResponse {
            status: 200,
            headers: vec![("content-type".into(), "application/javascript".into())],
            body: b"widget".to_vec(),
            stored: std::time::Instant::now(),
            ttl: Duration::from_secs(30),
        },
    );
    let hit = cache.get(&key).expect("cached");
    assert_eq!(hit.body, b"widget");
    assert!(cache.get("missing").is_none());
}
