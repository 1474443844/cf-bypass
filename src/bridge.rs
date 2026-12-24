use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::body::Body;
use axum::extract::State;
use axum::http::{Request, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Router;
use axum_server::tls_rustls::RustlsConfig;
use rustls::pki_types::{pem::PemObject, CertificateDer, PrivateKeyDer};
use wreq_util::{Emulation, Platform, Profile};

use crate::cache::{cache_key, cache_ttl, AssetCache, CachedResponse};
use crate::cert;

const UPSTREAM_HOST: &str = "challenges.cloudflare.com";

/// Chrome maps `challenges.cloudflare.com` here and trusts only this process's
/// leaf SPKI. Header-cacheable GET bodies stay in memory after Chrome's cache is wiped.
pub struct Bridge {
    pub port: u16,
    pub spki_sha256: String,
}

#[derive(Clone)]
struct AppState {
    cache: Arc<AssetCache>,
    client: wreq::Client,
}

impl Bridge {
    pub async fn start(cache: Arc<AssetCache>) -> Result<Self, String> {
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
        let issued = cert::issue()?;
        let config = rustls_config(&issued.cert_pem, &issued.key_pem).await?;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .map_err(|err| format!("bind bridge: {err}"))?;
        let port = listener
            .local_addr()
            .map_err(|err| format!("bridge addr: {err}"))?
            .port();
        drop(listener);
        let emulation = Emulation::builder()
            .profile(Profile::Chrome149)
            .platform(Platform::Linux)
            // 请求头必须完全来自发起页面的 Chrome；模板自带的是导航 document 头，
            // 直接套用到脚本/XHR 会产生 sec-fetch-* 不一致。
            .headers(false)
            .build();
        let client = wreq::Client::builder()
            .emulation(emulation)
            .timeout(Duration::from_secs(20))
            .redirect(wreq::redirect::Policy::none())
            .build()
            .map_err(|err| format!("bridge client: {err}"))?;
        let app = Router::new()
            .fallback(forward)
            .with_state(AppState { cache, client });
        tokio::spawn(async move {
            if let Err(err) = axum_server::bind_rustls(([127, 0, 0, 1], port).into(), config)
                .serve(app.into_make_service())
                .await
            {
                eprintln!("bridge tls server: {err}");
            }
        });
        Ok(Self {
            port,
            spki_sha256: issued.spki_sha256,
        })
    }
}

pub fn resolver_rule(port: u16) -> String {
    format!("MAP {UPSTREAM_HOST} 127.0.0.1:{port}")
}

async fn rustls_config(cert_pem: &str, key_pem: &str) -> Result<RustlsConfig, String> {
    let certs = CertificateDer::pem_slice_iter(cert_pem.as_bytes())
        .collect::<Result<Vec<_>, _>>()
        .map_err(|err| format!("cert pem: {err}"))?
        .into_iter()
        .map(|cert| cert.as_ref().to_vec())
        .collect();
    let key = PrivateKeyDer::from_pem_slice(key_pem.as_bytes())
        .map_err(|err| format!("key pem: {err}"))?;
    RustlsConfig::from_der(certs, key.secret_der().to_vec())
        .await
        .map_err(|err| format!("rustls: {err}"))
}

async fn forward(State(state): State<AppState>, req: Request<Body>) -> Response {
    let method = req.method().clone();
    let path = req
        .uri()
        .path_and_query()
        .map(|pq| pq.as_str())
        .unwrap_or("/")
        .to_string();
    let upstream_url = format!("https://{UPSTREAM_HOST}{path}");
    let key = cache_key(method.as_str(), &upstream_url);

    if method == axum::http::Method::GET {
        if let Some(hit) = state.cache.get(&key) {
            return replay(&hit);
        }
    }

    let headers = req.headers().clone();
    let body = match axum::body::to_bytes(req.into_body(), 2 * 1024 * 1024).await {
        Ok(bytes) => bytes,
        Err(err) => return (StatusCode::BAD_GATEWAY, format!("read body: {err}")).into_response(),
    };

    let mut outbound = state.client.request(to_wreq(&method), &upstream_url);
    let mut orig_headers = wreq::header::OrigHeaderMap::new();
    for (name, value) in &headers {
        if name.as_str().eq_ignore_ascii_case("host")
            || name.as_str().eq_ignore_ascii_case("content-length")
            || hop_by_hop(name.as_str())
        {
            continue;
        }
        if let Ok(value) = value.to_str() {
            orig_headers.insert(name);
            outbound = outbound.header(name, value);
        }
    }
    outbound = outbound
        .orig_headers(orig_headers)
        .header("host", UPSTREAM_HOST);
    if !body.is_empty() {
        outbound = outbound.body(body);
    }

    let upstream = match outbound.send().await {
        Ok(response) => response,
        Err(err) => {
            eprintln!("[bridge] {method} {path} upstream error: {err}");
            return (StatusCode::BAD_GATEWAY, format!("upstream: {err}")).into_response();
        }
    };
    let status = upstream.status();
    let stored: Vec<(String, String)> = upstream
        .headers()
        .iter()
        .filter_map(|(name, value)| {
            Some((name.as_str().to_string(), value.to_str().ok()?.to_string()))
        })
        .collect();
    let bytes = match upstream.bytes().await {
        Ok(bytes) => bytes.to_vec(),
        Err(err) => {
            return (StatusCode::BAD_GATEWAY, format!("upstream body: {err}")).into_response()
        }
    };

    if method == axum::http::Method::GET && status.is_success() {
        if let Some(ttl) = cache_ttl(&upstream_url, &stored) {
            state.cache.insert(
                key,
                CachedResponse {
                    status: status.as_u16(),
                    headers: stored.clone(),
                    body: bytes.clone(),
                    stored: Instant::now(),
                    ttl,
                },
            );
        }
    }

    replay(&CachedResponse {
        status: status.as_u16(),
        headers: stored,
        body: bytes,
        stored: Instant::now(),
        ttl: Duration::ZERO,
    })
}

fn replay(hit: &CachedResponse) -> Response {
    let mut response = Response::builder().status(hit.status);
    for (name, value) in &hit.headers {
        if name.eq_ignore_ascii_case("content-length")
            || name.eq_ignore_ascii_case("alt-svc")
            || hop_by_hop(name)
        {
            continue;
        }
        response = response.header(name, value);
    }
    response
        .body(Body::from(hit.body.clone()))
        .unwrap_or_else(|_| StatusCode::BAD_GATEWAY.into_response())
}

fn hop_by_hop(name: &str) -> bool {
    [
        "connection",
        "keep-alive",
        "proxy-authenticate",
        "proxy-authorization",
        "proxy-connection",
        "te",
        "trailer",
        "transfer-encoding",
        "upgrade",
    ]
    .iter()
    .any(|hop| name.eq_ignore_ascii_case(hop))
}

fn to_wreq(method: &axum::http::Method) -> wreq::Method {
    wreq::Method::from_bytes(method.as_str().as_bytes()).unwrap_or(wreq::Method::GET)
}
