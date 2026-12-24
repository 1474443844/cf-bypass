#[cfg(test)]
mod cache_tests;

mod bridge;
mod cache;
mod cdp;
mod cert;
mod solve;
mod task;

use std::sync::Arc;
use std::time::Duration;

use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::routing::{get, post};
use axum::{Json, Router};
use rand::RngCore;
use serde::Deserialize;
use serde_json::json;
use tokio::sync::mpsc;

use crate::cache::AssetCache;
use crate::task::{Task, TaskStore};

const QUEUE: usize = 100;
const TASK_TTL: Duration = Duration::from_secs(30 * 60);

#[derive(Clone)]
struct App {
    store: TaskStore,
    queue: mpsc::Sender<Arc<Task>>,
}

#[derive(Deserialize)]
struct SolveRequest {
    url: String,
    sitekey: String,
    action: Option<String>,
    #[serde(alias = "cData")]
    cdata: Option<String>,
}

#[tokio::main]
async fn main() {
    let port = listen_port();
    let cache = Arc::new(AssetCache::new());
    let bridge = match bridge::Bridge::start(Arc::clone(&cache)).await {
        Ok(bridge) => bridge,
        Err(err) => {
            eprintln!("bridge: {err}");
            std::process::exit(1);
        }
    };
    eprintln!("asset bridge on 127.0.0.1:{}", bridge.port);

    let (tx, rx) = mpsc::channel(QUEUE);
    let store = TaskStore::default();
    let mut workers =
        solve::spawn_workers(rx, store.clone(), bridge.port, bridge.spki_sha256).await;

    let cleanup = store.clone();
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(Duration::from_secs(5 * 60));
        loop {
            tick.tick().await;
            cleanup.cleanup(TASK_TTL);
        }
    });

    let app = Router::new()
        .route("/solve", post(handle_solve))
        .route("/status/{id}", get(handle_status))
        .route("/health", get(|| async { "ok" }))
        .with_state(App { store, queue: tx });

    let listener = match tokio::net::TcpListener::bind(("0.0.0.0", port)).await {
        Ok(listener) => listener,
        Err(err) => {
            eprintln!("bind :{port}: {err}");
            workers.shutdown();
            std::process::exit(1);
        }
    };
    eprintln!("turnstile api on :{port}");
    axum::serve(listener, app)
        .with_graceful_shutdown(async move {
            let _ = tokio::signal::ctrl_c().await;
            workers.shutdown();
        })
        .await
        .expect("serve");
}

fn listen_port() -> u16 {
    let mut args = std::env::args().skip(1);
    if let Some(arg) = args.next() {
        let port = if arg == "--port" {
            let Some(value) = args.next() else {
                eprintln!("--port needs a number");
                std::process::exit(2);
            };
            parse_port(&value)
        } else if let Some(value) = arg.strip_prefix("--port=") {
            parse_port(value)
        } else {
            eprintln!("unknown argument: {arg}");
            std::process::exit(2);
        };
        if let Some(extra) = args.next() {
            eprintln!("unknown argument: {extra}");
            std::process::exit(2);
        }
        return port;
    }
    if let Ok(value) = std::env::var("CAPTCHA_PORT") {
        if !value.is_empty() {
            return parse_port(&value);
        }
    }
    8080
}

fn parse_port(value: &str) -> u16 {
    match value.parse::<u16>() {
        Ok(port) if port != 0 => port,
        _ => {
            eprintln!("invalid port: {value}");
            std::process::exit(2);
        }
    }
}

async fn handle_solve(State(app): State<App>, Json(req): Json<SolveRequest>) -> impl IntoResponse {
    if req.url.is_empty() || req.sitekey.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({"error": "url and sitekey required"})),
        );
    }
    let task = Arc::new(Task {
        id: new_id(),
        url: req.url,
        sitekey: req.sitekey,
        action: req.action,
        cdata: req.cdata,
    });
    app.store.insert(&task);
    match app.queue.try_send(task.clone()) {
        Ok(()) => {
            eprintln!("[task {}] queued url={}", task.id, task.url);
            (StatusCode::ACCEPTED, Json(json!({"id": task.id})))
        }
        Err(_) => {
            app.store.mark_failed(&task.id, "queue full".to_string());
            (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(json!({"error": "queue full"})),
            )
        }
    }
}

async fn handle_status(State(app): State<App>, Path(id): Path<String>) -> impl IntoResponse {
    match app.store.get(&id) {
        Some(body) => (
            StatusCode::OK,
            Json(serde_json::to_value(body).unwrap_or(json!({}))),
        )
            .into_response(),
        None => (StatusCode::NOT_FOUND, Json(json!({"error": "not found"}))).into_response(),
    }
}

fn new_id() -> String {
    let mut bytes = [0u8; 8];
    rand::thread_rng().fill_bytes(&mut bytes);
    hex::encode(bytes)
}

#[cfg(test)]
mod tests {
    use super::SolveRequest;

    #[test]
    fn solve_request_accepts_cdata_spellings() {
        let lower: SolveRequest =
            serde_json::from_str(r#"{"url":"https://example.com","sitekey":"key","cdata":"a"}"#)
                .unwrap();
        let camel: SolveRequest =
            serde_json::from_str(r#"{"url":"https://example.com","sitekey":"key","cData":"a"}"#)
                .unwrap();
        assert_eq!(lower.cdata.as_deref(), Some("a"));
        assert_eq!(camel.cdata.as_deref(), Some("a"));
    }
}
