use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use base64::Engine;
use serde_json::{json, Value};
use tokio::sync::{mpsc, Mutex};

use crate::bridge::resolver_rule;
use crate::cdp::{event_method, string_at, Cdp};
use crate::task::{Task, TaskStore};

const WORKERS: usize = 2;
const TASK_TIMEOUT: Duration = Duration::from_secs(90);
const SOLVE_BUDGET: Duration = Duration::from_secs(45);
const DEVTOOLS_READY: Duration = Duration::from_secs(20);
const MAX_ATTEMPTS: u32 = 2;
const POLL: Duration = Duration::from_millis(250);
const CLICK_WAIT: Duration = Duration::from_secs(8);
const WIN_W: u32 = 1280;
const WIN_H: u32 = 800;
// 挂件放在桩页面的固定位置，点击坐标不用再靠 Runtime.evaluate 测量。
const BOX_LEFT: f64 = 20.0;
const BOX_TOP: f64 = 20.0;
const BOX_HEIGHT: f64 = 65.0;
const TITLE_PREFIX: &str = "ts:";

// 状态和 token 都写进 document.title，由 browser 连接上的 Target.getTargetInfo 读取，
// 整个求解过程不在页面里执行任何 CDP 脚本，也不开启 Runtime 域。
const TURNSTILE_HTML: &str = r##"<!DOCTYPE html>
<html lang="zh-CN">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>ts:loading</title>
    <script src="https://challenges.cloudflare.com/turnstile/v0/api.js?onload=onTurnstileLoad" async defer></script>
</head>
<body>
    <form id="myForm"><div id="box" style="position:absolute;left:20px;top:20px;width:300px;height:65px"></div></form>
    <script>
        window.onTurnstileLoad = function () {
            turnstile.render("#box", {
                {options}
                callback: function (token) {
                    document.title = "ts:token:" + (token || "");
                },
                "error-callback": function () {
                    document.title = "ts:error";
                },
                "before-interactive-callback": function () {
                    document.title = "ts:interactive";
                }
            });
        };
    </script>
</body>
</html>"##;

#[derive(Debug, PartialEq, Eq)]
enum Phase {
    Loading,
    Interactive,
    Error,
    Token(String),
}

fn parse_title(title: &str) -> Phase {
    let Some(state) = title.strip_prefix(TITLE_PREFIX) else {
        return Phase::Loading;
    };
    if let Some(token) = state.strip_prefix("token:") {
        if !token.is_empty() {
            return Phase::Token(token.to_string());
        }
    }
    match state {
        "interactive" => Phase::Interactive,
        "error" => Phase::Error,
        _ => Phase::Loading,
    }
}

pub struct Workers {
    pids: Vec<u32>,
    display: Option<std::process::Child>,
}

impl Workers {
    pub fn shutdown(&mut self) {
        for pid in &self.pids {
            unsafe {
                libc::killpg(*pid as i32, libc::SIGKILL);
            }
        }
        if let Some(child) = self.display.as_mut() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

struct Display {
    name: String,
    owned: Option<std::process::Child>,
}

fn display() -> Result<Display, String> {
    if let Ok(name) = std::env::var("DISPLAY") {
        if x11_answers(&name) {
            eprintln!("display {name}");
            return Ok(Display { name, owned: None });
        }
        eprintln!("display {name} did not answer");
    }
    let xvfb = which_xvfb()?;
    let number = 20u16 + (std::process::id() % 80) as u16;
    let name = format!(":{number}");
    let child = std::process::Command::new(&xvfb)
        .args([
            &name,
            "-screen",
            "0",
            "1280x1024x24",
            "-nolisten",
            "tcp",
            "-ac",
        ])
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()
        .map_err(|err| format!("start Xvfb: {err}"))?;
    let deadline = std::time::Instant::now() + Duration::from_secs(3);
    while std::time::Instant::now() < deadline {
        if x11_answers(&name) {
            eprintln!("display {name} via {}", xvfb.display());
            return Ok(Display {
                name,
                owned: Some(child),
            });
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    Err(format!("Xvfb {name} did not answer"))
}

fn x11_answers(display: &str) -> bool {
    std::process::Command::new("xdpyinfo")
        .arg("-display")
        .arg(display)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .status()
        .map(|status| status.success())
        .unwrap_or(false)
}

fn which_xvfb() -> Result<PathBuf, String> {
    for candidate in ["/usr/bin/Xvfb", "/usr/bin/X11/Xvfb"] {
        if PathBuf::from(candidate).is_file() {
            return Ok(PathBuf::from(candidate));
        }
    }
    Err("no X display and Xvfb is not installed".into())
}

pub async fn spawn_workers(
    mut tasks: mpsc::Receiver<Arc<Task>>,
    store: TaskStore,
    bridge_port: u16,
    spki: String,
) -> Workers {
    let display = match display() {
        Ok(display) => display,
        Err(err) => {
            eprintln!("display: {err}");
            std::process::exit(1);
        }
    };
    let mut txs = Vec::new();
    let mut pids = Vec::new();
    for id in 1..=WORKERS {
        let (tx, rx) = mpsc::channel(8);
        match launch(id, bridge_port, &spki, &display.name).await {
            Ok(chrome) => {
                txs.push(tx);
                pids.push(chrome.pid);
                let shared = Arc::new(Mutex::new(chrome));
                let store = store.clone();
                tokio::spawn(async move {
                    run_tasks(id, rx, shared, store).await;
                });
            }
            Err(err) => eprintln!("[worker {id}] stopped: {err}"),
        }
    }
    tokio::spawn(async move {
        let mut next = 0;
        while let Some(task) = tasks.recv().await {
            if txs.is_empty() || txs[next].send(task).await.is_err() {
                break;
            }
            next = (next + 1) % txs.len();
        }
    });
    Workers {
        pids,
        display: display.owned,
    }
}

struct Chrome {
    pid: u32,
    port: u16,
    browser: Cdp,
    _process: std::process::Child,
}

async fn launch(id: usize, bridge_port: u16, spki: &str, display: &str) -> Result<Chrome, String> {
    let profile = profile_dir(id)?;
    std::fs::create_dir_all(&profile).map_err(|err| format!("profile dir: {err}"))?;
    let active_port = profile.join("DevToolsActivePort");
    let _ = std::fs::remove_file(&active_port);
    let process = std::process::Command::new(chrome_executable()?)
        .args(chrome_args(&profile, bridge_port, spki))
        .env("DISPLAY", display)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .process_group(0)
        .spawn()
        .map_err(|err| format!("launch chrome: {err}"))?;
    let pid = process.id();
    let (port, path) = match devtools_endpoint(&active_port).await {
        Ok(endpoint) => endpoint,
        Err(err) => {
            unsafe {
                libc::killpg(pid as i32, libc::SIGKILL);
            }
            return Err(err);
        }
    };
    let (browser, _events) = Cdp::connect(&format!("ws://127.0.0.1:{port}{path}")).await?;
    eprintln!("[worker {id}] chrome ready ({})", profile.display());
    Ok(Chrome {
        pid,
        port,
        browser,
        _process: process,
    })
}

/// `--remote-debugging-port=0` 让 Chrome 自己挑端口，并把端口和 browser websocket
/// 路径写进 profile 目录下的 DevToolsActivePort。
async fn devtools_endpoint(file: &Path) -> Result<(u16, String), String> {
    let deadline = Instant::now() + DEVTOOLS_READY;
    loop {
        if let Ok(text) = std::fs::read_to_string(file) {
            let mut lines = text.lines();
            if let (Some(port), Some(path)) = (lines.next(), lines.next()) {
                if let Ok(port) = port.trim().parse::<u16>() {
                    return Ok((port, path.trim().to_string()));
                }
            }
        }
        if Instant::now() > deadline {
            return Err("chrome devtools did not start".into());
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

fn chrome_executable() -> Result<PathBuf, String> {
    if let Some(path) = std::env::var_os("CHROME") {
        return Ok(PathBuf::from(path));
    }
    let names = [
        "google-chrome",
        "google-chrome-stable",
        "chromium",
        "chromium-browser",
        "chrome",
    ];
    let dirs = std::env::var_os("PATH").unwrap_or_default();
    for dir in std::env::split_paths(&dirs) {
        for name in names {
            let candidate = dir.join(name);
            if candidate.is_file() {
                return Ok(candidate);
            }
        }
    }
    Err("chrome not found; set CHROME".into())
}

async fn run_tasks(
    id: usize,
    mut tasks: mpsc::Receiver<Arc<Task>>,
    chrome: Arc<Mutex<Chrome>>,
    store: TaskStore,
) {
    while let Some(task) = tasks.recv().await {
        store.mark_running(&task.id);
        eprintln!("[worker {id}] task {} url={}", task.id, task.url);
        let result = {
            let chrome = chrome.lock().await;
            tokio::time::timeout(TASK_TIMEOUT, solve(&chrome, &task)).await
        };
        match result {
            Ok(Ok(token)) => {
                eprintln!("[worker {id}] task {} ok", task.id);
                store.mark_success(&task.id, token);
            }
            Ok(Err(err)) => {
                eprintln!("[worker {id}] task {} failed: {err}", task.id);
                store.mark_failed(&task.id, err);
            }
            Err(_) => {
                eprintln!("[worker {id}] task {} timed out", task.id);
                store.mark_failed(&task.id, "task timeout".to_string());
            }
        }
    }
}

fn chrome_args(profile: &Path, bridge_port: u16, spki: &str) -> Vec<String> {
    vec![
        "--remote-debugging-port=0".into(),
        format!("--user-data-dir={}", profile.display()),
        "--no-sandbox".into(),
        format!("--window-size={WIN_W},{WIN_H}"),
        "--window-position=0,0".into(),
        "--disable-blink-features=AutomationControlled".into(),
        "--allow-pre-commit-input".into(),
        "--disable-background-networking".into(),
        "--disable-background-timer-throttling".into(),
        "--disable-backgrounding-occluded-windows".into(),
        "--disable-breakpad".into(),
        "--disable-dev-shm-usage".into(),
        "--disable-hang-monitor".into(),
        "--disable-popup-blocking".into(),
        "--disable-prompt-on-repost".into(),
        "--disable-renderer-backgrounding".into(),
        "--disable-sync".into(),
        "--force-color-profile=srgb".into(),
        "--metrics-recording-only".into(),
        "--no-first-run".into(),
        "--no-default-browser-check".into(),
        "--password-store=basic".into(),
        "--use-mock-keychain".into(),
        "--ozone-platform=x11".into(),
        format!("--host-resolver-rules={}", resolver_rule(bridge_port)),
        format!("--ignore-certificate-errors-spki-list={spki}"),
        // 公共源页面访问解析到 127.0.0.1 的挑战域名时，Chrome 142+ 的 LNA 权限门会挂起请求。
        "--disable-features=LocalNetworkAccessChecks".into(),
        "about:blank".into(),
    ]
}

fn turnstile_html(sitekey: &str, action: Option<&str>, cdata: Option<&str>) -> String {
    let mut options = format!("sitekey: {},", js_string(sitekey));
    if let Some(action) = action.filter(|value| !value.is_empty()) {
        options.push_str(&format!("\n                action: {},", js_string(action)));
    }
    if let Some(cdata) = cdata.filter(|value| !value.is_empty()) {
        options.push_str(&format!("\n                cData: {},", js_string(cdata)));
    }
    TURNSTILE_HTML.replace("{options}", &options)
}

fn js_string(value: &str) -> String {
    serde_json::to_string(value)
        .expect("serializing a string cannot fail")
        .replace('<', "\\u003c")
}

fn clean_state_enabled() -> bool {
    std::env::var("CAPTCHA_CLEAN_STATE")
        .map(|value| matches!(value.as_str(), "1" | "true" | "yes" | "on"))
        .unwrap_or(false)
}

fn host_pattern(url: &str) -> String {
    let Some(scheme_end) = url.find("://") else {
        return "*".to_string();
    };
    let rest = &url[scheme_end + 3..];
    let host_end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
    let host = &rest[..host_end];
    if host.is_empty() {
        "*".to_string()
    } else {
        format!("*{host}*")
    }
}

fn normalize_route_url(raw: &str) -> &str {
    raw.split('#')
        .next()
        .unwrap_or(raw)
        .split('?')
        .next()
        .unwrap_or(raw)
        .trim_end_matches('/')
}

fn same_document(target: &str, request: &str) -> bool {
    normalize_route_url(target) == normalize_route_url(request)
}

async fn solve(chrome: &Chrome, task: &Task) -> Result<String, String> {
    let created = chrome
        .browser
        .call("Target.createTarget", json!({ "url": "about:blank" }))
        .await?;
    let target_id = string_at(&created, "targetId").ok_or("createTarget: no targetId")?;
    let result = solve_in_target(chrome, &target_id, task).await;
    let _ = chrome
        .browser
        .call("Target.closeTarget", json!({ "targetId": target_id }))
        .await;
    result
}

async fn solve_in_target(chrome: &Chrome, target_id: &str, task: &Task) -> Result<String, String> {
    let url = format!("ws://127.0.0.1:{}/devtools/page/{target_id}", chrome.port);
    let (page, mut events) = Cdp::connect(&url).await?;
    let page = Arc::new(page);

    let html = turnstile_html(&task.sitekey, task.action.as_deref(), task.cdata.as_deref());
    let intercept_page = Arc::clone(&page);
    let target = task.url.clone();
    let intercept = tokio::spawn(async move {
        while let Some(event) = events.recv().await {
            if event_method(&event) != "Fetch.requestPaused" {
                continue;
            }
            if let Err(err) = fulfill(&intercept_page, &event, &target, &html).await {
                eprintln!("[intercept] error: {err}");
            }
        }
    });

    let result = drive(chrome, &page, target_id, task).await;
    intercept.abort();
    result
}

async fn drive(
    chrome: &Chrome,
    page: &Cdp,
    target_id: &str,
    task: &Task,
) -> Result<String, String> {
    if clean_state_enabled() {
        page.call("Network.clearBrowserCookies", json!({})).await?;
        page.call("Network.clearBrowserCache", json!({})).await?;
    }
    page.call(
        "Fetch.enable",
        json!({
            "patterns": [{
                "urlPattern": host_pattern(&task.url),
                "resourceType": "Document",
                "requestStage": "Request",
            }]
        }),
    )
    .await?;
    let _ = page.call("Page.bringToFront", json!({})).await;
    navigate(page, &task.url).await?;
    poll_token(chrome, page, target_id, &task.url).await
}

async fn navigate(page: &Cdp, url: &str) -> Result<(), String> {
    let navigated = page.call("Page.navigate", json!({ "url": url })).await?;
    if let Some(err) = string_at(&navigated, "errorText").filter(|err| !err.is_empty()) {
        return Err(format!("navigate: {err}"));
    }
    Ok(())
}

async fn fulfill(page: &Cdp, event: &Value, target: &str, html: &str) -> Result<(), String> {
    let request_id = string_at(event, "params.requestId").ok_or("requestPaused: no requestId")?;
    let resource = string_at(event, "params.resourceType").unwrap_or_default();
    let url = string_at(event, "params.request.url").unwrap_or_default();
    if resource == "Document" && same_document(target, &url) {
        let body = base64::engine::general_purpose::STANDARD.encode(html);
        page.call(
            "Fetch.fulfillRequest",
            json!({
                "requestId": request_id,
                "responseCode": 200,
                "responseHeaders": [{ "name": "content-type", "value": "text/html; charset=utf-8" }],
                "body": body,
            }),
        )
        .await?;
        return Ok(());
    }
    page.call("Fetch.continueRequest", json!({ "requestId": request_id }))
        .await?;
    Ok(())
}

async fn page_title(chrome: &Chrome, target_id: &str) -> Result<String, String> {
    let info = chrome
        .browser
        .call("Target.getTargetInfo", json!({ "targetId": target_id }))
        .await?;
    Ok(string_at(&info, "targetInfo.title").unwrap_or_default())
}

async fn poll_token(
    chrome: &Chrome,
    page: &Cdp,
    target_id: &str,
    url: &str,
) -> Result<String, String> {
    let deadline = Instant::now() + SOLVE_BUDGET;
    let mut clicked_at: Option<Instant> = None;
    let mut attempts = 0u32;
    while Instant::now() < deadline {
        let phase = parse_title(&page_title(chrome, target_id).await?);
        if let Phase::Token(token) = phase {
            eprintln!("[turnstile] ok prefix {}", &token[..token.len().min(20)]);
            return Ok(token);
        }

        // Managed challenges call `callback` on their own. `before-interactive-callback`
        // is the only signal that a checkbox is waiting, so the click never lands on the spinner.
        if phase == Phase::Interactive && clicked_at.is_none() && attempts < MAX_ATTEMPTS {
            attempts += 1;
            let x = BOX_LEFT + 30.0;
            let y = BOX_TOP + BOX_HEIGHT / 2.0;
            eprintln!("[turnstile] interactive click {attempts} ({x:.0}, {y:.0})");
            click(page, x, y).await?;
            clicked_at = Some(Instant::now());
        }

        let stale = clicked_at.is_some_and(|at| at.elapsed() >= CLICK_WAIT);
        if (stale || phase == Phase::Error) && attempts < MAX_ATTEMPTS {
            eprintln!("[turnstile] reload attempt {}", attempts + 1);
            if phase == Phase::Error {
                attempts += 1;
            }
            navigate(page, url).await?;
            clicked_at = None;
        }
        tokio::time::sleep(POLL).await;
    }
    Err(format!(
        "turnstile: no token within {SOLVE_BUDGET:?} ({attempts} attempts)"
    ))
}

async fn click(page: &Cdp, x: f64, y: f64) -> Result<(), String> {
    for (kind, pause) in [
        ("mouseMoved", 120),
        ("mousePressed", 80),
        ("mouseReleased", 0),
    ] {
        page.call(
            "Input.dispatchMouseEvent",
            json!({ "type": kind, "x": x, "y": y, "button": "left", "clickCount": 1 }),
        )
        .await?;
        tokio::time::sleep(Duration::from_millis(pause)).await;
    }
    Ok(())
}

fn profile_dir(id: usize) -> Result<PathBuf, String> {
    if let Some(root) = std::env::var_os("CAPTCHA_PROFILE_DIR") {
        return Ok(PathBuf::from(root).join(format!("worker-{id}")));
    }
    let home = std::env::var_os("HOME").ok_or("HOME is unset")?;
    Ok(PathBuf::from(home)
        .join(".cache/captcha-chrome")
        .join(format!("worker-{id}")))
}

#[cfg(test)]
mod tests {
    use super::{host_pattern, parse_title, same_document, turnstile_html, Phase};

    #[test]
    fn turnstile_options_are_json_escaped() {
        let html = turnstile_html(
            "key\"</script>",
            Some("login\"</script>"),
            Some("data\"</script>"),
        );
        assert!(html.contains("\\u003c/script>"));
        assert!(!html.contains("key\"</script>"));
        assert!(html.contains("action:"));
        assert!(html.contains("cData:"));
    }

    #[test]
    fn document_matching_ignores_query_fragment_and_trailing_slash() {
        assert!(same_document(
            "https://example.com/login/?next=%2F#frag",
            "https://example.com/login"
        ));
        assert!(!same_document(
            "https://example.com/login",
            "https://example.com/other"
        ));
    }

    #[test]
    fn host_pattern_scopes_interception_to_target_host() {
        assert_eq!(
            host_pattern("https://example.com/login?x=1"),
            "*example.com*"
        );
        assert_eq!(host_pattern("not a url"), "*");
    }

    #[test]
    fn title_carries_phase_and_token() {
        assert_eq!(parse_title("ts:loading"), Phase::Loading);
        assert_eq!(parse_title("ts:interactive"), Phase::Interactive);
        assert_eq!(parse_title("ts:error"), Phase::Error);
        assert_eq!(
            parse_title("ts:token:XXXX.DUMMY.TOKEN.XXXX"),
            Phase::Token("XXXX.DUMMY.TOKEN.XXXX".into())
        );
        assert_eq!(parse_title("ts:token:"), Phase::Loading);
        assert_eq!(parse_title("https://example.com/"), Phase::Loading);
    }
}
