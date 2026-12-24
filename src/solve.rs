use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use base64::Engine;
use chromiumoxide::browser::{Browser, BrowserConfig};
use chromiumoxide::cdp::browser_protocol::browser::{
    Bounds, GetWindowForTargetParams, SetWindowBoundsParams, WindowState,
};
use chromiumoxide::cdp::browser_protocol::fetch::{
    ContinueRequestParams, EnableParams, EventRequestPaused, FulfillRequestParams, HeaderEntry,
    RequestPattern, RequestStage,
};
use chromiumoxide::cdp::browser_protocol::input::{
    DispatchMouseEventParams, DispatchMouseEventType, MouseButton,
};
use chromiumoxide::cdp::browser_protocol::network::{
    ClearBrowserCacheParams, ClearBrowserCookiesParams, ResourceType,
};
use chromiumoxide::page::Page;
use futures::StreamExt;
use serde::Deserialize;
use tokio::sync::{mpsc, Mutex};

use crate::bridge::resolver_rule;
use crate::task::{Task, TaskStore};

const WORKERS: usize = 2;
const TASK_TIMEOUT: Duration = Duration::from_secs(90);
const SOLVE_BUDGET: Duration = Duration::from_secs(45);
const MAX_ATTEMPTS: u32 = 2;
const POLL: Duration = Duration::from_millis(250);
const MIN_WIDTH: f64 = 200.0;
const MIN_HEIGHT: f64 = 40.0;
const CLICK_WAIT: Duration = Duration::from_secs(8);
const WIN_W: u32 = 1280;
const WIN_H: u32 = 800;

const TURNSTILE_HTML: &str = r##"<!DOCTYPE html>
<html lang="zh-CN">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>Turnstile</title>
    <script src="https://challenges.cloudflare.com/turnstile/v0/api.js?onload=onTurnstileLoad" async defer></script>
</head>
<body>
    <form id="myForm"><div id="box" style="width:300px;height:65px"></div></form>
    <script>
        window.__ts = { phase: "loading", token: "", x: 0, y: 0, width: 0, height: 0, clickedAt: 0 };
        function measure() {
            const el = document.getElementById("box");
            if (!el) return;
            const r = el.getBoundingClientRect();
            window.__ts.x = r.left;
            window.__ts.y = r.top;
            window.__ts.width = r.width;
            window.__ts.height = r.height;
        }
        window.onTurnstileLoad = function () {
            turnstile.render("#box", {
                {options}
                callback: function (token) {
                    window.__ts.phase = "token";
                    window.__ts.token = token || "";
                    measure();
                },
                "error-callback": function () {
                    window.__ts.phase = "error";
                    measure();
                },
                "before-interactive-callback": function () {
                    window.__ts.phase = "interactive";
                    measure();
                }
            });
        };
    </script>
</body>
</html>"##;

const PROBE_JS: &str = r#"(() => {
    if (window.__ts) {
        const el = document.getElementById("box");
        if (el) {
            const r = el.getBoundingClientRect();
            window.__ts.x = r.left;
            window.__ts.y = r.top;
            window.__ts.width = r.width;
            window.__ts.height = r.height;
        }
        return window.__ts;
    }
    return { phase: "loading", token: "", x: 0, y: 0, width: 0, height: 0, clickedAt: 0 };
})()"#;

#[derive(Debug, Deserialize)]
struct Snap {
    phase: String,
    token: String,
    x: f64,
    y: f64,
    width: f64,
    height: f64,
    #[serde(rename = "clickedAt")]
    clicked_at: i64,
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
    let mut txs = Vec::with_capacity(WORKERS);
    let mut pids = Vec::with_capacity(WORKERS);
    for id in 1..=WORKERS {
        let (tx, rx) = mpsc::channel(8);
        match launch(id, bridge_port, &spki, &display.name).await {
            Ok((browser, pid)) => {
                txs.push(tx);
                pids.push(pid);
                let shared = Arc::new(Mutex::new(browser));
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

async fn launch(
    id: usize,
    bridge_port: u16,
    spki: &str,
    display: &str,
) -> Result<(Browser, u32), String> {
    let profile = profile_dir(id)?;
    std::fs::create_dir_all(&profile).map_err(|err| format!("profile dir: {err}"))?;
    let (mut browser, mut handler) =
        Browser::launch(browser_config(&profile, bridge_port, spki, display)?)
            .await
            .map_err(|err| format!("launch chrome: {err}"))?;
    let pid = browser
        .get_mut_child()
        .and_then(|child| child.inner.id())
        .ok_or("chrome pid missing")?;
    let _ = unsafe { libc::setpgid(pid as i32, pid as i32) };
    tokio::spawn(async move {
        while let Some(event) = handler.next().await {
            if event.is_err() {
                break;
            }
        }
    });
    shrink(&browser).await.ok();
    eprintln!("[worker {id}] chrome ready ({})", profile.display());
    Ok((browser, pid))
}

async fn run_tasks(
    id: usize,
    mut tasks: mpsc::Receiver<Arc<Task>>,
    browser: Arc<Mutex<Browser>>,
    store: TaskStore,
) {
    while let Some(task) = tasks.recv().await {
        store.mark_running(&task.id);
        eprintln!("[worker {id}] task {} url={}", task.id, task.url);
        let result = {
            let browser = browser.lock().await;
            tokio::time::timeout(TASK_TIMEOUT, solve(&browser, &task)).await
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

fn browser_config(
    profile: &PathBuf,
    bridge_port: u16,
    spki: &str,
    display: &str,
) -> Result<BrowserConfig, String> {
    BrowserConfig::builder()
        .with_head()
        .no_sandbox()
        .window_size(WIN_W, WIN_H)
        .viewport(None)
        .respect_https_errors()
        // chromiumoxide 控制的页面里 navigator.webdriver 会变成 true。
        .hide()
        .user_data_dir(profile)
        .env("DISPLAY", display)
        // chromiumoxide 的默认参数带 `--enable-automation`，这里改成显式的最小参数集。
        .disable_default_args()
        .arg("--allow-pre-commit-input")
        .arg("--disable-background-networking")
        .arg("--disable-background-timer-throttling")
        .arg("--disable-backgrounding-occluded-windows")
        .arg("--disable-breakpad")
        .arg("--disable-dev-shm-usage")
        .arg("--disable-hang-monitor")
        .arg("--disable-popup-blocking")
        .arg("--disable-prompt-on-repost")
        .arg("--disable-renderer-backgrounding")
        .arg("--disable-sync")
        .arg("--force-color-profile=srgb")
        .arg("--metrics-recording-only")
        .arg("--no-first-run")
        .arg("--no-default-browser-check")
        .arg("--password-store=basic")
        .arg("--use-mock-keychain")
        .arg("--ozone-platform=x11")
        .arg(format!(
            "--host-resolver-rules={}",
            resolver_rule(bridge_port)
        ))
        .arg(format!("--ignore-certificate-errors-spki-list={spki}"))
        // 公共源页面访问解析到 127.0.0.1 的挑战域名时，Chrome 142+ 的 LNA 权限门会挂起请求。
        .arg("--disable-features=LocalNetworkAccessChecks")
        .build()
        .map_err(|err| format!("browser config: {err}"))
}

async fn shrink(browser: &Browser) -> Result<(), String> {
    let info = browser
        .execute(GetWindowForTargetParams::default())
        .await
        .map_err(|err| format!("window: {err}"))?;
    let bounds = Bounds::builder()
        .left(0)
        .top(0)
        .width(WIN_W as i64)
        .height(WIN_H as i64)
        .window_state(WindowState::Normal)
        .build();
    browser
        .execute(SetWindowBoundsParams::new(info.window_id, bounds))
        .await
        .map_err(|err| format!("resize: {err}"))?;
    Ok(())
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

async fn solve(browser: &Browser, task: &Task) -> Result<String, String> {
    let page = browser
        .new_page("about:blank")
        .await
        .map_err(|err| format!("new page: {err}"))?;
    let html = turnstile_html(&task.sitekey, task.action.as_deref(), task.cdata.as_deref());
    let page_for_intercept = page.clone();
    let target = task.url.clone();
    let mut paused = page
        .event_listener::<EventRequestPaused>()
        .await
        .map_err(|err| format!("listen fetch: {err}"))?;
    let intercept = tokio::spawn(async move {
        while let Some(event) = paused.next().await {
            if let Err(err) = fulfill(&page_for_intercept, &event, &target, &html).await {
                eprintln!("[intercept] error: {err}");
            }
        }
    });

    if clean_state_enabled() {
        page.execute(ClearBrowserCookiesParams::default())
            .await
            .map_err(|err| format!("clear cookies: {err}"))?;
        page.execute(ClearBrowserCacheParams::default())
            .await
            .map_err(|err| format!("clear cache: {err}"))?;
    }
    let pattern = RequestPattern::builder()
        .url_pattern(host_pattern(&task.url))
        .resource_type(ResourceType::Document)
        .request_stage(RequestStage::Request)
        .build();
    page.execute(EnableParams::builder().pattern(pattern).build())
        .await
        .map_err(|err| format!("intercept: {err}"))?;

    let navigated = page
        .execute(chromiumoxide::cdp::browser_protocol::page::NavigateParams::new(task.url.clone()))
        .await
        .map_err(|err| format!("navigate: {err}"))?;
    if let Some(err) = navigated.error_text.as_deref() {
        return Err(format!("navigate: {err}"));
    }

    let token = poll_token(&page).await;
    intercept.abort();
    let _ = page.close().await;
    token
}

async fn fulfill(
    page: &Page,
    event: &EventRequestPaused,
    target: &str,
    html: &str,
) -> Result<(), String> {
    if event.resource_type == ResourceType::Document && same_document(target, &event.request.url) {
        let body = base64::engine::general_purpose::STANDARD.encode(html);
        let params = FulfillRequestParams::builder()
            .request_id(event.request_id.clone())
            .response_code(200)
            .response_header(HeaderEntry::new("content-type", "text/html; charset=utf-8"))
            .body(body)
            .build()?;
        page.execute(params)
            .await
            .map_err(|err| format!("fulfill: {err}"))?;
        return Ok(());
    }
    page.execute(ContinueRequestParams::new(event.request_id.clone()))
        .await
        .map_err(|err| format!("continue: {err}"))?;
    Ok(())
}

async fn poll_token(page: &Page) -> Result<String, String> {
    let deadline = Instant::now() + SOLVE_BUDGET;
    let mut clicked = false;
    let mut attempts = 0u32;
    loop {
        if Instant::now() > deadline {
            break;
        }
        let snap: Snap = page
            .evaluate(PROBE_JS)
            .await
            .map_err(|err| format!("probe: {err}"))?
            .into_value()
            .map_err(|err| format!("probe json: {err}"))?;
        if snap.phase == "token" && !snap.token.is_empty() {
            eprintln!(
                "[turnstile] ok prefix {}",
                &snap.token[..snap.token.len().min(20)]
            );
            return Ok(snap.token);
        }

        // Managed challenges call `callback` on their own. `before-interactive-callback`
        // is the only signal that a checkbox is waiting, so the click never lands on the spinner.
        let ready =
            snap.phase == "interactive" && snap.width >= MIN_WIDTH && snap.height >= MIN_HEIGHT;
        if ready && !clicked && attempts < MAX_ATTEMPTS {
            attempts += 1;
            let x = snap.x + 30.0;
            let y = snap.y + snap.height / 2.0;
            eprintln!("[turnstile] interactive click {attempts} ({x:.0}, {y:.0})");
            click(page, x, y).await?;
            let _ = page.evaluate("window.__ts.clickedAt = Date.now()").await;
            clicked = true;
        }

        let mut wait = POLL;
        let since_click = if snap.clicked_at > 0 {
            (chrono_now_ms() - snap.clicked_at).max(0)
        } else {
            0
        };
        if clicked && since_click >= CLICK_WAIT.as_millis() as i64 && attempts < MAX_ATTEMPTS {
            eprintln!("[turnstile] reset attempt {}", attempts + 1);
            let _ = page
                .evaluate("try { if (window.turnstile) turnstile.reset('#box'); } catch (e) {}")
                .await;
            let _ = page
                .evaluate("window.__ts.phase = 'loading'; window.__ts.clickedAt = 0")
                .await;
            clicked = false;
            wait = Duration::from_millis(500);
        }
        tokio::time::sleep(wait).await;
    }
    Err(format!(
        "turnstile: no token within {SOLVE_BUDGET:?} ({attempts} clicks)"
    ))
}

fn chrono_now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

async fn click(page: &Page, x: f64, y: f64) -> Result<(), String> {
    for kind in [
        DispatchMouseEventType::MouseMoved,
        DispatchMouseEventType::MousePressed,
        DispatchMouseEventType::MouseReleased,
    ] {
        let params = DispatchMouseEventParams::builder()
            .r#type(kind)
            .x(x)
            .y(y)
            .button(MouseButton::Left)
            .click_count(1)
            .build()
            .map_err(|err| format!("mouse: {err}"))?;
        page.execute(params)
            .await
            .map_err(|err| format!("mouse: {err}"))?;
    }
    page.evaluate("window.__tsClickAt = Date.now()")
        .await
        .map_err(|err| format!("mark click: {err}"))?;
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
    use super::{host_pattern, same_document, turnstile_html};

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
}
