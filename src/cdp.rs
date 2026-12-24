//! 直接说 CDP 的最小客户端。
//!
//! 不用 chromiumoxide 的原因是它在每个页面上都会留下自动化痕迹：
//! `Target.setAutoAttach(waitForDebuggerOnStart)`、`Runtime.enable`、
//! `Page.enable` + `Page.setLifecycleEventsEnabled`、`Network.enable`、
//! `Performance.enable`、`Log.enable`，以及一个名为
//! `__chromiumoxide_utility_world__` 的 isolated world。页面里的脚本能观察到
//! 其中几项（最明显的是 `Runtime.enable`），所以这里只保留求解真正需要的域。

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};

use futures::{SinkExt, StreamExt};
use serde_json::{json, Value};
use tokio::net::TcpStream;
use tokio::sync::{mpsc, oneshot};
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream};

const EVENT_QUEUE: usize = 512;
const CALL_QUEUE: usize = 32;

type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;
type Reply = oneshot::Sender<Result<Value, String>>;

struct Call {
    id: u64,
    text: String,
    reply: Reply,
}

/// 一条 DevTools websocket 连接（browser 级或 page 级）。
pub struct Cdp {
    calls: mpsc::Sender<Call>,
    next_id: AtomicU64,
}

impl Cdp {
    pub async fn connect(url: &str) -> Result<(Self, mpsc::Receiver<Value>), String> {
        let (socket, _) = tokio_tungstenite::connect_async(url)
            .await
            .map_err(|err| format!("devtools connect {url}: {err}"))?;
        let (calls_tx, calls_rx) = mpsc::channel(CALL_QUEUE);
        let (events_tx, events_rx) = mpsc::channel(EVENT_QUEUE);
        tokio::spawn(pump(socket, calls_rx, events_tx));
        Ok((
            Self {
                calls: calls_tx,
                next_id: AtomicU64::new(1),
            },
            events_rx,
        ))
    }

    pub async fn call(&self, method: &str, params: Value) -> Result<Value, String> {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let text = json!({ "id": id, "method": method, "params": params }).to_string();
        let (reply, answer) = oneshot::channel();
        self.calls
            .send(Call { id, text, reply })
            .await
            .map_err(|_| format!("{method}: devtools connection closed"))?;
        answer
            .await
            .map_err(|_| format!("{method}: devtools connection closed"))?
            .map_err(|err| format!("{method}: {err}"))
    }
}

async fn pump(mut socket: Socket, mut calls: mpsc::Receiver<Call>, events: mpsc::Sender<Value>) {
    let mut pending: HashMap<u64, Reply> = HashMap::new();
    loop {
        tokio::select! {
            call = calls.recv() => {
                let Some(call) = call else { break };
                let Call { id, text, reply } = call;
                if socket.send(Message::Text(text.into())).await.is_err() {
                    let _ = reply.send(Err("devtools write failed".into()));
                    break;
                }
                pending.insert(id, reply);
            }
            frame = socket.next() => {
                match frame {
                    Some(Ok(Message::Text(text))) => dispatch(&text, &mut pending, &events),
                    Some(Ok(Message::Close(_))) | None => break,
                    Some(Ok(_)) => {}
                    Some(Err(_)) => break,
                }
            }
        }
    }
    for (_, reply) in pending.drain() {
        let _ = reply.send(Err("devtools connection closed".into()));
    }
}

fn dispatch(text: &str, pending: &mut HashMap<u64, Reply>, events: &mpsc::Sender<Value>) {
    let Ok(message) = serde_json::from_str::<Value>(text) else {
        return;
    };
    let Some(id) = message.get("id").and_then(Value::as_u64) else {
        // 事件队列满了说明消费者跟不上；丢掉最新事件好过阻塞整条连接。
        let _ = events.try_send(message);
        return;
    };
    let Some(reply) = pending.remove(&id) else {
        return;
    };
    let answer = match message.get("error") {
        Some(error) => Err(error
            .get("message")
            .and_then(Value::as_str)
            .unwrap_or("devtools error")
            .to_string()),
        None => Ok(message.get("result").cloned().unwrap_or(Value::Null)),
    };
    let _ = reply.send(answer);
}

pub fn event_method(event: &Value) -> &str {
    event.get("method").and_then(Value::as_str).unwrap_or("")
}

pub fn string_at(value: &Value, path: &str) -> Option<String> {
    at(value, path)
        .and_then(Value::as_str)
        .map(ToString::to_string)
}

pub fn at<'a>(value: &'a Value, path: &str) -> Option<&'a Value> {
    let mut cursor = value;
    for key in path.split('.') {
        cursor = cursor.get(key)?;
    }
    Some(cursor)
}

#[cfg(test)]
mod tests {
    use super::{at, event_method, string_at};
    use serde_json::json;

    #[test]
    fn reads_nested_fields() {
        let event = json!({
            "method": "Fetch.requestPaused",
            "params": { "requestId": "1", "request": { "url": "https://example.com/" } }
        });
        assert_eq!(event_method(&event), "Fetch.requestPaused");
        assert_eq!(
            string_at(&event, "params.request.url").as_deref(),
            Some("https://example.com/")
        );
        assert!(at(&event, "params.request.missing").is_none());
    }
}
