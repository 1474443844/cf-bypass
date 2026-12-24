use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde::Serialize;

#[derive(Clone, Copy, Debug, Serialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum Status {
    Pending,
    Running,
    Success,
    Failed,
}

pub struct Task {
    pub id: String,
    pub url: String,
    pub sitekey: String,
    pub action: Option<String>,
    pub cdata: Option<String>,
}

struct Record {
    status: Status,
    token: Option<String>,
    error: Option<String>,
    updated: Instant,
}

#[derive(Clone, Default)]
pub struct TaskStore {
    inner: Arc<Mutex<HashMap<String, Record>>>,
}

#[derive(Serialize)]
pub struct StatusBody {
    pub id: String,
    pub status: Status,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub token: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

impl TaskStore {
    pub fn insert(&self, task: &Task) {
        if let Ok(mut map) = self.inner.lock() {
            map.insert(
                task.id.clone(),
                Record {
                    status: Status::Pending,
                    token: None,
                    error: None,
                    updated: Instant::now(),
                },
            );
        }
    }

    pub fn get(&self, id: &str) -> Option<StatusBody> {
        let map = self.inner.lock().ok()?;
        let record = map.get(id)?;
        Some(StatusBody {
            id: id.to_string(),
            status: record.status,
            token: record.token.clone(),
            error: record.error.clone(),
        })
    }

    pub fn mark_running(&self, id: &str) {
        self.update(id, |record| {
            record.status = Status::Running;
        });
    }

    pub fn mark_success(&self, id: &str, token: String) {
        self.update(id, |record| {
            record.status = Status::Success;
            record.token = Some(token);
        });
    }

    pub fn mark_failed(&self, id: &str, error: String) {
        self.update(id, |record| {
            record.status = Status::Failed;
            record.error = Some(error);
        });
    }

    pub fn cleanup(&self, ttl: Duration) {
        let Ok(mut map) = self.inner.lock() else {
            return;
        };
        map.retain(|_, record| record.updated.elapsed() < ttl);
    }

    fn update(&self, id: &str, f: impl FnOnce(&mut Record)) {
        let Ok(mut map) = self.inner.lock() else {
            return;
        };
        if let Some(record) = map.get_mut(id) {
            f(record);
            record.updated = Instant::now();
        }
    }
}
