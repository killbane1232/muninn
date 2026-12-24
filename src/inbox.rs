use crate::{database::Store, model::*};
use serde::Deserialize;
use serde_json::{json, Value};
use std::collections::{BTreeSet, HashMap};
use std::sync::Mutex;
use std::time::{Duration, Instant};
use tokio::sync::Notify;

#[derive(Default, Deserialize)]
#[serde(default)]
pub struct Watch {
    cursor: String,
    recipients: Option<Vec<Recipient>>,
}
#[derive(Deserialize)]
struct Recipient {
    key: String,
    proof: String,
}
struct Subscription {
    keys: BTreeSet<String>,
    dirty: BTreeSet<String>,
    cursor: String,
    deadline: Instant,
    notify: bool,
    link: [u8; 16],
}
#[derive(Default)]
pub struct Hub {
    subscriptions: Mutex<HashMap<String, Subscription>>,
    pub wake: Notify,
}

impl Hub {
    pub async fn watch(
        &self,
        db: &Store,
        caller: &str,
        link: [u8; 16],
        req: Watch,
    ) -> Result<Value> {
        if req
            .recipients
            .as_ref()
            .is_some_and(|keys| keys.len() > 1024)
        {
            return Err(Error(400, "too many recipients"));
        }
        match db.heartbeat(caller, 120).await {
            Err(Error(404, _)) => return Err(Error(428, "registration required")),
            Err(_) => return Err(UNAVAILABLE),
            Ok(_) => {}
        }
        let mut keys = BTreeSet::new();
        if let Some(recipients) = &req.recipients {
            for recipient in recipients {
                let key = &recipient.key;
                let (_, public) = account(key).map_err(|_| FORBIDDEN)?;
                verify(
                    public,
                    &recipient.proof,
                    format!("huginn/inbox/v1\n{caller}\n{key}"),
                )
                .map_err(|_| Error(403, "invalid recipient proof"))?;
                keys.insert(key.clone());
            }
        }
        let now = Instant::now();
        let deadline = now + Duration::from_secs(180);
        let mut watchers = self.subscriptions.lock().map_err(|_| INTERNAL)?;
        watchers.retain(|_, s| now < s.deadline);
        let sub = if req.recipients.is_some() {
            if watchers.len() >= 4096 && !watchers.contains_key(caller) {
                return Err(UNAVAILABLE);
            }
            let subscription = Subscription {
                dirty: keys.clone(),
                keys,
                cursor: uuid::Uuid::new_v4().to_string(),
                deadline,
                link,
                notify: false,
            };
            watchers.insert(caller.into(), subscription);
            watchers.get_mut(caller).ok_or(INTERNAL)?
        } else {
            let sub = watchers
                .get_mut(caller)
                .ok_or(Error(409, "subscribe again"))?;
            // A late acknowledgement never clears updates received since that cursor.
            if sub.cursor == req.cursor {
                sub.dirty.clear();
            }
            sub.link = link;
            sub.deadline = deadline;
            sub
        };
        Ok(json!({"cursor":sub.cursor,"changed":sub.dirty}))
    }

    pub fn changed(&self, recipients: &BTreeSet<String>) {
        if recipients.is_empty() {
            return;
        }
        let mut watchers = self.subscriptions.lock().unwrap_or_else(|e| e.into_inner());
        let mut notify = false;
        for sub in watchers.values_mut() {
            if sub.keys.is_disjoint(recipients) {
                continue;
            }
            sub.dirty.extend(sub.keys.intersection(recipients).cloned());
            sub.cursor = uuid::Uuid::new_v4().to_string();
            sub.notify = true;
            notify = true;
        }
        if notify {
            self.wake.notify_one()
        }
    }

    pub fn drain(&self) -> Vec<[u8; 16]> {
        let now = Instant::now();
        let mut watchers = self.subscriptions.lock().unwrap_or_else(|e| e.into_inner());
        watchers.retain(|_, s| s.deadline > now);
        watchers
            .values_mut()
            .filter_map(|s| std::mem::take(&mut s.notify).then_some(s.link))
            .collect()
    }
}
