//! The HTTP-shaped API is only reachable over an authenticated Reticulum link.
use crate::{database::Store, inbox::Hub, model::*};
use base64::{engine::general_purpose::STANDARD, Engine};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

pub const MAX_PAYLOAD: usize = 4 << 20;
const LARGE: Error = Error(413, "payload too large");
const BAD_URI: Error = Error(400, "invalid API URI");
pub struct Directory {
    pub db: Store,
    pub hub: Hub,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct Rpc {
    method: String,
    #[serde(rename = "URI")]
    uri: String,
    body: Option<String>,
}
#[derive(Deserialize)]
struct Batch {
    chunks: Vec<Placement>,
}
#[derive(Deserialize)]
struct ConfirmBatch {
    recipient_id: String,
    chunks: Vec<Receipt>,
}
#[derive(Serialize)]
#[serde(rename_all = "PascalCase")]
pub struct Response {
    status: u16,
    header: BTreeMap<&'static str, [String; 1]>,
    body: String,
}
impl Response {
    fn payload(status: u16, body: &[u8]) -> Self {
        let mut header = BTreeMap::new();
        if status != 204 {
            header.insert("Content-Type", ["application/json".into()]);
        }
        Self {
            status,
            header,
            body: STANDARD.encode(body),
        }
    }
    fn json<T: Serialize>(v: T) -> Result<Self> {
        Ok(Self::payload(
            200,
            &huginn_wire::wire_json(&v).map_err(|_| INTERNAL)?,
        ))
    }
    fn empty() -> Self {
        Self::payload(204, &[])
    }
    fn error(error: Error) -> Self {
        Self::payload(error.0, json!({"error":error.1}).to_string().as_bytes())
    }
    fn chunks(mut rows: Vec<Chunk>, offset: Option<&str>) -> Result<Self> {
        let Some(raw) = offset else {
            return Self::json(&rows);
        };
        let start = raw
            .parse::<usize>()
            .ok()
            .filter(|n| *n <= rows.len())
            .ok_or(Error(400, "invalid chunk offset"))?;
        rows.sort_unstable_by(|a, b| {
            (
                &a.file_id,
                a.chunk_index,
                &a.peer_id,
                a.created_at,
                &a.hash,
                &a.sender_id,
                &a.recipient_id,
            )
                .cmp(&(
                    &b.file_id,
                    b.chunk_index,
                    &b.peer_id,
                    b.created_at,
                    &b.hash,
                    &b.sender_id,
                    &b.recipient_id,
                ))
        });
        let mut length = (rows.len() - start).min(4096);
        let mut response = loop {
            let bytes =
                huginn_wire::wire_json(&rows[start..start + length]).map_err(|_| INTERNAL)?;
            if bytes.len() <= MAX_PAYLOAD / 2 {
                break Self::payload(200, &bytes);
            }
            if length <= 1 {
                return Err(LARGE);
            }
            length /= 2;
        };
        if start > 0 || length < rows.len() {
            let mut digest = Sha256::new();
            digest.update(huginn_wire::wire_json(&rows).map_err(|_| INTERNAL)?);
            digest.update(b"\n");
            response
                .header
                .insert("ETag", [format!("\"{:x}\"", digest.finalize())]);
        }
        let end = start + length;
        if end < rows.len() {
            response
                .header
                .insert("X-Muninn-Next-Offset", [end.to_string()]);
        }
        Ok(response)
    }
}

fn parse<T: DeserializeOwned>(bytes: &[u8]) -> Result<T> {
    serde_json::from_slice(bytes).map_err(|_| Error(400, "invalid JSON body"))
}
fn heartbeat(body: &[u8]) -> Result<i32> {
    if body.is_empty() {
        return Ok(0);
    }
    let object: serde_json::Map<String, Value> = parse(body)?;
    match object.get("ttl_seconds") {
        None => Ok(0),
        Some(value) => value
            .as_u64()
            .and_then(|n| i32::try_from(n).ok())
            .ok_or(Error(400, "invalid ttl_seconds")),
    }
}
fn check_uri(uri: &str) -> Result<()> {
    if !uri.starts_with('/')
        || uri.starts_with("//")
        || uri.len() > 8192
        || uri.contains(['#', '\n', '\r', '\0'])
    {
        return Err(BAD_URI);
    }
    let bytes = uri.as_bytes();
    for (i, b) in bytes.iter().enumerate() {
        if *b == b'%'
            && !bytes
                .get(i + 1..i + 3)
                .is_some_and(|s| s.iter().all(u8::is_ascii_hexdigit))
        {
            return Err(BAD_URI);
        }
    }
    Ok(())
}

impl Directory {
    pub async fn process(&self, remote: &str, link: [u8; 16], raw: &[u8]) -> Vec<u8> {
        let response = self
            .dispatch(remote, link, raw)
            .await
            .unwrap_or_else(Response::error);
        let body = serde_json::to_vec(&response).expect("serializable RPC response");
        if body.len() > MAX_PAYLOAD {
            serde_json::to_vec(&Response::error(LARGE)).expect("serializable error")
        } else {
            body
        }
    }

    async fn dispatch(&self, remote: &str, link: [u8; 16], raw: &[u8]) -> Result<Response> {
        if remote.is_empty() {
            return Err(FORBIDDEN);
        }
        if raw.len() > MAX_PAYLOAD {
            return Err(LARGE);
        }
        let req: Rpc = parse(raw)?;
        check_uri(&req.uri)?;
        let body = STANDARD
            .decode(req.body.unwrap_or_default())
            .map_err(|_| Error(400, "invalid body"))?;
        if body.len() > MAX_PAYLOAD / 2 {
            return Err(LARGE);
        }
        let (path, query) = req.uri.split_once('?').unwrap_or((&req.uri, ""));
        let segments = path
            .trim_matches('/')
            .split('/')
            .map(|s| {
                percent_encoding::percent_decode_str(s)
                    .decode_utf8()
                    .map_err(|_| BAD_URI)
            })
            .collect::<Result<Vec<_>>>()?;
        let path: Vec<&str> = segments.iter().map(|s| s.as_ref()).collect();
        let mut params = BTreeMap::new();
        for (k, v) in url::form_urlencoded::parse(query.as_bytes()) {
            if params.insert(k, v).is_some() {
                return Err(Error(400, "duplicate query parameter"));
            }
        }
        let param = |k: &str| params.get(k).map(|v| v.as_ref());
        let required = |k: &str| {
            param(k)
                .filter(|v| !v.is_empty())
                .ok_or(Error(400, "missing parameter"))
        };
        let db = &self.db;
        match (req.method.as_str(), path.as_slice()) {
            ("GET", ["live"]) => Response::json(json!({"status":"ok"})),
            ("GET", ["health" | "ready"]) => {
                if db.ready().await {
                    Response::json(json!({"status":"ok"}))
                } else {
                    Ok(Response::payload(503, br#"{"status":"unavailable"}"#))
                }
            }
            ("GET", ["api", "v1", "peers"]) => Response::json(db.list(None).await?),
            ("POST", ["api", "v1", "peers"]) => {
                db.register(remote, parse(&body)?).await?;
                Response::json("")
            }
            ("GET", ["api", "v1", "peers", "best"] | ["api", "v1", "peers", "best", "thick"]) => {
                let n = param("n")
                    .filter(|s| !s.is_empty())
                    .unwrap_or("10")
                    .parse::<i64>()
                    .ok()
                    .filter(|n| *n > 0)
                    .ok_or(Error(400, "invalid n"))?;
                Response::json(db.list(Some((n, path.len() == 5))).await?)
            }
            ("GET", ["api", "v1", "peers", id]) => Response::json(db.peer(id).await?),
            ("GET", ["api", "v1", "keys", login]) => {
                Response::json(db.by_key(login, required("signature")?).await?)
            }
            ("DELETE", ["api", "v1", "peers", id]) => {
                if *id != remote {
                    return Err(FORBIDDEN);
                }
                db.delete(id).await?;
                Ok(Response::empty())
            }
            ("POST", ["api", "v1", "peers", id, "heartbeat"]) => {
                if *id != remote {
                    return Err(FORBIDDEN);
                }
                Response::json(db.heartbeat(id, heartbeat(&body)?).await?)
            }
            ("POST", ["api", "v1", "peers", id, "chunk-reports"]) => {
                Response::json(db.report(remote, id, parse(&body)?).await?)
            }
            ("POST", ["api", "v1", "chunks", "confirm"]) => {
                Response::json(db.confirm(parse(&body)?).await?)
            }
            ("POST", ["api", "v1", "chunks", "confirm-batch"]) => {
                let batch: ConfirmBatch = parse(&body)?;
                for mut r in batch.chunks {
                    r.recipient_id.clone_from(&batch.recipient_id);
                    db.confirm(r).await?;
                }
                Ok(Response::empty())
            }
            ("POST", ["api", "v1", "chunks", "read"]) => {
                Response::json(db.read(parse(&body)?).await?)
            }
            ("POST", ["api", "v1", "inbox", "watch"]) => {
                if body.len() > 256 << 10 {
                    return Err(Error(400, "invalid subscription"));
                }
                Response::json(self.hub.watch(db, remote, link, parse(&body)?).await?)
            }
            ("PUT", ["api", "v1", "files", file, "chunks", index]) => {
                let mut placement: Placement = parse(&body)?;
                placement.chunk_index = index.parse().map_err(|_| INVALID)?;
                let changed = db.place(remote, file, vec![placement]).await?;
                self.hub.changed(&changed);
                Ok(Response::empty())
            }
            ("POST", ["api", "v1", "files", file, "chunks"]) => {
                let batch: Batch = parse(&body)?;
                let changed = db.place(remote, file, batch.chunks).await?;
                self.hub.changed(&changed);
                Ok(Response::empty())
            }
            ("GET", ["api", "v1", "files", file, "chunks"]) => {
                Response::chunks(db.chunks(file, None).await?, param("offset"))
            }
            ("GET", ["api", "v1", "recipient", "chunks"]) => {
                let from = param("date_from")
                    .unwrap_or("0")
                    .parse::<i64>()
                    .ok()
                    .filter(|d| *d >= -1)
                    .ok_or(Error(400, "invalid date_from"))?;
                Response::chunks(
                    db.chunks(required("recipient_id")?, Some(from)).await?,
                    param("offset"),
                )
            }
            _ => Err(Error(404, "unknown route")),
        }
    }
}

#[test]
fn paging_is_opt_in_and_keeps_a_stable_version() {
    let rows = || {
        (0..4100)
            .rev()
            .map(|i| Chunk {
                file_id: "file".to_owned(),
                chunk_index: i,
                sender_id: "source".to_owned(),
                recipient_id: "recipient".to_owned(),
                hash: "0123456789abcdef".to_owned(),
                peer_id: "holder".to_owned(),
                persist: false,
                confirmed: false,
                readed: false,
                created_at: 1,
                updated_at: 1,
                ttl: 3600,
            })
            .collect()
    };
    let decode = |r: &Response| -> Vec<Value> {
        serde_json::from_slice(&STANDARD.decode(&r.body).unwrap()).unwrap()
    };
    let all = Response::chunks(rows(), None).unwrap();
    assert_eq!(decode(&all).len(), 4100);
    assert!(!all.header.contains_key("X-Muninn-Next-Offset"));
    let first = Response::chunks(rows(), Some("0")).unwrap();
    assert_eq!(decode(&first)[0]["chunk_index"], 0);
    let next = &first.header["X-Muninn-Next-Offset"][0];
    assert_eq!(next, "4096");
    let last = Response::chunks(rows(), Some(next)).unwrap();
    assert_eq!(decode(&last)[0]["chunk_index"], 4096);
    assert_eq!(first.header["ETag"], last.header["ETag"]);
    assert!(!last.header.contains_key("X-Muninn-Next-Offset"));
    assert!(matches!(
        Response::chunks(rows(), Some("-1")),
        Err(Error(400, _))
    ));
}
