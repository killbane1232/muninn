use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sqlx::{any::AnyRow, Row};

#[derive(Debug, Clone, Copy)]
pub struct Error(pub u16, pub &'static str);
pub type Result<T> = std::result::Result<T, Error>;
pub const INVALID: Error = Error(400, "invalid chunk data");
pub const ABSENT: Error = Error(404, "peer not found");
pub const MISSING: Error = Error(404, "chunk hash not registered");
pub const INTERNAL: Error = Error(500, "internal error");
pub const UNAVAILABLE: Error = Error(503, "directory unavailable");
pub const FORBIDDEN: Error = Error(403, "invalid identity binding");

impl From<sqlx::Error> for Error {
    fn from(_: sqlx::Error) -> Self {
        INTERNAL
    }
}
pub fn verify(public: &str, signature: &str, data: impl AsRef<[u8]>) -> Result<()> {
    huginn_wire::verify(public, data.as_ref(), signature.trim())
        .map_err(|_| Error(401, "invalid signature"))
}
pub fn account(key: &str) -> Result<(&str, &str)> {
    key.split_once(':')
        .filter(|(login, public)| !login.is_empty() && !public.is_empty())
        .ok_or(Error(400, "invalid key"))
}
pub fn now() -> i64 {
    Utc::now().timestamp()
}

#[derive(Serialize, Debug)]
pub struct Peer {
    pub id: String,
    pub login: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub encryption_key: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub signature_key: String,
    pub last_seen: DateTime<Utc>,
    pub ttl_seconds: i32,
    #[serde(rename = "QualityScore")]
    pub quality_score: i64,
    #[serde(rename = "Quality")]
    pub quality: Quality,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub peer_flag: String,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub is_fake: bool,
}
impl Peer {
    pub fn from_row(row: AnyRow) -> Result<Self> {
        Ok(Self {
            id: row.try_get("id")?,
            login: row.try_get("login")?,
            encryption_key: row.try_get("encryption_key")?,
            signature_key: row.try_get("signature_key")?,
            last_seen: DateTime::from_timestamp(row.try_get("last_seen")?, 0).ok_or(INTERNAL)?,
            ttl_seconds: row.try_get("ttl_seconds")?,
            quality_score: row.try_get("quality_score")?,
            quality: Quality {
                valid_reports: row.try_get("quality_valid")?,
                invalid_reports: row.try_get("quality_invalid")?,
            },
            peer_flag: row.try_get("peer_flag")?,
            is_fake: row.try_get::<i32, _>("is_fake")? != 0,
        })
    }
}
#[derive(Serialize, Debug)]
pub struct Quality {
    pub valid_reports: i64,
    pub invalid_reports: i64,
}

fn zero(ttl: &i32) -> bool {
    *ttl == 0
}

// The order and omission rules define the v1 signature input.
#[derive(Serialize, Deserialize, Default)]
#[serde(default)]
pub struct Registration {
    #[serde(skip_serializing)]
    pub rns_binding: String,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub muninn_servers: Vec<String>,
    pub id: String,
    pub login: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub encryption_key: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub signature_key: String,
    #[serde(skip_serializing_if = "zero")]
    pub ttl_seconds: i32,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub peer_flag: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub fake: Option<bool>,
}
impl Registration {
    pub fn authorize(&self, remote: &str) -> Result<()> {
        if self.fake == Some(true) {
            if self.id.len() != 36 || uuid::Uuid::parse_str(&self.id).is_err() {
                return Err(FORBIDDEN);
            }
        } else if self.id != remote {
            return Err(FORBIDDEN);
        }
        let mut bytes = b"huginn/rns-registration/v1\n".to_vec();
        bytes.extend(huginn_wire::wire_json(self).map_err(|_| INTERNAL)?);
        verify(&self.signature_key, &self.rns_binding, bytes).map_err(|_| FORBIDDEN)
    }
}

#[derive(Deserialize, Default)]
#[serde(default)]
pub struct Placement {
    pub chunk_index: i32,
    pub sender_id: String,
    pub recipient_id: String,
    pub hash: String,
    pub signature: String,
    pub peer_id: String,
    pub persist: bool,
    pub ttl: i32,
}
pub fn normalize_hash(hash: &str) -> Result<String> {
    let s = hash.trim();
    if s.len() != 16 || !s.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(INVALID);
    }
    Ok(s.to_ascii_lowercase())
}
impl Placement {
    pub fn normalize(&mut self) -> Result<()> {
        self.sender_id = self.sender_id.trim().into();
        self.recipient_id = self.recipient_id.trim().into();
        self.peer_id = self.peer_id.trim().into();
        if self.peer_id.is_empty()
            || self.sender_id.is_empty()
            || (!self.persist && self.recipient_id.is_empty())
            || self.chunk_index < 0
            || self.signature.trim().is_empty()
        {
            return Err(INVALID);
        }
        self.hash = normalize_hash(&self.hash)?;
        if self.ttl <= 0 {
            self.ttl = if self.persist { 31_536_000 } else { 86_400 }
        }
        Ok(())
    }
}

#[derive(Serialize, Debug)]
pub struct Chunk {
    pub file_id: String,
    pub chunk_index: i32,
    pub sender_id: String,
    pub recipient_id: String,
    pub hash: String,
    pub peer_id: String,
    pub persist: bool,
    pub confirmed: bool,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub readed: bool,
    pub created_at: i64,
    pub updated_at: i64,
    pub ttl: i32,
}
impl Chunk {
    pub fn from_row(r: AnyRow) -> Result<Self> {
        Ok(Self {
            file_id: r.try_get("file_id")?,
            chunk_index: r.try_get("chunk_index")?,
            sender_id: r.try_get("sender_id")?,
            recipient_id: r.try_get("recipient_id")?,
            hash: r.try_get("expected_hash")?,
            peer_id: r.try_get("holder_peer_id")?,
            persist: r.try_get::<i32, _>("persist")? != 0,
            confirmed: r.try_get::<i32, _>("confirmed")? != 0,
            readed: r.try_get::<i32, _>("readed")? != 0,
            created_at: r.try_get("created_at")?,
            updated_at: r.try_get("updated_at")?,
            ttl: r.try_get("ttl")?,
        })
    }
}
#[derive(Deserialize)]
pub struct Receipt {
    #[serde(default)]
    pub recipient_id: String,
    #[serde(default)]
    pub reporter_id: String,
    pub file_id: String,
    #[serde(default)]
    pub chunk_index: i32,
    #[serde(default)]
    pub hash: String,
    pub signature: String,
}
impl Receipt {
    pub fn validate(&mut self) -> Result<()> {
        self.file_id = self.file_id.trim().into();
        self.hash = normalize_hash(&self.hash)?;
        if self.file_id.is_empty() || self.chunk_index < 0 || self.signature.trim().is_empty() {
            return Err(INVALID);
        }
        Ok(())
    }
}
