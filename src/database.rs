//! The schema and migration IDs are shared with existing Muninn installations.
use crate::model::now;
use anyhow::{bail, ensure, Context};
use sha2::{Digest, Sha256};
use sqlx::{any::AnyPoolOptions, Any, AnyPool, AssertSqlSafe, Transaction};
use std::time::Duration;

mod postgres;
pub(crate) use postgres::connection_url;

#[derive(Clone)]
pub struct Store {
    pub db: AnyPool,
    begin: &'static str,
}

macro_rules! migrations{
    ($($name:literal),*)=>{&[$((
        $name,include_str!(concat!("../internal/store/migrations/sqlite/",$name,".sql")),
        include_str!(concat!("../internal/store/migrations/postgres/",$name,".sql"))
    )),*]}
}
const MIGRATIONS: &[(&str, &str, &str)] = migrations!(
    "001_initial_schema",
    "003_add_persist",
    "004_add_confirmed",
    "006_add_readed",
    "007_add_chunk_ttl",
    "008_add_updated_at",
    "009_add_login",
    "010_backfill_peer_login",
    "011_chunk_placements",
    "012_chunk_ttl"
);

struct SQLite {
    url: String,
    timeout: u32,
    foreign_keys: &'static str,
    in_memory: bool,
    journal: &'static str,
    synchronous: Option<&'static str>,
    begin: &'static str,
}
impl SQLite {
    fn parse(raw: &str) -> anyhow::Result<Self> {
        let dsn = raw.strip_prefix("file:").unwrap_or(raw);
        let (file, query) = dsn.split_once('?').unwrap_or((dsn, ""));
        ensure!(!file.is_empty(), "missing SQLite database");
        let mut url = if file == ":memory:" {
            url::Url::parse("sqlite::memory:")?
        } else {
            // Use an absolute, escaped filename so '?' or '#' cannot introduce DSN options.
            let absolute = std::path::absolute(file)?;
            let mut url = url::Url::parse("sqlite:///")?;
            url.set_path(absolute.to_str().context("SQLite filename must be UTF-8")?);
            url
        };
        let mut timeout = 5000;
        let mut journal = "PRAGMA journal_mode=WAL";
        let mut synchronous = None;
        let mut begin = "BEGIN IMMEDIATE";
        let mut mode = false;
        let mut foreign_keys = "PRAGMA foreign_keys=ON";
        let mut in_memory = file == ":memory:";
        for (k, v) in url::form_urlencoded::parse(query.as_bytes()) {
            let (key, value) = if k == "_pragma" {
                let pragma = v.trim();
                if let Some((key, arg)) = pragma.split_once('(') {
                    (key, arg.strip_suffix(')').context("invalid SQLite pragma")?)
                } else {
                    pragma.split_once('=').context("invalid SQLite pragma")?
                }
            } else {
                (k.as_ref(), v.as_ref())
            };
            let value = value.trim();
            match key.trim().to_ascii_lowercase().as_str() {
                "mode" | "cache" | "immutable" | "vfs" => {
                    mode |= key == "mode";
                    in_memory |= key == "mode" && value == "memory";
                    url.query_pairs_mut().append_pair(key, value);
                }
                "foreign_keys" | "_foreign_keys" | "_fk" => {
                    foreign_keys = match value.to_ascii_lowercase().as_str() {
                        "1" | "on" | "true" | "yes" => "PRAGMA foreign_keys=ON",
                        "0" | "off" | "false" | "no" => "PRAGMA foreign_keys=OFF",
                        _ => bail!("unsupported SQLite foreign key mode"),
                    }
                }
                "_timeout" | "_busy_timeout" | "busy_timeout" => timeout = value.parse()?,
                "_sync" | "_synchronous" | "synchronous" => {
                    synchronous = Some(match value.to_ascii_lowercase().as_str() {
                        "0" | "off" => "PRAGMA synchronous=OFF",
                        "1" | "normal" => "PRAGMA synchronous=NORMAL",
                        "2" | "full" => "PRAGMA synchronous=FULL",
                        "3" | "extra" => "PRAGMA synchronous=EXTRA",
                        _ => bail!("unsupported SQLite synchronous mode"),
                    });
                }
                "_journal" | "_journal_mode" | "journal_mode" => {
                    journal = match value.to_ascii_lowercase().as_str() {
                        "wal" => "PRAGMA journal_mode=WAL",
                        "delete" => "PRAGMA journal_mode=DELETE",
                        "truncate" => "PRAGMA journal_mode=TRUNCATE",
                        "persist" => "PRAGMA journal_mode=PERSIST",
                        "memory" => "PRAGMA journal_mode=MEMORY",
                        _ => bail!("unsupported SQLite journal mode"),
                    }
                }
                "_txlock" => {
                    begin = match value.to_ascii_lowercase().as_str() {
                        "immediate" => "BEGIN IMMEDIATE",
                        "deferred" => "BEGIN DEFERRED",
                        "exclusive" => "BEGIN EXCLUSIVE",
                        _ => bail!("unsupported SQLite transaction mode"),
                    }
                }
                _ => bail!("unsupported SQLite DSN option"),
            }
        }
        if file != ":memory:" && !mode {
            url.query_pairs_mut().append_pair("mode", "rwc");
        }
        Ok(Self {
            url: url.to_string(),
            timeout,
            journal,
            synchronous,
            begin,
            foreign_keys,
            in_memory,
        })
    }
}

impl Store {
    pub async fn open(driver: &str, dsn: &str) -> anyhow::Result<Self> {
        sqlx::any::install_default_drivers();
        let builder = AnyPoolOptions::new().acquire_timeout(Duration::from_secs(8));
        let postgres = driver == "postgres";
        let (db, begin) = match driver {
            "postgres" => {
                let url = connection_url(dsn)?;
                (builder.max_connections(8).connect(&url).await?, "BEGIN")
            }
            "sqlite" | "internal" => {
                let options = SQLite::parse(match (driver, dsn) {
                    ("internal", _) => ":memory:",
                    (_, "") => "muninn.db",
                    (_, path) => path,
                })?;
                let journal = options.journal;
                let synchronous = options.synchronous;
                let ms = options.timeout;
                let foreign_keys = options.foreign_keys;
                // Keep one permanent connection for memory databases. File-backed WAL
                // readers can run concurrently with a pending write transaction.
                let builder = if options.in_memory {
                    builder
                        .max_connections(1)
                        .idle_timeout(None)
                        .max_lifetime(None)
                        .test_before_acquire(false)
                } else {
                    builder.max_connections(4)
                };
                let db = builder
                    .after_connect(move |conn, _| {
                        Box::pin(async move {
                            // ms is a parsed u32. SQLite does not accept bind variables in a PRAGMA.
                            sqlx::query(AssertSqlSafe(format!("PRAGMA busy_timeout={ms}")))
                                .execute(&mut *conn)
                                .await?;
                            sqlx::query(journal).execute(&mut *conn).await?;
                            if let Some(sql) = synchronous {
                                sqlx::query(sql).execute(&mut *conn).await?;
                            }
                            sqlx::query(foreign_keys).execute(&mut *conn).await?;
                            Ok(())
                        })
                    })
                    .connect(&options.url)
                    .await?;
                (db, options.begin)
            }
            _ => bail!("unsupported store driver"),
        };
        let store = Self { db, begin };
        store.migrate(postgres).await?;
        Ok(store)
    }

    pub async fn write(&self) -> sqlx::Result<Transaction<'static, Any>> {
        self.db.begin_with(self.begin).await
    }

    async fn migrate(&self, postgres: bool) -> anyhow::Result<()> {
        sqlx::query(
            "CREATE TABLE IF NOT EXISTS schema_version (
            id TEXT PRIMARY KEY, author TEXT NOT NULL, description TEXT NOT NULL DEFAULT '',
            applied_at BIGINT NOT NULL, checksum TEXT NOT NULL DEFAULT '')",
        )
        .execute(&self.db)
        .await?;
        for &(name, sqlite, pg) in MIGRATIONS {
            let (id, description) = name.split_once('_').expect("migration prefix");
            let mut tx = self.write().await?;
            if postgres {
                sqlx::query("LOCK TABLE schema_version IN SHARE ROW EXCLUSIVE MODE")
                    .execute(&mut *tx)
                    .await?;
            }
            if sqlx::query("SELECT id FROM schema_version WHERE id=$1")
                .bind(id)
                .fetch_optional(&mut *tx)
                .await?
                .is_none()
            {
                let has_ttl = if postgres && id == "007" {
                    sqlx::query(
                        "SELECT 1 FROM pg_attribute WHERE attrelid='chunks'::regclass
                     AND attname='ttl' AND NOT attisdropped",
                    )
                    .fetch_optional(&mut *tx)
                    .await?
                    .is_some()
                } else {
                    false
                };
                sqlx::raw_sql(if postgres { pg } else { sqlite })
                    .execute(&mut *tx)
                    .await
                    .with_context(|| format!("migration {id}"))?;
                if id == "007" && !has_ttl {
                    sqlx::query("UPDATE chunks SET ttl=0")
                        .execute(&mut *tx)
                        .await?;
                }
                let digest = Sha256::digest(format!("{}|{}", sqlite.trim(), pg.trim()));
                sqlx::query(
                    "INSERT INTO schema_version (id,author,description,applied_at,checksum)
                    VALUES ($1,'muninn',$2,$3,$4)",
                )
                .bind(id)
                .bind(description.replace('_', " "))
                .bind(now())
                .bind(hex::encode(&digest[..8]))
                .execute(&mut *tx)
                .await?;
            }
            tx.commit().await?;
        }
        Ok(())
    }

    pub async fn ready(&self) -> bool {
        let probe = sqlx::query(
            "UPDATE peers SET last_seen=last_seen WHERE 1=0 AND EXISTS (SELECT 1 FROM chunks)",
        )
        .execute(&self.db);
        matches!(
            tokio::time::timeout(Duration::from_millis(500), probe).await,
            Ok(Ok(_))
        )
    }

    pub async fn purge(&self) -> sqlx::Result<u64> {
        let mut tx = self.write().await?;
        let n = sqlx::query("DELETE FROM chunks WHERE created_at+ttl <= $1")
            .bind(now())
            .execute(&mut *tx)
            .await?
            .rows_affected();
        sqlx::query("DELETE FROM chunk_reports WHERE NOT EXISTS (SELECT 1 FROM chunks
            WHERE chunks.file_id=chunk_reports.file_id AND chunks.chunk_index=chunk_reports.chunk_index
              AND chunks.holder_peer_id=chunk_reports.reporter_id)").execute(&mut *tx).await?;
        tx.commit().await?;
        Ok(n)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sqlx::Row;

    #[tokio::test]
    async fn applies_synchronous_to_each_sqlite_connection() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        for (index, (arg, expected)) in [
            ("_pragma=synchronous(NORMAL)", 1),
            ("_pragma=synchronous%3DFULL", 2),
            ("_synchronous=3", 3),
            ("_sync=off", 0),
        ]
        .into_iter()
        .enumerate()
        {
            let name = format!("file:{}/test{index}.db?{arg}", dir.path().display());
            let st = Store::open("sqlite", &name).await?;
            let mut first = st.db.acquire().await?;
            let mut second = st.db.acquire().await?;
            for connection in [&mut first, &mut second] {
                let row = sqlx::query("PRAGMA synchronous")
                    .fetch_one(&mut **connection)
                    .await?;
                assert_eq!(row.try_get::<i32, _>(0)?, expected);
            }
        }
        for option in [
            "_pragma=synchronous(UNKNOWN)",
            "_pragma=synchronous(NORMAL",
            "_pragma=synchronous(NORMAL)%3BDROP%20TABLE%20chunks",
            "_sync=1%3BSELECT%201",
        ] {
            assert!(SQLite::parse(&format!("file:x?{option}")).is_err());
        }
        Ok(())
    }

    #[tokio::test]
    async fn migrates_old_rows_once() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let file = dir.path().join("directory.sqlite");
        let name = file.to_str().unwrap();
        let st = Store::open("sqlite", name).await?;
        assert!(st.ready().await);
        sqlx::query("DELETE FROM schema_version WHERE id='012'")
            .execute(&st.db)
            .await?;
        sqlx::query(
            "INSERT INTO chunks (file_id,chunk_index,expected_hash,created_at,ttl,updated_at)
             VALUES ('first',0,'h',7,0,13),('second',0,'h',9,120,14)",
        )
        .execute(&st.db)
        .await?;
        st.db.close().await;
        for _ in 0..2 {
            let st = Store::open("sqlite", name).await?;
            let rows = sqlx::query("SELECT created_at,ttl,updated_at FROM chunks ORDER BY file_id")
                .fetch_all(&st.db)
                .await?;
            assert_eq!(rows[0].try_get::<i32, _>("ttl")?, 31_536_000);
            assert_eq!(rows[0].try_get::<i32, _>("updated_at")?, 13);
            assert_eq!(rows[1].try_get::<i64, _>("created_at")?, 9);
            assert_eq!(rows[1].try_get::<i32, _>("ttl")?, 120);
            assert!(rows[0].try_get::<i64, _>("created_at")? >= now() - 60);
            st.db.close().await;
        }
        Ok(())
    }
}
