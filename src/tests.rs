use super::*;
use huginn_wire::KeyFile;
use serde_json::{json, Value};
use sqlx::{query, Row};

const PEERS: &str = "/api/v1/peers";
const WATCH: &str = "/api/v1/inbox/watch";
const FILE: &str = "/api/v1/files/file/chunks";
const HASH: &str = "0123456789abcdef";

async fn memory() -> Directory {
    Directory {
        db: Store::open("internal", "").await.unwrap(),
        hub: Default::default(),
    }
}

async fn rpc(
    d: &Directory,
    peer: &str,
    method: &str,
    uri: &str,
    body: &Value,
    status: u16,
) -> Value {
    let request = json!({"Method":method,"URI":uri,
        "Body":if body.is_null(){String::new()}else{STANDARD.encode(body.to_string())}
    });
    let raw = d
        .process(peer, [7; 16], request.to_string().as_bytes())
        .await;
    let response: Value = serde_json::from_slice(&raw).unwrap();
    let body = STANDARD.decode(response["Body"].as_str().unwrap()).unwrap();
    assert_eq!(
        response["Status"],
        status,
        "{peer} {method} {uri}: {}",
        String::from_utf8_lossy(&body)
    );
    if body.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&body).unwrap()
    }
}

async fn register(d: &Directory, peer: &str, flag: &str) -> KeyFile {
    let keys = KeyFile::generate();
    let signed = keys.registration(peer, peer, flag, &[], false).unwrap();
    rpc(d, peer, "POST", PEERS, &signed, 200).await;
    keys
}

fn placement(sender: &KeyFile, recipient: &str, index: i32) -> Value {
    let sig = sender
        .sign(format!("muninn/expected/v1\nfile\n{index}\n{HASH}").as_bytes())
        .unwrap();
    json!({"chunk_index":index,"sender_id":sender.account_key("source"),
        "recipient_id":recipient,"peer_id":"holder","hash":HASH,"signature":sig})
}

#[tokio::test]
async fn authenticated_identity_and_group_namespace() -> Result<()> {
    let d = memory().await;
    let keys = KeyFile::generate();
    let mut reg = keys.registration(
        "device",
        "a & b",
        "thick",
        &["rns://directory".into()],
        false,
    )?;
    rpc(&d, "device", "POST", PEERS, &reg, 200).await;
    rpc(&d, "another", "POST", PEERS, &reg, 403).await;
    reg["login"] = json!("tampered");
    rpc(&d, "device", "POST", PEERS, &reg, 403).await;
    let other = KeyFile::generate().registration("device", "a & b", "thin", &[], false)?;
    rpc(&d, "device", "POST", PEERS, &other, 403).await;
    let signature =
        url::form_urlencoded::byte_serialize(keys.sign_public.as_bytes()).collect::<String>();
    let uri = format!("/api/v1/keys/a%20%26%20b?signature={signature}");
    let rows = rpc(&d, "another", "GET", &uri, &Value::Null, 200).await;
    assert_eq!(rows[0]["id"], "device");
    for id in ["device", "ce129409048c4217a08966e1088e02ae"] {
        rpc(
            &d,
            "another",
            "POST",
            PEERS,
            &keys.registration(id, "group", "thick", &[], true)?,
            403,
        )
        .await;
    }
    let id = uuid::Uuid::new_v4().to_string();
    rpc(
        &d,
        "another",
        "POST",
        PEERS,
        &keys.registration(&id, "group", "thick", &[], true)?,
        200,
    )
    .await;
    assert!(d.db.peer(&id).await.unwrap().is_fake);
    assert_eq!(d.db.list(None).await.unwrap().len(), 1);
    rpc(
        &d,
        "another",
        "DELETE",
        "/api/v1/peers/device",
        &Value::Null,
        403,
    )
    .await;
    rpc(
        &d,
        "device",
        "DELETE",
        "/api/v1/peers/device",
        &Value::Null,
        204,
    )
    .await;
    rpc(
        &d,
        "device",
        "GET",
        "/api/v1/peers/device",
        &Value::Null,
        404,
    )
    .await;
    Ok(())
}

#[tokio::test]
async fn heartbeat_and_query_validation() -> Result<()> {
    let d = memory().await;
    register(&d, "holder", "thick").await;
    query("UPDATE peers SET last_seen=0")
        .execute(&d.db.db)
        .await?;
    let uri = "/api/v1/peers/holder/heartbeat";
    rpc(&d, "other", "POST", uri, &Value::Null, 403).await;
    for ttl in [
        json!(-1),
        json!(2147483648u64),
        json!(3.1),
        json!("1"),
        Value::Null,
    ] {
        rpc(&d, "holder", "POST", uri, &json!({"ttl_seconds":ttl}), 400).await;
    }
    assert!(d.db.list(None).await.unwrap().is_empty());
    rpc(&d, "holder", "POST", uri, &json!({"ttl_seconds":120}), 200).await;
    assert_eq!(
        rpc(&d, "holder", "POST", uri, &Value::Null, 200).await["ttl_seconds"],
        120
    );
    for value in [
        "",
        "bad",
        "-2",
        "%xx",
        "1.5",
        "3&date_from=2",
        "9223372036854775808",
        "-1",
        "0",
        "12",
    ] {
        let uri = format!("/api/v1/recipient/chunks?recipient_id=test&date_from={value}");
        let code = if matches!(value, "-1" | "0" | "12") {
            200
        } else {
            400
        };
        rpc(&d, "holder", "GET", &uri, &Value::Null, code).await;
    }
    Ok(())
}

#[tokio::test]
async fn subscriptions_preserve_concurrent_changes_and_require_proof() -> Result<()> {
    let d = memory().await;
    rpc(&d, "holder", "POST", WATCH, &json!({}), 428).await;
    let holder = register(&d, "holder", "thick").await;
    let key = holder.account_key("holder");
    let sender = register(&d, "source", "thin").await;
    rpc(&d, "holder", "POST", WATCH, &json!({"cursor":"stale"}), 409).await;
    rpc(
        &d,
        "holder",
        "POST",
        WATCH,
        &json!({"recipients":[holder.inbox_recipient("other",&key)?]}),
        403,
    )
    .await;
    let watch = json!({"recipients":[holder.inbox_recipient("holder",&key)?]});
    let initial = rpc(&d, "holder", "POST", WATCH, &watch, 200).await;
    assert_eq!(initial["changed"], json!([key]));
    let ack = json!({"cursor":initial["cursor"]});
    assert_eq!(
        rpc(&d, "holder", "POST", WATCH, &ack, 200).await["changed"],
        json!([])
    );
    rpc(
        &d,
        "source",
        "POST",
        FILE,
        &json!({"chunks":[placement(&sender,"other",2)]}),
        204,
    )
    .await;
    assert!(d.hub.drain().is_empty());
    for i in 0..2 {
        rpc(
            &d,
            "source",
            "POST",
            FILE,
            &json!({"chunks":[placement(&sender,&key,i)]}),
            204,
        )
        .await;
    }
    assert_eq!(d.hub.drain(), vec![[7; 16]]);
    let replay = rpc(&d, "holder", "POST", WATCH, &ack, 200).await;
    assert_eq!(replay["changed"], json!([key]));
    assert_ne!(replay["cursor"], initial["cursor"]);
    assert_eq!(
        rpc(&d, "holder", "POST", WATCH, &replay, 200).await["changed"],
        json!([])
    );
    Ok(())
}

async fn lifecycle(d: Directory) -> Result<()> {
    assert!(d.db.ready().await);
    let source = register(&d, "source", "thin").await;
    let holder = register(&d, "holder", "thick").await;
    let recipient = holder.account_key("holder");
    let top = rpc(
        &d,
        "holder",
        "GET",
        "/api/v1/peers/best/thick?n=1",
        &Value::Null,
        200,
    )
    .await;
    assert_eq!(top[0]["id"], "holder");
    let good = placement(&source, &recipient, 0);
    let mut bad = placement(&source, &recipient, 1);
    bad["signature"] = json!("broken");
    rpc(
        &d,
        "source",
        "POST",
        FILE,
        &json!({"chunks":[good,bad]}),
        401,
    )
    .await;
    assert!(d.db.chunks("file", None).await.unwrap().is_empty());
    for _ in 0..2 {
        rpc(
            &d,
            "source",
            "POST",
            FILE,
            &json!({"chunks":[good,good]}),
            204,
        )
        .await;
    }
    let files = d.db.chunks("file", None).await.unwrap();
    assert_eq!(files.len(), 1);
    assert_eq!(files[0].ttl, 86_400);
    let uri = "/api/v1/peers/source/chunk-reports";
    for (hash, delta) in [(HASH, 1), ("1111111111111111", -1)] {
        let sig = holder.sign(format!("muninn/reported/v1\nfile\n0\n{hash}\nsource").as_bytes())?;
        let report = json!({"reporter_id":"holder","file_id":"file","hash":hash,"signature":sig});
        rpc(&d, "source", "POST", uri, &report, 403).await;
        let (first, second) = tokio::join!(
            rpc(&d, "holder", "POST", uri, &report, 200),
            rpc(&d, "holder", "POST", uri, &report, 200)
        );
        assert_eq!(
            first["delta"].as_i64().unwrap() + second["delta"].as_i64().unwrap(),
            delta
        );
    }
    let sig = holder.sign(format!("muninn/confirmed/v1\nfile\n0\n{HASH}").as_bytes())?;
    let receipt = json!({"file_id":"file","recipient_id":recipient,"hash":HASH,"signature":sig});
    let ack = rpc(
        &d,
        "holder",
        "POST",
        "/api/v1/chunks/confirm",
        &receipt,
        200,
    )
    .await;
    assert_eq!(ack["peer"]["QualityScore"], 1001);
    assert_eq!(
        ack["peer"]["Quality"],
        json!({"valid_reports":2,"invalid_reports":1})
    );
    rpc(
        &d,
        "holder",
        "POST",
        "/api/v1/chunks/confirm-batch",
        &json!({"recipient_id":recipient,"chunks":[receipt]}),
        204,
    )
    .await;
    rpc(
        &d,
        "holder",
        "POST",
        "/api/v1/chunks/read",
        &holder.read_receipt(&recipient, "file")?,
        200,
    )
    .await;
    let files = d.db.chunks(&recipient, Some(-1)).await.unwrap();
    assert!(files[0].confirmed && files[0].readed);
    assert_eq!(d.db.peer("source").await.unwrap().quality_score, 1001);
    query("UPDATE chunks SET created_at=1")
        .execute(&d.db.db)
        .await?;
    assert!(d.db.chunks(&recipient, Some(0)).await.unwrap().is_empty());
    rpc(
        &d,
        "holder",
        "POST",
        "/api/v1/chunks/confirm",
        &receipt,
        404,
    )
    .await;
    assert_eq!(d.db.purge().await?, 1);
    assert!(query("SELECT * FROM chunk_reports")
        .fetch_optional(&d.db.db)
        .await?
        .is_none());

    let mut permanent = placement(&source, "", 0);
    permanent["persist"] = json!(true);
    let put = "/api/v1/files/file/chunks/0";
    rpc(&d, "source", "PUT", put, &permanent, 204).await;
    let files = d.db.chunks("file", None).await.unwrap();
    assert_eq!(files[0].ttl, 31_536_000);
    rpc(
        &d,
        "source",
        "DELETE",
        "/api/v1/peers/source",
        &Value::Null,
        204,
    )
    .await;
    permanent["ttl"] = json!(40_000_000);
    rpc(&d, "other", "PUT", put, &permanent, 404).await;
    rpc(&d, "holder", "PUT", put, &permanent, 204).await;
    assert_eq!(d.db.chunks("file", None).await.unwrap()[0].ttl, 40_000_000);
    query("UPDATE chunks SET created_at=1")
        .execute(&d.db.db)
        .await?;
    rpc(&d, "holder", "PUT", put, &permanent, 404).await;
    d.db.db.close().await;
    Ok(())
}

#[tokio::test]
async fn memory_lifecycle() -> Result<()> {
    lifecycle(memory().await).await
}

#[tokio::test]
async fn sqlite_lifecycle() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let opts = format!(
        "file:{}/test.db?mode=rwc&_pragma=foreign_keys(1)&_pragma=busy_timeout(1750)",
        dir.path().display()
    );
    let db = Store::open("sqlite", &opts).await?;
    let tx = db.write().await?;
    // The writer holds a RESERVED lock. Readers must still see the committed snapshot.
    assert!(db.list(None).await.unwrap().is_empty());
    let row = query("PRAGMA busy_timeout").fetch_one(&db.db).await?;
    assert_eq!(row.try_get::<i32, _>(0)?, 1750);
    tx.rollback().await?;
    lifecycle(Directory {
        db,
        hub: Default::default(),
    })
    .await
}

#[tokio::test]
#[ignore = "uses an isolated schema in MUNINN_TEST_POSTGRES_DSN"]
async fn postgres_lifecycle() -> Result<()> {
    let dsn = env::var("MUNINN_TEST_POSTGRES_DSN")?;
    ensure!(!dsn.trim().is_empty(), "missing PostgreSQL test DSN");
    let mut url = url::Url::parse(&database::connection_url(&dsn)?)?;
    let admin = sqlx::PgPool::connect(url.as_str()).await?;
    let schema = format!("muninn_{}", uuid::Uuid::new_v4().simple());
    query(sqlx::AssertSqlSafe(format!("CREATE SCHEMA {schema}")))
        .execute(&admin)
        .await?;
    let scoped = if dsn.trim_start().starts_with("postgres://")
        || dsn.trim_start().starts_with("postgresql://")
    {
        url.query_pairs_mut()
            .append_pair("options", &format!("-c search_path={schema}"));
        url.to_string()
    } else {
        format!("{dsn} options='-c search_path={schema}'")
    };
    let db = Store::open("postgres", &scoped).await?;
    let row = query("SELECT current_schema()::TEXT")
        .fetch_one(&db.db)
        .await?;
    assert_eq!(row.try_get::<String, _>(0)?, schema);
    lifecycle(Directory {
        db,
        hub: Default::default(),
    })
    .await?;
    query(sqlx::AssertSqlSafe(format!("DROP SCHEMA {schema} CASCADE")))
        .execute(&admin)
        .await?;
    Ok(())
}

#[tokio::test]
async fn readiness_checks_bound_storage_wait() -> Result<()> {
    let d = memory().await;
    for route in ["/health", "/ready", "/live"] {
        rpc(&d, "device", "GET", route, &Value::Null, 200).await;
    }
    let _locked = d.db.write().await?;
    let start = std::time::Instant::now();
    rpc(&d, "device", "GET", "/health", &Value::Null, 503).await;
    assert!(start.elapsed() < Duration::from_secs(2));
    rpc(&d, "device", "GET", "/live", &Value::Null, 200).await;
    Ok(())
}

#[test]
fn config_and_intervals() {
    assert_eq!(interval("").unwrap(), Duration::from_secs(3600));
    assert_eq!(interval("0").unwrap(), Duration::ZERO);
    assert_eq!(interval("1h5m").unwrap(), Duration::from_secs(3900));
    assert!(interval("-15s").is_err());
    assert!(config(Some(PathBuf::from(""))).is_err());
}
