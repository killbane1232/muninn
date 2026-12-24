//! Independent tests exercise the real Reticulum transport and durable node identity.
use anyhow::Result;
use base64::{engine::general_purpose::STANDARD, Engine};
use huginn_rns::Node;
use huginn_wire::KeyFile;
use serde_json::{json, Value};
use std::process::Command;
use std::sync::{mpsc, Arc};

#[rustfmt::skip]
#[path = "../third_party/huginn-messenger/tests/muninn.rs"]
mod muninn;

fn call(node: &Node, dest: &str, path: &str, body: &Value) -> Result<u16> {
    let req = json!({"Method":"POST","URI":path,"Body":STANDARD.encode(body.to_string())});
    let data = node.call(dest, "/muninn/v1", req.to_string().as_bytes(), 30_000)?;
    let response: Value = serde_json::from_slice(&data)?;
    Ok(serde_json::from_value(response["Status"].clone())?)
}

#[test]
#[ignore = "uses MUNINN_TEST_BINARY and loopback TCP"]
fn live_notice_large_request_and_restart() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let (guard, port, dest) = muninn::server(dir.path())?;
    let cfg = muninn::config(&dir.path().join("client"), port, false)?;
    let node = Arc::new(Node::open(&cfg)?);
    let keys = KeyFile::generate();
    let mut reg = keys.registration(&node.address, "tester", "thin", &[], false)?;
    reg["padding"] = json!("x".repeat(128 << 10));
    assert_eq!(call(&node, &dest, "/api/v1/peers", &reg)?, 200);
    let who = keys.account_key("tester");
    let watch = json!({"recipients":[keys.inbox_recipient(&node.address,&who)?]});
    assert_eq!(call(&node, &dest, "/api/v1/inbox/watch", &watch)?, 200);
    let hash = "1234567890abcdef";
    let sig = keys.sign(format!("muninn/expected/v1\nsample\n0\n{hash}").as_bytes())?;
    let batch = json!({"chunks":[{"chunk_index":0,"peer_id":node.address,"sender_id":who,"recipient_id":who,"hash":hash,"signature":sig}]});
    assert_eq!(
        call(&node, &dest, "/api/v1/files/sample/chunks", &batch)?,
        204
    );
    let (tx, rx) = mpsc::channel();
    let reader = Arc::clone(&node);
    let thread = std::thread::spawn(move || {
        let _ = tx.send(reader.next());
    });
    let mut frame = None;
    let waited = muninn::wait("push notice", || {
        frame = rx.try_recv().ok();
        frame.is_some()
    });
    node.close();
    thread.join().unwrap();
    waited?;
    let frame = frame.unwrap()?;
    assert_eq!(frame[0], 1);
    assert_eq!(&frame[1..33], dest.as_bytes());
    assert_eq!(&frame[33..], b"muninn/inbox/v1");
    drop(guard);
    let (_restarted, _, same) = muninn::server(dir.path())?;
    assert_eq!(same, dest);
    Ok(())
}

#[test]
fn config_errors_do_not_create_database_or_keys() -> Result<()> {
    for (name, value) in [
        ("MUNINN_RNS_CONFIG", "missing"),
        ("MUNINN_RNS_CONFIG", ""),
        ("MUNINN_TRANSPORT", "http"),
        ("MUNINN_PURGE_INTERVAL", "-1"),
    ] {
        let dir = tempfile::tempdir()?;
        let output = Command::new(env!("CARGO_BIN_EXE_muninn-rns"))
            .current_dir(dir.path())
            .env_clear()
            .env("HOME", dir.path())
            .env(name, value)
            .output()?;
        assert!(!output.status.success());
        assert_eq!(std::fs::read_dir(dir.path())?.count(), 0);
    }
    Ok(())
}
