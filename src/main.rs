//! Native Reticulum service for the Huginn directory protocol.
#![forbid(unsafe_code)]
mod api;
mod chunks;
mod database;
mod inbox;
mod model;
mod peers;
#[cfg(test)]
mod tests;

use anyhow::{bail, ensure, Context, Result};
use api::{Directory, MAX_PAYLOAD};
use base64::{engine::general_purpose::STANDARD, Engine};
use database::Store;
use rns_net::{storage, Callbacks, Destination, IdentityHash, RnsNode};
use std::env;
use std::fs::{File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use tokio::{sync::mpsc, task::JoinSet, time};

const DEFAULT_CONFIG: &str =
    "[reticulum]\n  share_instance = No\n  enable_transport = No\n[interfaces]\n";

fn config(explicit: Option<PathBuf>) -> Result<PathBuf> {
    let path = match explicit {
        Some(path) => path,
        None => {
            let path = PathBuf::from("rns/config");
            std::fs::create_dir_all("rns")?;
            let mut opts = OpenOptions::new();
            opts.write(true).create_new(true);
            #[cfg(unix)]
            {
                use std::os::unix::fs::OpenOptionsExt;
                opts.mode(0o600);
            }
            match opts.open(&path) {
                Ok(mut file) => file.write_all(DEFAULT_CONFIG.as_bytes())?,
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {}
                Err(e) => return Err(e.into()),
            }
            path
        }
    };
    ensure!(
        path.is_file(),
        "MUNINN_RNS_CONFIG must point to an existing regular file"
    );
    let file = std::fs::read_to_string(&path)?;
    let parsed = rns_net::config::parse(&file)
        .map_err(|e| anyhow::anyhow!("invalid RNS configuration: {e}"))?;
    if !parsed
        .interfaces
        .iter()
        .any(|i| i.enabled && !i.interface_type.is_empty())
    {
        eprintln!("RNS configuration has no enabled interfaces. Enable an interface under [interfaces] and restart.");
    }
    Ok(std::path::absolute(path)?)
}

fn interval(value: &str) -> Result<Duration> {
    let period = match value {
        "" => Duration::from_secs(3600),
        "0" => Duration::ZERO,
        s => humantime::parse_duration(s)
            .context("MUNINN_PURGE_INTERVAL must be a non-negative duration")?,
    };
    ensure!(
        std::time::Instant::now().checked_add(period).is_some(),
        "purge interval too long"
    );
    Ok(period)
}

struct Listener;
impl Callbacks for Listener {}

struct Request {
    link: [u8; 16],
    id: [u8; 16],
    remote: Option<String>,
    data: Vec<u8>,
}
impl Request {
    async fn reply(&self, service: &Directory) -> Vec<u8> {
        let result = match (
            &self.remote,
            rns_core::msgpack::unpack_exact_ref(&self.data),
        ) {
            (None, _) => serde_json::json!({"error":"identified RNS link required"}),
            (Some(remote), Ok(rns_core::msgpack::ValueRef::Bin(body)))
                if body.len() <= MAX_PAYLOAD =>
            {
                match time::timeout(
                    Duration::from_secs(30),
                    service.process(remote, self.link, body),
                )
                .await
                {
                    Ok(reply) => serde_json::json!({"data":STANDARD.encode(reply)}),
                    Err(_) => serde_json::json!({"error":"Muninn RPC timeout"}),
                }
            }
            _ => serde_json::json!({"error":"invalid request data or size"}),
        };
        let mut wire = Vec::new();
        rns_core::msgpack::pack_bin_into(result.to_string().as_bytes(), &mut wire);
        wire
    }
}

async fn interrupted() -> Result<()> {
    #[cfg(unix)]
    {
        let mut quit = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
        tokio::select! {
            r=tokio::signal::ctrl_c()=>r?,
            _=quit.recv()=>{},
        }
    }
    #[cfg(not(unix))]
    tokio::signal::ctrl_c().await?;
    Ok(())
}

async fn serve(config: &Path, store: Store, purge: Duration) -> Result<()> {
    let base = config.parent().context("missing RNS state directory")?;
    let state = base.join("muninn-rns");
    std::fs::create_dir_all(&state)?;
    let lock = File::options()
        .append(true)
        .create(true)
        .open(state.join("node.lock"))?;
    lock.try_lock()
        .context("RNS state directory is already in use")?;
    // rns-net expects a directory containing a file named config. Preserve the
    // service identity and state next to the supplied path even for custom names.
    let alias;
    let config_dir = if config.file_name().is_some_and(|s| s == "config") {
        base
    } else {
        alias = tempfile::tempdir_in(&state)?;
        std::fs::copy(config, alias.path().join("config"))?;
        alias.path()
    };
    let node = RnsNode::from_private_config(config_dir, &state, None, Box::new(Listener))?;
    let identity = storage::load_or_create_identity_file(&base.join("muninn.identity"))?;
    let dest = Destination::single_in("muninn", &["api", "v1"], IdentityHash(*identity.hash()));
    let private =
        zeroize::Zeroizing::new(identity.get_private_key().context("invalid RNS identity")?);
    let public = identity.get_public_key().context("invalid RNS identity")?;
    node.register_destination_with_proof(&dest, Some(*private))?;
    node.register_link_destination_with_max_request_size(
        dest.hash.0,
        private[32..].try_into()?,
        public[32..].try_into()?,
        0,
        Some(MAX_PAYLOAD + 16),
    )?;

    // No DB work on the Reticulum packet thread. Limit both the queued RPCs
    // and concurrent jobs so a slow database cannot exhaust the process.
    let (tx, mut rx) = mpsc::channel(32);
    node.register_deferred_request_handler(
        "/muninn/v1",
        None,
        move |link, _, id, data, identity| {
            if let Ok(permit) = tx.try_reserve() {
                let remote = identity.map(|(hash, _)| {
                    Destination::single_in("huginn", &["peer", "v1"], IdentityHash(*hash))
                        .hash
                        .to_string()
                });
                permit.send(Request {
                    link,
                    id,
                    remote,
                    data: data.to_vec(),
                });
            }
        },
    )?;
    eprintln!("Muninn native RNS listening on rns://{}", dest.hash);
    let directory = Arc::new(Directory {
        db: store,
        hub: Default::default(),
    });
    let mut tasks = JoinSet::new();
    let mut announce = time::interval_at(
        time::Instant::now() + Duration::from_secs(1),
        Duration::from_secs(30),
    );
    announce.set_missed_tick_behavior(time::MissedTickBehavior::Delay);
    let signal = interrupted();
    tokio::pin!(signal);
    let notifications = async {
        loop {
            directory.hub.wake.notified().await;
            time::sleep(Duration::from_millis(200)).await;
            for link in directory.hub.drain() {
                // Notifications are advisory. A missed one stays in the cursor state.
                let _ = node.try_send_on_link(link, b"muninn/inbox/v1".to_vec(), 0);
            }
        }
    };
    let cleaner = async {
        loop {
            time::sleep(purge).await;
            if directory.db.purge().await.is_err() {
                eprintln!("chunk cleanup failed")
            }
        }
    };
    {
        tokio::pin!(notifications, cleaner);
        loop {
            tokio::select! {
                stop=&mut signal=>{stop?;break}
                _=announce.tick()=>{node.announce_queued(&dest,&identity,None)?;}
                req=rx.recv(),if tasks.len()<16=>{
                    let Some(req)=req else{bail!("RNS driver stopped")};
                    let directory=Arc::clone(&directory);
                    tasks.spawn(async move{(req.link,req.id,req.reply(&directory).await)});
                }
                Some(output)=tasks.join_next(),if !tasks.is_empty()=>{
                    let (link,id,wire)=output?;
                    node.send_deferred_response(link,id,wire)?;
                }
                _=&mut notifications=>unreachable!(),
                _=&mut cleaner,if !purge.is_zero()=>unreachable!(),
            }
        }
    }
    tasks.shutdown().await;
    node.shutdown();
    directory.db.db.close().await;
    Ok(())
}

#[tokio::main(worker_threads = 4)]
async fn main() -> Result<()> {
    let transport = env::var("MUNINN_TRANSPORT").unwrap_or_default();
    ensure!(
        transport.trim().is_empty() || transport.trim().eq_ignore_ascii_case("rns"),
        "MUNINN_TRANSPORT must be rns or unset"
    );
    let purge = interval(&env::var("MUNINN_PURGE_INTERVAL").unwrap_or_default())?;
    let path = config(env::var_os("MUNINN_RNS_CONFIG").map(PathBuf::from))?;
    let driver = env::var("MUNINN_STORE_DRIVER").unwrap_or_default();
    let driver = if driver.is_empty() { "sqlite" } else { &driver };
    let dsn = env::var("MUNINN_STORE_DSN").unwrap_or_default();
    let store = Store::open(driver, &dsn)
        .await
        .context("open Muninn store")?;
    eprintln!("using {driver} store");
    serve(&path, store, purge).await
}
