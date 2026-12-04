//! muxl-iroh-gateway 0.2.0: the BLAKE3 round (claude/muxl-blake3-round-notes.md, B1 to B6), after Round C of mixed
//! sources (claude/muxl-mixed-sources-notes.md, MX20 to MX28).
//!
//! Raku asks `GET /pieces/<sha-256 CID>` exactly as it asks muxl-pieces-lab. The gateway holds no pieces of its own:
//! on the first ask it fetches the piece over iroh **by its BLAKE3 hash** from the holder (the owner's computer
//! running `sendme`), checks the bytes against the sha-256 CID Raku asked for, keeps them in memory and hands them on.
//! Later asks are answered from memory.
//!
//! What it is told (B5): the video records to serve (`RECORDS`) and the holder's node id (`HOLDER`). At start it reads
//! each record from its author's PDS, fetches the `index.json` the record names (also from the PDS), checks it against
//! the record's sha-256 CID for it, and takes from its lines (B2) each piece's sha-256 CID and BLAKE3 hash. No pairing
//! by path and no collection: any iroh node holding those bytes, under any names, can answer (B6's renamed-folder test).
//!
//! When the holder isn't answering (MX27, MX28): no piece within `give_up` (1 s) or an error means a 404 at once (Raku
//! asks the PDS), and from then on every ask gets an instant 404 while a **background check** asks the holder for one
//! small known piece every `recheck` (10 s). Only when that check gets the piece, whole and matching, does the gateway
//! ask the holder for pieces again: a holder that went away costs one wait, not one every 10 s. A piece that arrives
//! after its 404 has gone out is still checked and kept.
//!
//! Trust doesn't move: iroh checks every byte against its BLAKE3 hash as it streams; the gateway checks the whole
//! piece against the sha-256 CID; and Raku checks it again before Clips sees it. The BLAKE3 labels are trusted because
//! `index.json` is, by the sha-256 CID the record gives it.

use std::{
    collections::{HashMap, HashSet},
    future::Future,
    pin::Pin,
    sync::{Arc, Mutex as StdMutex},
    time::{Duration, Instant},
};

use anyhow::{anyhow, bail, Context as _};
use bytes::Bytes;
use iroh::{endpoint::Connection, Endpoint, EndpointAddr};
use iroh_blobs::{get::request::get_blob, Hash};
use n0_future::StreamExt;
use sha2::{Digest, Sha256};

pub mod http;
pub mod records;

pub use records::{RecordSource, Video};

pub const VERSION: &str = env!("CARGO_PKG_VERSION");

/// The two origins muxl-pieces-lab answers too: live Raku and Raku's dev server.
pub const DEFAULT_ORIGINS: [&str; 2] = ["https://raku.lexicographer.space", "http://127.0.0.1:5180"];

/// CIDv1, raw, sha-256, base32 lower case: how atproto names a blob (`bafkrei…`), as Raku and muxl-pieces-lab write it.
pub fn cid_of(bytes: &[u8]) -> String {
    let digest = Sha256::digest(bytes);
    let mut raw = vec![0x01, 0x55, 0x12, 0x20];
    raw.extend_from_slice(&digest);
    const ABC: &[u8; 32] = b"abcdefghijklmnopqrstuvwxyz234567";
    let mut out = String::from("b");
    let (mut bits, mut value) = (0u32, 0u32);
    for byte in raw {
        value = (value << 8) | byte as u32;
        bits += 8;
        while bits >= 5 {
            out.push(ABC[((value >> (bits - 5)) & 31) as usize] as char);
            bits -= 5;
        }
        value &= (1 << bits) - 1;
    }
    if bits > 0 {
        out.push(ABC[((value << (5 - bits)) & 31) as usize] as char);
    }
    out
}

/// Whether `s` looks like a sha-256 raw CID (the only thing `/pieces/` answers for).
pub fn looks_like_cid(s: &str) -> bool {
    s.len() == 59 && s.starts_with("bafkrei") && s.bytes().all(|b| b.is_ascii_lowercase() || (b'2'..=b'7').contains(&b))
}

/// A BLAKE3 label as index.json writes it (64 lower-case hex digits) → iroh's hash.
pub fn hash_from_hex(s: &str) -> Option<Hash> {
    if s.len() != 64 || !s.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)) {
        return None;
    }
    let mut out = [0u8; 32];
    for (i, pair) in s.as_bytes().chunks(2).enumerate() {
        out[i] = u8::from_str_radix(std::str::from_utf8(pair).ok()?, 16).ok()?;
    }
    Some(Hash::from(out))
}

/// HOLDER: a node id, or a sendme ticket (whatever `sendme send` printed). From a ticket only the holder is taken: its
/// node id, and any addresses it carries as first places to try (a `--ticket-type id` ticket carries none: iroh finds
/// the holder by its id). The folder the ticket names doesn't matter: pieces are asked for by BLAKE3 hash.
pub fn holder_addr(s: &str) -> anyhow::Result<EndpointAddr> {
    use std::str::FromStr;
    let s = s.trim();
    if let Ok(id) = iroh::EndpointId::from_str(s) {
        return Ok(EndpointAddr::new(id));
    }
    iroh_blobs::ticket::BlobTicket::from_str(s).map(|t| t.addr().clone()).map_err(|_| anyhow!("HOLDER is neither a node id nor a sendme ticket"))
}

type BoxFut<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Where the pieces come from: the iroh holder in real use, a stand-in in some tests.
pub trait Holder: Send + Sync + 'static {
    /// The whole blob with this BLAKE3 hash (checked against it while streaming).
    fn get(&self, hash: Hash) -> BoxFut<'_, anyhow::Result<Bytes>>;
    /// How the gateway is connected to the holder right now, for the log and `/`.
    fn route(&self) -> String;
    /// After a give-up or an error: drop the connection, so the next try connects afresh. (A holder that was closed
    /// can leave a connection that looks open until QUIC's idle timeout; asking on it would just hang.)
    fn reset(&self) {}
}

/// How long one connection attempt may take (a cold connection through a relay can take a second or two).
pub const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

/// Makes a fresh iroh endpoint (the gateway only asks, so a new identity each time is fine).
pub type MakeEndpoint = Box<dyn Fn() -> BoxFut<'static, anyhow::Result<Endpoint>> + Send + Sync>;

/// The holder, reached over iroh by its node id (iroh finds where it is). One connection, kept and re-made when it
/// breaks.
///
/// After a give-up or an error the next try uses a **fresh endpoint**: an endpoint remembers a closed holder's
/// paths for about 15 s (iroh's path idle timeout), so connecting to a restarted `sendme` from the same endpoint
/// waited that long (seen in Round C's end-to-end check, Dec 4).
pub struct IrohHolder {
    make: MakeEndpoint,
    endpoint: tokio::sync::Mutex<Option<Endpoint>>,
    addr: EndpointAddr,
    conn: tokio::sync::Mutex<Option<Connection>>,
    stale: std::sync::atomic::AtomicBool,
    route: Arc<StdMutex<String>>,
}

impl IrohHolder {
    pub fn new(make: MakeEndpoint, addr: EndpointAddr) -> Self {
        Self {
            make,
            endpoint: tokio::sync::Mutex::new(None),
            addr,
            conn: tokio::sync::Mutex::new(None),
            stale: std::sync::atomic::AtomicBool::new(false),
            route: Arc::new(StdMutex::new("not connected yet".into())),
        }
    }

    async fn endpoint(&self) -> anyhow::Result<Endpoint> {
        let mut ep = self.endpoint.lock().await;
        let stale = self.stale.swap(false, std::sync::atomic::Ordering::SeqCst);
        if let (Some(old), true) = (ep.as_ref(), stale) {
            let old = old.clone();
            tokio::spawn(async move { old.close().await });
            *ep = None;
        }
        if ep.is_none() {
            *ep = Some((self.make)().await.context("starting iroh")?);
        }
        Ok(ep.as_ref().unwrap().clone())
    }

    async fn connection(&self) -> anyhow::Result<Connection> {
        let mut slot = self.conn.lock().await;
        if let Some(conn) = slot.as_ref() {
            if conn.close_reason().is_none() && !self.stale.load(std::sync::atomic::Ordering::SeqCst) {
                return Ok(conn.clone());
            }
        }
        *slot = None;
        let t0 = Instant::now();
        let endpoint = self.endpoint().await?;
        // Bounded: connecting to a closed holder can otherwise wait out iroh's path timeout (about 15 s) while holding
        // the connection slot, so a sendme started again meanwhile isn't asked until it ends (seen Dec 4).
        let conn = match tokio::time::timeout(CONNECT_TIMEOUT, endpoint.connect(self.addr.clone(), iroh_blobs::ALPN)).await {
            Ok(Ok(conn)) => conn,
            Ok(Err(err)) => {
                self.stale.store(true, std::sync::atomic::Ordering::SeqCst);
                return Err(anyhow!(err).context("connecting to the holder"));
            }
            Err(_) => {
                self.stale.store(true, std::sync::atomic::Ordering::SeqCst);
                bail!("no connection to the holder within {} s", CONNECT_TIMEOUT.as_secs());
            }
        };
        log(format!("holder   connected in {} ms ({})", t0.elapsed().as_millis(), short_id(&self.addr)));
        // Note whether the connection runs directly or through an iroh relay, as it changes (sendme prints the same).
        let watch = conn.clone();
        let route = self.route.clone();
        *route.lock().unwrap() = "connecting".into();
        tokio::spawn(async move {
            let mut paths = watch.paths_stream();
            let mut last: Option<bool> = None;
            while let Some(list) = paths.next().await {
                let relay = (&list).into_iter().find(|p| p.is_selected()).map(|p| p.is_relay());
                if relay.is_some() && relay != last {
                    let now = if relay == Some(true) { "via an iroh relay" } else { "directly" };
                    log(format!("holder   connected {now}"));
                    *route.lock().unwrap() = now.into();
                    last = relay;
                }
            }
            *route.lock().unwrap() = "disconnected".into();
        });
        *slot = Some(conn.clone());
        Ok(conn)
    }

    async fn forget(&self, broken: &Connection) {
        let mut slot = self.conn.lock().await;
        if slot.as_ref().map(|c| c.stable_id()) == Some(broken.stable_id()) {
            *slot = None;
        }
    }
}

/// The holder answered, on a connection that stays open, but doesn't have that blob (a folder without that piece):
/// the holder isn't counted as down for it.
#[derive(Debug)]
pub struct NotHeld(pub String);

impl std::fmt::Display for NotHeld {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "the holder doesn't have it ({})", self.0)
    }
}

impl std::error::Error for NotHeld {}

impl Holder for IrohHolder {
    fn get(&self, hash: Hash) -> BoxFut<'_, anyhow::Result<Bytes>> {
        Box::pin(async move {
            let conn = self.connection().await?;
            match get_blob(conn.clone(), hash).bytes().await {
                Ok(bytes) => Ok(bytes),
                Err(err) => {
                    // A short wait, so a connection that is closing (sendme closed) shows it before we decide.
                    tokio::time::sleep(Duration::from_millis(30)).await;
                    if conn.close_reason().is_none() {
                        return Err(NotHeld(err.to_string()).into());
                    }
                    self.forget(&conn).await;
                    Err(anyhow!("{err}"))
                }
            }
        })
    }

    fn route(&self) -> String {
        self.route.lock().unwrap().clone()
    }

    fn reset(&self) {
        // The next try connects afresh, from a fresh endpoint.
        self.stale.store(true, std::sync::atomic::Ordering::SeqCst);
    }
}

fn short_id(addr: &EndpointAddr) -> String {
    let id = addr.id.to_string();
    format!("holder {}…", &id[..id.len().min(10)])
}

/// One piece the gateway can fetch: its BLAKE3 hash, where index.json says it sits (for the log only), its size.
#[derive(Clone, Debug)]
pub struct Entry {
    pub hash: Hash,
    pub path: String,
    pub size: u64,
}

/// What the records gave (B5): sha-256 CID → the piece's BLAKE3, for every labelled piece the records list.
#[derive(Debug, Default)]
pub struct Labels {
    pub by_cid: HashMap<String, Entry>,
    /// The records read so far, in the order they were named.
    pub videos: Vec<Arc<Video>>,
}

/// Settings; `Config::default()` is what the decisions say (MX27, MX28).
#[derive(Clone, Debug)]
pub struct Config {
    /// No piece from the holder within this → 404 (Raku asks the PDS). MX27: about 1 s.
    pub give_up: Duration,
    /// While the holder isn't answering: how often the background check asks it for a small known piece. MX28: 10 s.
    pub recheck: Duration,
    /// How long one background check may take (connecting afresh and the small piece).
    pub probe_timeout: Duration,
    /// Reading the records: how long one try may take, and the wait before the next try.
    pub load_timeout: Duration,
    pub load_retry: Duration,
    /// Origins named in Access-Control-Allow-Origin.
    pub origins: Vec<String>,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            give_up: Duration::from_millis(1000),
            recheck: Duration::from_secs(10),
            probe_timeout: Duration::from_secs(5),
            load_timeout: Duration::from_secs(30),
            load_retry: Duration::from_secs(10),
            origins: DEFAULT_ORIGINS.iter().map(|s| s.to_string()).collect(),
        }
    }
}

/// What happened to one ask, for the log line and the HTTP answer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Outcome {
    /// Answered from memory.
    Copy,
    /// Fetched from the holder just now, checked, kept, answered.
    Fetched,
    /// The records aren't read yet.
    Loading,
    /// Not a piece of the records (or not a sha-256 CID).
    Unknown,
    /// A piece of a record whose index.json line has no BLAKE3 label (a video not relabelled).
    Unlabelled,
    /// The holder's bytes for this BLAKE3 hash don't match the CID (index.json's label is wrong).
    Mismatch,
    /// The holder is answering but doesn't have this piece.
    NotHeld,
    /// The holder didn't answer within `give_up`.
    Slow,
    /// The holder answered with an error (closed, unreachable, doesn't have it).
    HolderError,
    /// The holder isn't answering (a give-up or an error, and no background check has got through since): not asked.
    Remembered,
}

impl Outcome {
    pub fn word(self) -> &'static str {
        match self {
            Outcome::Copy => "copy",
            Outcome::Fetched => "fetched",
            Outcome::Loading => "loading",
            Outcome::Unknown => "unknown",
            Outcome::Unlabelled => "unlabelled",
            Outcome::Mismatch => "mismatch",
            Outcome::NotHeld => "not-held",
            Outcome::Slow => "slow",
            Outcome::HolderError => "error",
            Outcome::Remembered => "down",
        }
    }
}

pub struct Answer {
    pub outcome: Outcome,
    pub bytes: Option<Bytes>,
    pub path: Option<String>,
    pub ms: u128,
    pub note: Option<String>,
}

#[derive(Default)]
struct State {
    labels: Labels,
    unlabelled: HashSet<String>,
    load_problem: Option<String>,
    loaded_all: bool,
    copies: HashMap<String, Bytes>,
    copy_bytes: u64,
    /// The holder isn't answering: when that started (None: answering, as far as we know).
    down_since: Option<Instant>,
    /// A background check is running.
    checking: bool,
    checks: u64,
    fetched: u64,
    locks: HashMap<String, Arc<tokio::sync::Mutex<()>>>,
}

pub struct Gateway {
    holder: Arc<dyn Holder>,
    holder_id: String,
    source: RecordSource,
    records: Vec<String>,
    pub config: Config,
    state: StdMutex<State>,
    started: Instant,
}

/// Every line goes to stdout, which `fly logs` shows.
pub fn log(line: String) {
    println!("{line}");
}

enum FetchError {
    Holder(anyhow::Error),
    NotHeld(String),
    Mismatch(String),
}

impl Gateway {
    pub fn new(holder: Arc<dyn Holder>, holder_id: String, source: RecordSource, records: Vec<String>, config: Config) -> Arc<Self> {
        Arc::new(Self { holder, holder_id, source, records, config, state: StdMutex::new(State::default()), started: Instant::now() })
    }

    /// Read every record not read yet (B5): each record, its index.json, the labels. Records already read stay.
    /// Ok when all are in; otherwise the first problem (the others are still tried).
    pub async fn load(self: &Arc<Self>) -> anyhow::Result<()> {
        let mut problem = None;
        for uri in &self.records {
            if self.state.lock().unwrap().labels.videos.iter().any(|v| &v.uri == uri) {
                continue;
            }
            let t0 = Instant::now();
            match self.source.video(uri).await {
                Ok(video) => self.add_video(Arc::new(video), t0),
                Err(err) => {
                    let why = format!("{uri}: {err:#}");
                    log(format!("records  {why}"));
                    problem.get_or_insert(why);
                }
            }
        }
        let mut st = self.state.lock().unwrap();
        match problem {
            None => {
                st.loaded_all = true;
                st.load_problem = None;
                Ok(())
            }
            Some(why) => {
                st.load_problem = Some(why.clone());
                Err(anyhow!(why))
            }
        }
    }

    fn add_video(&self, video: Arc<Video>, t0: Instant) {
        let mut st = self.state.lock().unwrap();
        let (mut labelled, mut unlabelled) = (0, 0);
        for line in &video.lines {
            match line.blake3 {
                Some(hash) => {
                    st.labels.by_cid.insert(line.cid.clone(), Entry { hash, path: line.path.clone(), size: line.size });
                    labelled += 1;
                }
                None => {
                    st.unlabelled.insert(line.cid.clone());
                    unlabelled += 1;
                }
            }
        }
        // index.json is already in hand, checked against the record: keep it as a copy (Raku asks for it too).
        if st.copies.insert(video.index_cid.clone(), video.index_bytes.clone()).is_none() {
            st.copy_bytes += video.index_bytes.len() as u64;
        }
        log(format!(
            "records  {} ({}, record {}): {} pieces labelled{}, index.json {} in {} ms",
            video.title,
            video.uri,
            tail(&video.record_cid),
            labelled,
            if unlabelled > 0 { format!(", {unlabelled} without a blake3 label") } else { String::new() },
            tail(&video.index_cid),
            t0.elapsed().as_millis()
        ));
        st.labels.videos.push(video);
    }

    /// Read the records now, and again every `load_retry` until all are in (a PDS may not answer at start).
    pub fn start_loading(self: &Arc<Self>) {
        let me = self.clone();
        tokio::spawn(async move {
            loop {
                match tokio::time::timeout(me.config.load_timeout, me.load()).await {
                    Ok(Ok(())) => return,
                    Ok(Err(_)) => log(format!("records  not all read; trying again in {} s", me.config.load_retry.as_secs())),
                    Err(_) => {
                        me.state.lock().unwrap().load_problem = Some(format!("no answer within {} s", me.config.load_timeout.as_secs()));
                        log(format!("records  no answer within {} s; trying again in {} s", me.config.load_timeout.as_secs(), me.config.load_retry.as_secs()));
                    }
                }
                tokio::time::sleep(me.config.load_retry).await;
            }
        });
    }

    /// Answer one `/pieces/<cid>` ask.
    pub async fn piece(self: &Arc<Self>, cid: &str) -> Answer {
        let t0 = Instant::now();
        let done = |outcome, bytes, path: Option<String>, note: Option<String>| Answer { outcome, bytes, path, ms: t0.elapsed().as_millis(), note };
        if !looks_like_cid(cid) {
            return done(Outcome::Unknown, None, None, None);
        }
        if let Some(b) = self.copy(cid) {
            return done(Outcome::Copy, Some(b), self.path_of(cid), None);
        }
        let (entry, loaded, unlabelled) = {
            let st = self.state.lock().unwrap();
            (st.labels.by_cid.get(cid).cloned(), st.loaded_all, st.unlabelled.contains(cid))
        };
        let Some(entry) = entry else {
            let outcome = if unlabelled { Outcome::Unlabelled } else if loaded { Outcome::Unknown } else { Outcome::Loading };
            return done(outcome, None, None, None);
        };
        // One fetch per piece at a time: a second ask for the same piece waits for the first.
        let lock = self.state.lock().unwrap().locks.entry(cid.to_string()).or_default().clone();
        let _turn = lock.lock().await;
        if let Some(b) = self.copy(cid) {
            return done(Outcome::Copy, Some(b), Some(entry.path), None);
        }
        if self.holder_down() {
            return done(Outcome::Remembered, None, Some(entry.path), None);
        }
        let me = self.clone();
        let (cid_owned, entry2) = (cid.to_string(), entry.clone());
        let mut task = tokio::spawn(async move { me.fetch(&cid_owned, &entry2).await });
        match tokio::time::timeout(self.config.give_up, &mut task).await {
            Ok(Ok(Ok(bytes))) => done(Outcome::Fetched, Some(bytes), Some(entry.path), None),
            Ok(Ok(Err(FetchError::Mismatch(why)))) => done(Outcome::Mismatch, None, Some(entry.path), Some(why)),
            Ok(Ok(Err(FetchError::NotHeld(why)))) => done(Outcome::NotHeld, None, Some(entry.path), Some(why)),
            Ok(Ok(Err(FetchError::Holder(err)))) => {
                self.mark_down(&format!("{err:#}"));
                done(Outcome::HolderError, None, Some(entry.path), Some(format!("{err:#}")))
            }
            Ok(Err(join)) => {
                self.mark_down(&join.to_string());
                done(Outcome::HolderError, None, Some(entry.path), Some(join.to_string()))
            }
            Err(_) => {
                self.mark_down(&format!("no piece within {} ms", self.config.give_up.as_millis()));
                // The fetch carries on: if the piece arrives later, it is checked and kept (logged as "late").
                let path = entry.path.clone();
                tokio::spawn(async move {
                    let t1 = Instant::now();
                    if let Ok(Ok(bytes)) = task.await {
                        log(format!("{} late     {} bytes, kept {} ms after its 404  {}", tail(&cid_of(&bytes)), bytes.len(), t1.elapsed().as_millis(), path));
                    }
                });
                done(Outcome::Slow, None, Some(entry.path), None)
            }
        }
    }

    async fn fetch(&self, cid: &str, entry: &Entry) -> Result<Bytes, FetchError> {
        let bytes = self.holder.get(entry.hash).await.map_err(|e| match e.downcast_ref::<NotHeld>() {
            Some(n) => FetchError::NotHeld(n.to_string()),
            None => FetchError::Holder(e),
        })?;
        let got = cid_of(&bytes);
        if got != cid {
            return Err(FetchError::Mismatch(format!("the holder's blob {} is {} ({} bytes)", entry.hash, got, bytes.len())));
        }
        self.keep(cid, &bytes);
        Ok(bytes)
    }

    fn keep(&self, cid: &str, bytes: &Bytes) {
        let mut st = self.state.lock().unwrap();
        st.fetched += 1;
        if st.copies.insert(cid.to_string(), bytes.clone()).is_none() {
            st.copy_bytes += bytes.len() as u64;
        }
    }

    fn copy(&self, cid: &str) -> Option<Bytes> {
        self.state.lock().unwrap().copies.get(cid).cloned()
    }

    fn path_of(&self, cid: &str) -> Option<String> {
        let st = self.state.lock().unwrap();
        st.labels.by_cid.get(cid).map(|e| e.path.clone()).or_else(|| st.labels.videos.iter().find(|v| v.index_cid == cid).map(|_| "index.json".to_string()))
    }

    /// Whether the holder is counted as not answering (pieces aren't asked for meanwhile).
    pub fn holder_down(&self) -> bool {
        self.state.lock().unwrap().down_since.is_some()
    }

    /// A give-up or an error (MX28): count the holder as not answering until a background check gets through.
    fn mark_down(self: &Arc<Self>, why: &str) {
        self.holder.reset();
        let start = {
            let mut st = self.state.lock().unwrap();
            if st.down_since.is_none() {
                st.down_since = Some(Instant::now());
                log(format!("holder   not answering ({why}): instant 404s; checking every {} s", self.config.recheck.as_secs()));
            }
            !std::mem::replace(&mut st.checking, true)
        };
        if start {
            let me = self.clone();
            tokio::spawn(async move { me.check_until_back().await });
        }
    }

    async fn check_until_back(self: Arc<Self>) {
        loop {
            tokio::time::sleep(self.config.recheck).await;
            let t0 = Instant::now();
            let result = match tokio::time::timeout(self.config.probe_timeout, self.probe()).await {
                Ok(r) => r,
                Err(_) => Err(anyhow!("no answer within {} s", self.config.probe_timeout.as_secs())),
            };
            let back = {
                let mut st = self.state.lock().unwrap();
                st.checks += 1;
                if result.is_ok() {
                    st.checking = false;
                    Some(st.down_since.take().map(|t| t.elapsed().as_secs()).unwrap_or(0))
                } else {
                    None
                }
            };
            match (result, back) {
                (Ok(what), Some(down)) => {
                    log(format!("holder   answering again ({what} in {} ms; not answering for {down} s)", t0.elapsed().as_millis()));
                    return;
                }
                (Err(err), _) => {
                    self.holder.reset();
                    log(format!("holder   still not answering ({err:#}); next check in {} s", self.config.recheck.as_secs()));
                }
                (Ok(_), None) => unreachable!(),
            }
        }
    }

    /// The background check: ask the holder for the smallest labelled piece (an init, a few hundred bytes), whole and
    /// matching its sha-256 CID. Getting it means the holder is up, reachable and holds these pieces. (Kept, as any
    /// fetched piece.) With no labelled pieces yet there's nothing to ask: counted as answering.
    async fn probe(&self) -> anyhow::Result<String> {
        let smallest = {
            let st = self.state.lock().unwrap();
            st.labels.by_cid.iter().min_by_key(|(_, e)| (e.size, e.path.clone())).map(|(c, e)| (c.clone(), e.clone()))
        };
        let Some((cid, entry)) = smallest else { return Ok("nothing to ask yet".into()) };
        match self.fetch(&cid, &entry).await {
            Ok(bytes) => Ok(format!("{} bytes of {}", bytes.len(), entry.path)),
            Err(FetchError::Holder(err)) => Err(err),
            Err(FetchError::NotHeld(why)) => Err(anyhow!("answered, but {why}")),
            Err(FetchError::Mismatch(why)) => Err(anyhow!("answered, but {why}")),
        }
    }

    /// The `/` page: what this is and what it holds.
    pub fn status(&self) -> String {
        let st = self.state.lock().unwrap();
        let mut out = format!(
            "muxl-iroh-gateway {VERSION}: pieces of MUXL videos by sha-256 CID at /pieces/<cid>, fetched over iroh by their BLAKE3\n\
             hash from one holder (the BLAKE3 round of Raku's mixed-sources lab; turn it on in Raku with #lab-pieces=iroh).\n\n"
        );
        for v in &st.labels.videos {
            let labelled = v.lines.iter().filter(|l| l.blake3.is_some()).count();
            let without = v.lines.len() - labelled;
            out.push_str(&format!(
                "Video: {} ({}; record {}): {} pieces by BLAKE3{}, and index.json.\n",
                v.title,
                v.uri,
                v.record_cid,
                labelled,
                if without > 0 { format!(", {without} without a label (not served)") } else { String::new() }
            ));
        }
        let waiting: Vec<&String> = self.records.iter().filter(|u| !st.labels.videos.iter().any(|v| &v.uri == *u)).collect();
        if !waiting.is_empty() {
            out.push_str(&format!(
                "Not read yet: {}{}.\n",
                waiting.iter().map(|s| s.as_str()).collect::<Vec<_>>().join(", "),
                st.load_problem.as_ref().map(|p| format!(" ({p})")).unwrap_or_default()
            ));
        }
        out.push_str(&format!(
            "Held in memory: {} pieces, {:.1} MB ({} fetched from the holder since this machine started {} s ago).\n",
            st.copies.len(),
            st.copy_bytes as f64 / 1e6,
            st.fetched,
            self.started.elapsed().as_secs()
        ));
        out.push_str(&format!(
            "The holder: {}…, {}{}.\n",
            &self.holder_id[..self.holder_id.len().min(10)],
            self.holder.route(),
            match st.down_since {
                Some(t) => format!(" (not answering for {} s: pieces not asked for; checked every {} s)", t.elapsed().as_secs(), self.config.recheck.as_secs()),
                None => String::new(),
            }
        ));
        out
    }
}

/// The last 8 characters of a CID, as muxl-pieces-lab's log shows them.
pub fn tail(cid: &str) -> &str {
    &cid[cid.len().saturating_sub(8)..]
}
