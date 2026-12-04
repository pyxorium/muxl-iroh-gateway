//! muxl-iroh-gateway: Round C of mixed sources (claude/muxl-mixed-sources-notes.md, MX20 to MX27).
//!
//! Raku asks `GET /pieces/<sha-256 CID>` exactly as it asks muxl-pieces-lab. The gateway holds no pieces of its own:
//! on the first ask it fetches the piece over iroh, by its BLAKE3 hash, from the holder named in the `sendme` ticket
//! (the owner's computer), checks the bytes against the sha-256 CID Raku asked for, keeps them in memory and hands
//! them on. Later asks are answered from memory (MX26).
//!
//! Pairing (MX24): the ticket names a collection (every file `sendme` serves, by path and BLAKE3 hash). At start the
//! gateway fetches that list and the folder's `index.json` over iroh, and pairs them by path: `media/video/
//! segment_0040.m4s` is listed in the collection with its BLAKE3 hash and in `index.json` with its sha-256 CID.
//! `index.json` itself is paired by the sha-256 CID of its own bytes (the record's `index` blob).
//!
//! When the holder can't be reached (MX27): no piece within `give_up` (1 s) or an error means a 404 at once (Raku
//! asks the PDS), and the gateway remembers for `remember` (10 s) that the holder isn't answering (instant 404s
//! meanwhile), then tries again. A piece that arrives after its 404 has gone out is still checked and kept.
//!
//! Trust doesn't move: iroh checks every byte against its BLAKE3 hash as it streams; the gateway checks the whole
//! piece against the sha-256 CID; and Raku checks it again before Clips sees it.

use std::{
    collections::HashMap,
    future::Future,
    pin::Pin,
    sync::{Arc, Mutex as StdMutex},
    time::{Duration, Instant},
};

use anyhow::{anyhow, bail, Context as _};
use bytes::Bytes;
use iroh::{endpoint::Connection, Endpoint, EndpointAddr};
use iroh_blobs::{format::collection::Collection, get::request::get_blob, Hash};
use n0_future::StreamExt;
use sha2::{Digest, Sha256};

pub mod http;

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

/// The holder named in a `sendme` ticket, reached over iroh. One connection, kept and re-made when it breaks.
///
/// After a give-up or an error the next try uses a **fresh endpoint**: an endpoint remembers a closed holder's
/// paths for about 15 s (iroh's path idle timeout), so connecting to a restarted `sendme` from the same endpoint
/// waited that long (seen in the chat's end-to-end check, Dec 4).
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

impl Holder for IrohHolder {
    fn get(&self, hash: Hash) -> BoxFut<'_, anyhow::Result<Bytes>> {
        Box::pin(async move {
            let conn = self.connection().await?;
            match get_blob(conn.clone(), hash).bytes().await {
                Ok(bytes) => Ok(bytes),
                Err(err) => {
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

/// One file of the collection, paired to its sha-256 CID.
#[derive(Clone, Debug)]
pub struct Entry {
    pub hash: Hash,
    pub path: String,
    pub size: u64,
}

/// What pairing found (MX24).
#[derive(Debug, Default)]
pub struct Pairing {
    /// sha-256 CID → the file.
    pub by_cid: HashMap<String, Entry>,
    /// Collection files with no line in `index.json`, and `index.json` lines with no file (paths).
    pub unpaired: Vec<String>,
    /// `index.json`'s `source` (names the video) and its number of one-second pieces.
    pub source: String,
    pub gops: u64,
}

/// Settings; `Config::default()` is what the decisions say (MX27).
#[derive(Clone, Debug)]
pub struct Config {
    /// No piece from the holder within this → 404 (Raku asks the PDS). MX27: about 1 s.
    pub give_up: Duration,
    /// After a give-up or an error, answer 404 at once for this long, then try the holder again. MX27: about 10 s.
    pub remember: Duration,
    /// Pairing: how long one try may take, and the wait before the next try.
    pub pairing_timeout: Duration,
    pub pairing_retry: Duration,
    /// Origins named in Access-Control-Allow-Origin.
    pub origins: Vec<String>,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            give_up: Duration::from_millis(1000),
            remember: Duration::from_secs(10),
            pairing_timeout: Duration::from_secs(20),
            pairing_retry: Duration::from_secs(10),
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
    /// Not paired yet (the holder's list isn't in).
    Unpaired,
    /// Not in the holder's list (or not a sha-256 CID).
    Unknown,
    /// The holder's bytes for this path don't match the CID (index.json and the folder disagree).
    Mismatch,
    /// The holder didn't answer within `give_up`.
    Slow,
    /// The holder answered with an error (closed, unreachable, doesn't have it).
    HolderError,
    /// The holder failed within the last `remember`: not asked.
    Remembered,
}

impl Outcome {
    pub fn word(self) -> &'static str {
        match self {
            Outcome::Copy => "copy",
            Outcome::Fetched => "fetched",
            Outcome::Unpaired => "unpaired",
            Outcome::Unknown => "unknown",
            Outcome::Mismatch => "mismatch",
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
    pairing: Option<Arc<Pairing>>,
    pairing_problem: Option<String>,
    copies: HashMap<String, Bytes>,
    copy_bytes: u64,
    down_until: Option<Instant>,
    fetched: u64,
    locks: HashMap<String, Arc<tokio::sync::Mutex<()>>>,
}

pub struct Gateway {
    holder: Arc<dyn Holder>,
    root: Hash,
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
    Mismatch(String),
}

impl Gateway {
    pub fn new(holder: Arc<dyn Holder>, root: Hash, config: Config) -> Arc<Self> {
        Arc::new(Self { holder, root, config, state: StdMutex::new(State::default()), started: Instant::now() })
    }

    pub fn pairing(&self) -> Option<Arc<Pairing>> {
        self.state.lock().unwrap().pairing.clone()
    }

    /// Fetch the collection's list and `index.json` over iroh and pair them by path. Once it has worked, never again.
    pub async fn pair(self: &Arc<Self>) -> anyhow::Result<Arc<Pairing>> {
        if let Some(p) = self.pairing() {
            return Ok(p);
        }
        let t0 = Instant::now();
        let store = HolderStore(self.holder.clone());
        let collection = Collection::load(self.root, &store).await.map_err(|e| anyhow!("{e}")).context("reading the holder's list")?;
        let index_name = collection
            .iter()
            .map(|(name, _)| name)
            .filter(|name| name.as_str() == "index.json" || name.ends_with("/index.json"))
            .min_by_key(|name| name.len())
            .cloned()
            .ok_or_else(|| anyhow!("the holder's list has no index.json"))?;
        let index_hash = collection.iter().find(|(name, _)| *name == index_name).map(|(_, h)| *h).unwrap();
        let index_bytes = self.holder.get(index_hash).await.context("fetching index.json")?;
        let index: serde_json::Value = serde_json::from_slice(&index_bytes).context("reading index.json")?;

        // index.json's lines: header, then each track's init and segments, each { path, bytes, cid }.
        let mut listed: HashMap<String, (String, u64)> = HashMap::new();
        let mut add = |v: &serde_json::Value| {
            if let (Some(path), Some(cid)) = (v.get("path").and_then(|x| x.as_str()), v.get("cid").and_then(|x| x.as_str())) {
                listed.insert(path.to_string(), (cid.to_string(), v.get("bytes").and_then(|x| x.as_u64()).unwrap_or(0)));
            }
        };
        if let Some(h) = index.get("header") {
            add(h);
        }
        for track in index.get("tracks").and_then(|t| t.as_array()).into_iter().flatten() {
            if let Some(init) = track.get("init") {
                add(init);
            }
            for seg in track.get("segments").and_then(|s| s.as_array()).into_iter().flatten() {
                add(seg);
            }
        }
        listed.insert(index_name.clone(), (cid_of(&index_bytes), index_bytes.len() as u64));

        let mut pairing = Pairing {
            source: index.get("source").and_then(|s| s.as_str()).unwrap_or("a MUXL video").to_string(),
            gops: index.get("gops").and_then(|g| g.as_u64()).unwrap_or(0),
            ..Default::default()
        };
        for (name, hash) in collection.iter() {
            match listed.remove(name) {
                Some((cid, size)) => {
                    pairing.by_cid.insert(cid, Entry { hash: *hash, path: name.clone(), size });
                }
                None => pairing.unpaired.push(name.clone()),
            }
        }
        pairing.unpaired.extend(listed.into_keys());
        pairing.unpaired.sort();
        let pairing = Arc::new(pairing);
        {
            let mut st = self.state.lock().unwrap();
            st.pairing = Some(pairing.clone());
            st.pairing_problem = None;
            // index.json is already in hand, checked by BLAKE3: keep it as a copy.
            let index_cid = cid_of(&index_bytes);
            st.copy_bytes += index_bytes.len() as u64;
            st.copies.insert(index_cid, index_bytes);
        }
        log(format!(
            "paired   {} files of {} in {} ms ({} not paired{}); holder {}",
            pairing.by_cid.len(),
            pairing.source,
            t0.elapsed().as_millis(),
            pairing.unpaired.len(),
            if pairing.unpaired.is_empty() { String::new() } else { format!(": {}", pairing.unpaired.join(", ")) },
            self.holder.route()
        ));
        Ok(pairing)
    }

    /// Pair now, and again every `pairing_retry` until it works (the holder may be off when the gateway starts).
    pub fn start_pairing(self: &Arc<Self>) {
        let me = self.clone();
        tokio::spawn(async move {
            loop {
                match tokio::time::timeout(me.config.pairing_timeout, me.pair()).await {
                    Ok(Ok(_)) => return,
                    Ok(Err(err)) => me.pairing_failed(format!("{err:#}")),
                    Err(_) => me.pairing_failed(format!("no answer within {} s", me.config.pairing_timeout.as_secs())),
                }
                tokio::time::sleep(me.config.pairing_retry).await;
            }
        });
    }

    fn pairing_failed(&self, why: String) {
        log(format!("pairing  failed: {why}; trying again in {} s", self.config.pairing_retry.as_secs()));
        self.state.lock().unwrap().pairing_problem = Some(why);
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
        let Some(pairing) = self.pairing() else {
            return done(Outcome::Unpaired, None, None, None);
        };
        let Some(entry) = pairing.by_cid.get(cid).cloned() else {
            return done(Outcome::Unknown, None, None, None);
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
            Ok(Ok(Err(FetchError::Holder(err)))) => {
                self.mark_down();
                done(Outcome::HolderError, None, Some(entry.path), Some(format!("{err:#}")))
            }
            Ok(Err(join)) => {
                self.mark_down();
                done(Outcome::HolderError, None, Some(entry.path), Some(join.to_string()))
            }
            Err(_) => {
                self.mark_down();
                // The fetch carries on: if the piece arrives later, it is checked and kept (logged as "late").
                let path = entry.path.clone();
                tokio::spawn(async move {
                    let t1 = Instant::now();
                    if let Ok(Ok(bytes)) = task.await {
                        log(format!("{} late     {} bytes, kept {} ms after its 404  {}", tail(&bytes_cid(&bytes)), bytes.len(), t1.elapsed().as_millis(), path));
                    }
                });
                done(Outcome::Slow, None, Some(entry.path), None)
            }
        }
    }

    async fn fetch(&self, cid: &str, entry: &Entry) -> Result<Bytes, FetchError> {
        let bytes = self.holder.get(entry.hash).await.map_err(FetchError::Holder)?;
        let got = cid_of(&bytes);
        if got != cid {
            return Err(FetchError::Mismatch(format!("the holder's {} is {} ({} bytes)", entry.path, got, bytes.len())));
        }
        let mut st = self.state.lock().unwrap();
        st.fetched += 1;
        if st.copies.insert(cid.to_string(), bytes.clone()).is_none() {
            st.copy_bytes += bytes.len() as u64;
        }
        Ok(bytes)
    }

    fn copy(&self, cid: &str) -> Option<Bytes> {
        self.state.lock().unwrap().copies.get(cid).cloned()
    }

    fn path_of(&self, cid: &str) -> Option<String> {
        self.pairing().and_then(|p| p.by_cid.get(cid).map(|e| e.path.clone()))
    }

    fn holder_down(&self) -> bool {
        let st = self.state.lock().unwrap();
        matches!(st.down_until, Some(t) if Instant::now() < t)
    }

    fn mark_down(&self) {
        self.state.lock().unwrap().down_until = Some(Instant::now() + self.config.remember);
        self.holder.reset();
    }

    /// The `/` page: what this is and what it holds.
    pub fn status(&self) -> String {
        let st = self.state.lock().unwrap();
        let mut out = String::from(
            "muxl-iroh-gateway: pieces of a MUXL video by sha-256 CID at /pieces/<cid>, fetched over iroh from a sendme holder\n\
             (Round C of Raku's mixed-sources lab; turn it on in Raku with #lab-pieces=iroh).\n\n",
        );
        match &st.pairing {
            Some(p) => out.push_str(&format!(
                "Paired: {} pieces of {} ({} one-second pieces a track){}.\n",
                p.by_cid.len(),
                p.source,
                p.gops,
                if p.unpaired.is_empty() { String::new() } else { format!("; {} files not paired", p.unpaired.len()) }
            )),
            None => out.push_str(&format!(
                "Not paired yet: {}.\n",
                st.pairing_problem.as_deref().unwrap_or("asking the holder for its list")
            )),
        }
        out.push_str(&format!(
            "Held in memory: {} pieces, {:.1} MB ({} fetched from the holder since this machine started {} s ago).\n",
            st.copies.len(),
            st.copy_bytes as f64 / 1e6,
            st.fetched,
            self.started.elapsed().as_secs()
        ));
        let down = matches!(st.down_until, Some(t) if Instant::now() < t);
        out.push_str(&format!(
            "The holder: {}{}.\n",
            self.holder.route(),
            if down { " (not answering lately: asked again in a few seconds)" } else { "" }
        ));
        out
    }
}

fn bytes_cid(bytes: &[u8]) -> String {
    cid_of(bytes)
}

/// The last 8 characters of a CID, as muxl-pieces-lab's log shows them.
pub fn tail(cid: &str) -> &str {
    &cid[cid.len().saturating_sub(8)..]
}

/// Lets iroh-blobs' `Collection::load` read the collection's two small blobs straight from the holder.
struct HolderStore(Arc<dyn Holder>);

impl iroh_blobs::format::collection::SimpleStore for HolderStore {
    fn load(&self, hash: Hash) -> impl Future<Output = n0_error::Result<Bytes>> + Send + '_ {
        async move { self.0.get(hash).await.map_err(|e| n0_error::anyerr!("{e:#}")) }
    }
}
