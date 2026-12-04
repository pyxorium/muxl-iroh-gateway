//! The gateway against a real iroh-blobs holder in the test (a node serving a small folder as a collection, exactly as
//! `sendme send` stores one: names relative to the folder's parent, e.g. `media/video/segment_0000.m4s`), and against a
//! stand-in holder for the slow case. No relays and no DNS: everything on 127.0.0.1.

use std::{
    collections::HashMap,
    net::SocketAddr,
    sync::Arc,
    time::{Duration, Instant},
};

use bytes::Bytes;
use http_body_util::BodyExt;
use iroh::{endpoint::presets, protocol::Router, Endpoint, EndpointAddr, RelayMode, SecretKey};
use iroh_blobs::{api::TempTag, format::collection::Collection, store::mem::MemStore, BlobsProtocol, Hash};
use muxl_iroh_gateway::{cid_of, http::router, Config, Gateway, Holder, IrohHolder, MakeEndpoint, Outcome};
use tower::ServiceExt;

/// A tiny video folder: three pieces and a header listed in index.json with their real CIDs; one listed with a wrong
/// CID (index.json and the folder disagree); one file not listed; one listed but missing from the folder.
struct Folder {
    files: Vec<(String, Bytes)>,
}

fn piece(name: &str, len: usize) -> Bytes {
    Bytes::from((0..len).map(|i| (i as u8) ^ name.len() as u8 ^ (i / 7) as u8).collect::<Vec<u8>>())
}

fn folder() -> Folder {
    let header = piece("header", 900);
    let init = piece("media/video/init.mp4", 300);
    let s0 = piece("media/video/segment_0000.m4s", 40_000);
    let s1 = piece("media/video/segment_0001.m4s", 41_000);
    let a0 = piece("media/audio/segment_0000.m4s", 9_000);
    let line = |path: &str, b: &Bytes| serde_json::json!({ "path": path, "bytes": b.len(), "cid": cid_of(b) });
    let index = serde_json::json!({
        "muxl": 1, "source": "test-video.mp4", "gops": 2,
        "header": line("media/header.mp4", &header),
        "tracks": [
            { "kind": "video", "init": line("media/video/init.mp4", &init),
              "segments": [line("media/video/segment_0000.m4s", &s0), line("media/video/segment_0001.m4s", &s1)] },
            { "kind": "audio",
              // The wrong CID on purpose: the sha-256 CID of other bytes.
              "segments": [ { "path": "media/audio/segment_0000.m4s", "bytes": 9000, "cid": cid_of(b"not these bytes") },
                            { "path": "media/audio/segment_0001.m4s", "bytes": 9000, "cid": cid_of(b"never in the folder") } ] }
        ]
    });
    let index = Bytes::from(serde_json::to_vec_pretty(&index).unwrap());
    Folder {
        files: vec![
            ("media/index.json".into(), index),
            ("media/header.mp4".into(), header),
            ("media/video/init.mp4".into(), init),
            ("media/video/segment_0000.m4s".into(), s0),
            ("media/video/segment_0001.m4s".into(), s1),
            ("media/audio/segment_0000.m4s".into(), a0),
            ("media/notes.txt".into(), Bytes::from_static(b"not listed in index.json")),
        ],
    }
}

impl Folder {
    fn get(&self, path: &str) -> Bytes {
        self.files.iter().find(|(p, _)| p == path).unwrap().1.clone()
    }
}

/// A holder like `sendme send`: an iroh-blobs node with the folder stored as a collection.
struct TestHolder {
    router: Router,
    _tags: Vec<TempTag>,
    root: Hash,
    addr: EndpointAddr,
}

async fn start_holder(folder: &Folder, key: SecretKey, at: SocketAddr) -> TestHolder {
    let store = MemStore::new();
    let mut tags = Vec::new();
    let mut collection = Collection::default();
    let mut files = folder.files.clone();
    files.sort_by(|a, b| a.0.cmp(&b.0));
    for (name, bytes) in files {
        let tag = store.add_bytes(bytes).temp_tag().await.unwrap();
        collection.push(name, tag.hash());
        tags.push(tag);
    }
    let root_tag = collection.store(&store).await.unwrap();
    let root = root_tag.hash();
    tags.push(root_tag);
    // A restarted holder takes its old port back; the closed one may hold it a moment longer.
    let mut tries = 0;
    let ep = loop {
        let built = Endpoint::builder(presets::Minimal).relay_mode(RelayMode::Disabled).secret_key(key.clone()).bind_addr(at).unwrap().bind().await;
        match built {
            Ok(ep) => break ep,
            Err(err) if tries < 40 => {
                tries += 1;
                let _ = err;
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            Err(err) => panic!("binding {at}: {err:#}"),
        }
    };
    let port = ep.bound_sockets().into_iter().find(|s| s.is_ipv4()).unwrap().port();
    let addr = EndpointAddr::new(ep.id()).with_ip_addr(SocketAddr::from(([127, 0, 0, 1], port)));
    let blobs = BlobsProtocol::new(&store, None);
    let router = Router::builder(ep).accept(iroh_blobs::ALPN, blobs).spawn();
    TestHolder { router, _tags: tags, root, addr }
}

async fn gateway_for(holder: &TestHolder, config: Config) -> Arc<Gateway> {
    let make: MakeEndpoint = Box::new(|| Box::pin(async { Ok(Endpoint::builder(presets::Minimal).relay_mode(RelayMode::Disabled).bind().await?) }));
    Gateway::new(Arc::new(IrohHolder::new(make, holder.addr.clone())), holder.root, config)
}

fn quick() -> Config {
    Config { give_up: Duration::from_millis(1000), remember: Duration::from_millis(600), ..Config::default() }
}

#[test]
fn the_decided_settings() {
    let c = Config::default();
    assert_eq!(c.give_up, Duration::from_millis(1000), "MX27: about 1 s");
    assert_eq!(c.remember, Duration::from_secs(10), "MX27: about 10 s");
    assert_eq!(c.origins, vec!["https://raku.lexicographer.space", "http://127.0.0.1:5180"]);
}

#[tokio::test]
async fn pairs_the_holders_list_with_index_json_by_path() {
    let f = folder();
    let holder = start_holder(&f, SecretKey::generate(), "127.0.0.1:0".parse().unwrap()).await;
    let gw = gateway_for(&holder, quick()).await;
    let p = gw.pair().await.unwrap();
    // header, init, two video pieces, the audio piece (wrong CID: paired to it all the same), index.json itself.
    assert_eq!(p.by_cid.len(), 6);
    assert_eq!(p.by_cid[&cid_of(&f.get("media/video/segment_0001.m4s"))].path, "media/video/segment_0001.m4s");
    assert_eq!(p.by_cid[&cid_of(&f.get("media/index.json"))].path, "media/index.json");
    assert_eq!(p.unpaired, vec!["media/audio/segment_0001.m4s".to_string(), "media/notes.txt".to_string()]);
    assert_eq!(p.source, "test-video.mp4");
    assert!(gw.status().contains("Paired: 6 pieces of test-video.mp4"));
    // index.json came in while pairing: it's already a copy.
    let a = gw.piece(&cid_of(&f.get("media/index.json"))).await;
    assert_eq!(a.outcome, Outcome::Copy);
    holder.router.shutdown().await.unwrap();
}

#[tokio::test]
async fn fetches_a_single_piece_by_hash_then_answers_from_memory() {
    let f = folder();
    let holder = start_holder(&f, SecretKey::generate(), "127.0.0.1:0".parse().unwrap()).await;
    let gw = gateway_for(&holder, quick()).await;
    gw.pair().await.unwrap();
    let want = f.get("media/video/segment_0000.m4s");
    let a = gw.piece(&cid_of(&want)).await;
    assert_eq!(a.outcome, Outcome::Fetched);
    assert_eq!(a.bytes.unwrap(), want);
    assert!(gw.status().contains("Held in memory: 2 pieces"), "{}", gw.status());
    // The holder gone: the copy still answers.
    holder.router.shutdown().await.unwrap();
    let b = gw.piece(&cid_of(&want)).await;
    assert_eq!(b.outcome, Outcome::Copy);
    assert_eq!(b.bytes.unwrap(), want);
}

#[tokio::test]
async fn unknown_cids_and_mismatches_get_404s_and_nothing_is_kept() {
    let f = folder();
    let holder = start_holder(&f, SecretKey::generate(), "127.0.0.1:0".parse().unwrap()).await;
    let gw = gateway_for(&holder, quick()).await;
    // Before pairing: unpaired.
    assert_eq!(gw.piece(&cid_of(&f.get("media/header.mp4"))).await.outcome, Outcome::Unpaired);
    gw.pair().await.unwrap();
    assert_eq!(gw.piece(&cid_of(b"something else")).await.outcome, Outcome::Unknown);
    assert_eq!(gw.piece("not-a-cid").await.outcome, Outcome::Unknown);
    assert_eq!(gw.piece(&cid_of(b"never in the folder")).await.outcome, Outcome::Unknown);
    // index.json names other bytes for the audio piece: the holder's real bytes don't match, so 404, not kept,
    // and the holder isn't counted as down (the next piece is fetched at once).
    let wrong = gw.piece(&cid_of(b"not these bytes")).await;
    assert_eq!(wrong.outcome, Outcome::Mismatch);
    assert!(wrong.bytes.is_none());
    assert_eq!(gw.piece(&cid_of(b"not these bytes")).await.outcome, Outcome::Mismatch);
    assert_eq!(gw.piece(&cid_of(&f.get("media/header.mp4"))).await.outcome, Outcome::Fetched);
    holder.router.shutdown().await.unwrap();
}

#[tokio::test]
async fn holder_closed_gives_up_quickly_remembers_then_picks_up_a_restarted_holder() {
    let f = folder();
    let key = SecretKey::generate();
    let holder = start_holder(&f, key.clone(), "127.0.0.1:0".parse().unwrap()).await;
    let at = holder.addr.ip_addrs().next().copied().unwrap();
    let gw = gateway_for(&holder, quick()).await;
    gw.pair().await.unwrap();
    assert_eq!(gw.piece(&cid_of(&f.get("media/video/init.mp4"))).await.outcome, Outcome::Fetched);

    // sendme closed (Ctrl+C) mid-video: the node and its socket gone.
    let root = holder.root;
    holder.router.shutdown().await.unwrap();
    holder.router.endpoint().close().await;
    drop(holder);
    let s1 = cid_of(&f.get("media/video/segment_0001.m4s"));
    let t0 = Instant::now();
    let a = gw.piece(&s1).await;
    assert!(matches!(a.outcome, Outcome::HolderError | Outcome::Slow), "{:?}", a.outcome);
    assert!(t0.elapsed() < Duration::from_millis(1400), "gave up in {:?}", t0.elapsed());
    // Remembered: the next ask doesn't wait at all.
    let t1 = Instant::now();
    assert_eq!(gw.piece(&cid_of(&f.get("media/header.mp4"))).await.outcome, Outcome::Remembered);
    assert!(t1.elapsed() < Duration::from_millis(50));
    assert!(gw.status().contains("not answering lately"));

    // sendme started again (same IROH_SECRET, same folder: same id and collection), at the same address here.
    let again = start_holder(&f, key, at).await;
    assert_eq!(again.root, root, "same folder, same collection hash");
    tokio::time::sleep(Duration::from_millis(700)).await;
    let mut outcome = Outcome::Remembered;
    for _ in 0..8 {
        outcome = gw.piece(&s1).await.outcome;
        // Fetched, or (when re-connecting took over 1 s) given up, arrived late, kept, and answered as a copy.
        if matches!(outcome, Outcome::Fetched | Outcome::Copy) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(700)).await;
    }
    assert!(matches!(outcome, Outcome::Fetched | Outcome::Copy), "picked up the restarted holder: {outcome:?}");
    // And a piece never asked before comes straight from the restarted holder.
    tokio::time::sleep(Duration::from_millis(700)).await;
    assert_eq!(gw.piece(&cid_of(&f.get("media/header.mp4"))).await.outcome, Outcome::Fetched);
    again.router.shutdown().await.unwrap();
}

/// A stand-in holder that serves blobs from memory, slowly for chosen ones.
struct SlowHolder {
    blobs: HashMap<Hash, Bytes>,
    slow: Hash,
    delay: Duration,
}

impl Holder for SlowHolder {
    fn get(&self, hash: Hash) -> std::pin::Pin<Box<dyn std::future::Future<Output = anyhow::Result<Bytes>> + Send + '_>> {
        Box::pin(async move {
            if hash == self.slow {
                tokio::time::sleep(self.delay).await;
            }
            self.blobs.get(&hash).cloned().ok_or_else(|| anyhow::anyhow!("not here"))
        })
    }
    fn route(&self) -> String {
        "stand-in".into()
    }
}

fn stand_in(f: &Folder, slow_path: &str, delay: Duration) -> (Arc<SlowHolder>, Hash) {
    let mut blobs = HashMap::new();
    let mut collection = Collection::default();
    let mut slow = Hash::EMPTY;
    for (name, bytes) in &f.files {
        let h = Hash::new(bytes);
        if name == slow_path {
            slow = h;
        }
        blobs.insert(h, bytes.clone());
        collection.push(name.clone(), h);
    }
    let mut root = Hash::EMPTY;
    for b in collection.to_blobs() {
        root = Hash::new(&b);
        blobs.insert(root, b);
    }
    (Arc::new(SlowHolder { blobs, slow, delay }), root)
}

#[tokio::test]
async fn a_slow_piece_is_given_up_at_one_second_and_kept_when_it_arrives() {
    let f = folder();
    let (holder, root) = stand_in(&f, "media/video/segment_0001.m4s", Duration::from_millis(1500));
    let gw = Gateway::new(holder, root, quick());
    gw.pair().await.unwrap();
    let s1 = cid_of(&f.get("media/video/segment_0001.m4s"));
    let t0 = Instant::now();
    let a = gw.piece(&s1).await;
    assert_eq!(a.outcome, Outcome::Slow);
    let took = t0.elapsed();
    assert!(took >= Duration::from_millis(950) && took < Duration::from_millis(1200), "{took:?}");
    // Arrives at 1.5 s and is kept: answered from memory once it's in, holder "down" or not.
    tokio::time::sleep(Duration::from_millis(700)).await;
    let b = gw.piece(&s1).await;
    assert_eq!(b.outcome, Outcome::Copy);
    assert_eq!(b.bytes.unwrap(), f.get("media/video/segment_0001.m4s"));
}

#[tokio::test]
async fn http_answers_like_muxl_pieces_lab() {
    let f = folder();
    let (holder, root) = stand_in(&f, "none", Duration::ZERO);
    let gw = Gateway::new(holder, root, quick());
    gw.pair().await.unwrap();
    let app = router(gw.clone());
    let s0 = f.get("media/video/segment_0000.m4s");

    let get = |path: String, origin: Option<&'static str>| {
        let mut req = axum::http::Request::get(path);
        if let Some(o) = origin {
            req = req.header("origin", o);
        }
        req.body(axum::body::Body::empty()).unwrap()
    };

    let res = app.clone().oneshot(get(format!("/pieces/{}", cid_of(&s0)), Some("https://raku.lexicographer.space"))).await.unwrap();
    assert_eq!(res.status(), 200);
    let h = res.headers().clone();
    assert_eq!(h["content-type"], "application/octet-stream");
    assert_eq!(h["content-length"], s0.len().to_string());
    assert_eq!(h["cache-control"], "no-store");
    assert_eq!(h["x-content-type-options"], "nosniff");
    assert_eq!(h["access-control-allow-origin"], "https://raku.lexicographer.space");
    assert_eq!(h["vary"], "Origin");
    assert_eq!(res.into_body().collect().await.unwrap().to_bytes(), s0);

    // Raku's dev server too; any other origin isn't named.
    let res = app.clone().oneshot(get(format!("/pieces/{}", cid_of(&s0)), Some("http://127.0.0.1:5180"))).await.unwrap();
    assert_eq!(res.headers()["access-control-allow-origin"], "http://127.0.0.1:5180");
    let res = app.clone().oneshot(get(format!("/pieces/{}", cid_of(&s0)), Some("https://thunderbird.cafe"))).await.unwrap();
    assert_eq!(res.status(), 200);
    assert!(res.headers().get("access-control-allow-origin").is_none());

    // Unknown, mismatched and odd paths: 404 with the same headers, never a body that could pass for a piece.
    for path in [format!("/pieces/{}", cid_of(b"nope")), format!("/pieces/{}", cid_of(b"not these bytes")), "/pieces/x".into(), "/other".into()] {
        let res = app.clone().oneshot(get(path.clone(), Some("https://raku.lexicographer.space"))).await.unwrap();
        assert_eq!(res.status(), 404, "{path}");
        assert_eq!(res.headers()["cache-control"], "no-store");
        assert_eq!(res.headers()["access-control-allow-origin"], "https://raku.lexicographer.space");
    }

    // OPTIONS and other methods.
    let pre = axum::http::Request::builder().method("OPTIONS").uri("/pieces/x").header("origin", "https://raku.lexicographer.space").body(axum::body::Body::empty()).unwrap();
    let res = app.clone().oneshot(pre).await.unwrap();
    assert_eq!(res.status(), 204);
    assert_eq!(res.headers()["access-control-allow-methods"], "GET, HEAD, OPTIONS");
    let post = axum::http::Request::builder().method("POST").uri("/").body(axum::body::Body::empty()).unwrap();
    assert_eq!(app.clone().oneshot(post).await.unwrap().status(), 405);

    // The home page.
    let res = app.clone().oneshot(get("/".into(), None)).await.unwrap();
    let text = String::from_utf8(res.into_body().collect().await.unwrap().to_bytes().to_vec()).unwrap();
    assert!(text.contains("muxl-iroh-gateway") && text.contains("Paired: 6 pieces of test-video.mp4") && text.contains("#lab-pieces=iroh"), "{text}");
}

#[test]
fn cid_of_writes_cids_as_raku_and_muxl_pieces_lab_do() {
    // The same answer as muxl-pieces-lab's cidOf (copy-pieces.mjs) for the same bytes.
    assert_eq!(cid_of(b"hello"), "bafkreibm6jg3ux5qumhcn2b3flc3tyu6dmlb4xa7u5bf44yegnrjhc4yeq");
    assert_eq!(cid_of(b"").len(), 59);
    // Doodle-Oop's header CID, from its index.json.
    assert!(muxl_iroh_gateway::looks_like_cid("bafkreieu3kazkl6h4yuixwhsqahlqcgabjipk7m6yzc6p6dz2spnh3u2my"));
    assert!(!muxl_iroh_gateway::looks_like_cid("bafyreifftte3z5r3dkfz667afx5og5mrbofkvbhh2vmljsjjlmrur6jpqy"), "a record CID, not a raw piece");
}
