//! muxl-iroh-gateway 0.2.0 (the BLAKE3 round): a stand-in PDS (plc.directory's DID document, the record, index.json
//! as a blob) on 127.0.0.1, a real iroh-blobs holder serving the pieces **under other names** (B6: a renamed folder,
//! the files called 0001, 0002, …), and a stand-in holder for the slow case. No relays and no DNS.

use std::{
    collections::HashMap,
    net::SocketAddr,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use axum::{
    extract::{RawQuery, State},
    http::{header, StatusCode},
    response::{IntoResponse, Response},
    routing::get,
    Router as HttpRouter,
};
use bytes::Bytes;
use http_body_util::BodyExt;
use iroh::{endpoint::presets, protocol::Router, Endpoint, EndpointAddr, RelayMode, SecretKey};
use iroh_blobs::{api::TempTag, format::collection::Collection, store::mem::MemStore, BlobsProtocol, Hash};
use muxl_iroh_gateway::{cid_of, hash_from_hex, holder_addr, http::router, records::parse_at_uri, Config, Gateway, Holder, IrohHolder, MakeEndpoint, Outcome, RecordSource};
use serde_json::{json, Value};
use tower::ServiceExt;

const DID: &str = "did:plc:testvideoaccount";
const URI: &str = "at://did:plc:testvideoaccount/cafe.thunderbird.video.track/3n3testvideo2";

fn bytes_of(seed: u8, len: usize) -> Bytes {
    Bytes::from((0..len).map(|i| (i as u8).wrapping_mul(31) ^ seed ^ (i / 7) as u8).collect::<Vec<u8>>())
}
fn blake3_hex(b: &[u8]) -> String {
    Hash::new(b).to_hex().to_string()
}

/// A small video as make-media.mjs writes it: a header and two tracks; every line labelled except one audio piece
/// (as if not relabelled), one video piece labelled with another piece's BLAKE3 (a wrong label), and one line whose
/// CID the record doesn't list.
struct Video {
    files: Vec<(String, Bytes)>,
    index: Bytes,
    record: Value,
    /// A piece the holder won't have (labelled correctly, listed by the record; the holder's copy lacks it).
    missing: String,
}

impl Video {
    fn get(&self, path: &str) -> Bytes {
        self.files.iter().find(|(p, _)| p == path).unwrap().1.clone()
    }
    fn cid(&self, path: &str) -> String {
        cid_of(&self.get(path))
    }
}

fn video() -> Video {
    let files: Vec<(String, Bytes)> = vec![
        ("media/header.mp4".into(), bytes_of(1, 900)),
        ("media/video/init.mp4".into(), bytes_of(2, 693)),
        ("media/video/segment_0000.m4s".into(), bytes_of(3, 40_000)),
        ("media/video/segment_0001.m4s".into(), bytes_of(4, 41_000)),
        ("media/video/segment_0002.m4s".into(), bytes_of(5, 39_000)),
        ("media/audio/init.mp4".into(), bytes_of(6, 620)),
        ("media/audio/segment_0000.m4s".into(), bytes_of(7, 9_000)),
        ("media/audio/segment_0001.m4s".into(), bytes_of(8, 9_100)),
        ("media/audio/segment_0002.m4s".into(), bytes_of(9, 9_200)),
        ("media/audio/segment_0003.m4s".into(), bytes_of(10, 9_300)),
    ];
    let f = |p: &str| files.iter().find(|(x, _)| x == p).unwrap().1.clone();
    let line = |p: &str| json!({ "path": p, "bytes": f(p).len(), "sha256": "…", "blake3": blake3_hex(&f(p)), "cid": cid_of(&f(p)) });
    let mut unlabelled = line("media/audio/segment_0001.m4s");
    unlabelled.as_object_mut().unwrap().remove("blake3");
    let mut wrong = line("media/video/segment_0002.m4s");
    wrong["blake3"] = json!(blake3_hex(&f("media/video/segment_0000.m4s")));
    let index = json!({
        "muxl": 1, "source": "test.mp4", "gops": 3,
        "header": line("media/header.mp4"),
        "flat": { "bytes": 1, "sha256": "…", "blake3": "…", "cid": "…" },
        "tracks": [
            { "kind": "video", "init": line("media/video/init.mp4"),
              "segments": [line("media/video/segment_0000.m4s"), line("media/video/segment_0001.m4s"), wrong] },
            { "kind": "audio", "init": line("media/audio/init.mp4"),
              "segments": [line("media/audio/segment_0000.m4s"), unlabelled, line("media/audio/segment_0002.m4s"), line("media/audio/segment_0003.m4s")] },
        ]
    });
    let index = Bytes::from(serde_json::to_vec_pretty(&index).unwrap());
    let blob = |cid: String| json!({ "$type": "blob", "ref": { "$link": cid }, "mimeType": "video/mp4", "size": 1 });
    let c = |p: &str| cid_of(&f(p));
    // The record lists every piece but audio piece 3 (index.json has a line the record doesn't vouch for).
    let record = json!({
        "$type": "cafe.thunderbird.video.track", "title": "Test Video", "format": "muxl",
        "muxl": {
            "index": blob(cid_of(&index)), "header": blob(c("media/header.mp4")),
            "flat": { "cid": "bafkreiflat", "size": 1 },
            "tracks": [
                { "kind": "video", "init": blob(c("media/video/init.mp4")), "segments": [blob(c("media/video/segment_0000.m4s")), blob(c("media/video/segment_0001.m4s")), blob(c("media/video/segment_0002.m4s"))] },
                { "kind": "audio", "init": blob(c("media/audio/init.mp4")), "segments": [blob(c("media/audio/segment_0000.m4s")), blob(c("media/audio/segment_0001.m4s")), blob(c("media/audio/segment_0002.m4s"))] },
            ]
        },
        "createdAt": "2026-12-04T00:00:00Z"
    });
    Video { files, index, record, missing: "media/audio/segment_0002.m4s".into() }
}

/// JSON answers and query strings without axum's json and query features (the gateway doesn't build with them).
#[allow(non_snake_case)]
fn Json(v: Value) -> Response {
    ([(header::CONTENT_TYPE, "application/json")], v.to_string()).into_response()
}
fn query(raw: Option<String>) -> HashMap<String, String> {
    raw.unwrap_or_default()
        .split('&')
        .filter_map(|kv| kv.split_once('='))
        .map(|(k, v)| (k.to_string(), v.replace("%3A", ":").replace("%2F", "/")))
        .collect()
}

/// A stand-in for plc.directory and the PDS, on one port.
#[derive(Clone, Default)]
struct Pds {
    record: Arc<Mutex<Value>>,
    blobs: Arc<Mutex<HashMap<String, Bytes>>>,
    base: Arc<Mutex<String>>,
    asks: Arc<Mutex<Vec<String>>>,
}

async fn start_pds(v: &Video) -> (Pds, String) {
    let pds = Pds::default();
    *pds.record.lock().unwrap() = v.record.clone();
    pds.blobs.lock().unwrap().insert(cid_of(&v.index), v.index.clone());
    async fn did_doc(State(p): State<Pds>, axum::extract::Path(did): axum::extract::Path<String>) -> Response {
        p.asks.lock().unwrap().push("plc".into());
        if did != DID {
            return StatusCode::NOT_FOUND.into_response();
        }
        let base = p.base.lock().unwrap().clone();
        Json(json!({ "id": DID, "service": [{ "id": "#atproto_pds", "type": "AtprotoPersonalDataServer", "serviceEndpoint": base }] })).into_response()
    }
    async fn get_record(State(p): State<Pds>, RawQuery(raw): RawQuery) -> Response {
        let q = query(raw);
        p.asks.lock().unwrap().push("getRecord".into());
        let want = format!("at://{}/{}/{}", q["repo"], q["collection"], q["rkey"]);
        if want != URI {
            return (StatusCode::BAD_REQUEST, Json(json!({ "error": "RecordNotFound" }))).into_response();
        }
        Json(json!({ "uri": URI, "cid": "bafyreitestrecord", "value": p.record.lock().unwrap().clone() })).into_response()
    }
    async fn get_blob(State(p): State<Pds>, RawQuery(raw): RawQuery) -> Response {
        let q = query(raw);
        p.asks.lock().unwrap().push("getBlob".into());
        match p.blobs.lock().unwrap().get(&q["cid"]) {
            Some(b) => b.clone().into_response(),
            None => (StatusCode::BAD_REQUEST, Json(json!({ "error": "BlobNotFound" }))).into_response(),
        }
    }
    let app = HttpRouter::new()
        .route("/xrpc/com.atproto.repo.getRecord", get(get_record))
        .route("/xrpc/com.atproto.sync.getBlob", get(get_blob))
        .route("/{did}", get(did_doc))
        .with_state(pds.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    *pds.base.lock().unwrap() = base.clone();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (pds, base)
}

/// A holder like `sendme send` on a **renamed copy** (B6): the pieces stored as a collection under the names 0001,
/// 0002, … in another order, nothing named as index.json says, and without `skip` (a piece the copy lacks).
struct TestHolder {
    router: Router,
    _tags: Vec<TempTag>,
    addr: EndpointAddr,
}

async fn start_holder(v: &Video, skip: Option<&str>, key: SecretKey, at: SocketAddr) -> TestHolder {
    let store = MemStore::new();
    let mut tags = Vec::new();
    let mut collection = Collection::default();
    let mut files: Vec<_> = v.files.iter().filter(|(p, _)| Some(p.as_str()) != skip).cloned().collect();
    files.reverse();
    for (n, (_, bytes)) in files.into_iter().enumerate() {
        let tag = store.add_bytes(bytes).temp_tag().await.unwrap();
        collection.push(format!("renamed-copy/{:04}", n + 1), tag.hash());
        tags.push(tag);
    }
    tags.push(collection.store(&store).await.unwrap());
    // A restarted holder takes its old port back; the closed one may hold it a moment longer.
    let mut tries = 0;
    let ep = loop {
        match Endpoint::builder(presets::Minimal).relay_mode(RelayMode::Disabled).secret_key(key.clone()).bind_addr(at).unwrap().bind().await {
            Ok(ep) => break ep,
            Err(_) if tries < 40 => {
                tries += 1;
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            Err(err) => panic!("binding {at}: {err:#}"),
        }
    };
    let port = ep.bound_sockets().into_iter().find(|s| s.is_ipv4()).unwrap().port();
    let addr = EndpointAddr::new(ep.id()).with_ip_addr(SocketAddr::from(([127, 0, 0, 1], port)));
    let router = Router::builder(ep).accept(iroh_blobs::ALPN, BlobsProtocol::new(&store, None)).spawn();
    TestHolder { router, _tags: tags, addr }
}

fn quick() -> Config {
    Config { recheck: Duration::from_millis(500), probe_timeout: Duration::from_millis(2000), load_retry: Duration::from_millis(200), ..Config::default() }
}

fn gateway(holder: Arc<dyn Holder>, plc: &str, config: Config) -> Arc<Gateway> {
    Gateway::new(holder, "testholder0000".into(), RecordSource::new(plc).unwrap(), vec![URI.to_string()], config)
}

fn iroh_gateway(holder: &TestHolder, plc: &str, config: Config) -> Arc<Gateway> {
    let make: MakeEndpoint = Box::new(|| Box::pin(async { Ok(Endpoint::builder(presets::Minimal).relay_mode(RelayMode::Disabled).bind().await?) }));
    gateway(Arc::new(IrohHolder::new(make, holder.addr.clone())), plc, config)
}

#[test]
fn the_decided_settings() {
    let c = Config::default();
    assert_eq!(c.give_up, Duration::from_millis(1000), "MX27: about 1 s");
    assert_eq!(c.recheck, Duration::from_secs(10), "MX28: a background check every 10 s or so");
    assert_eq!(c.origins, vec!["https://raku.lexicographer.space", "http://127.0.0.1:5180"]);
}

#[test]
fn labels_and_addresses_read_as_index_json_and_records_write_them() {
    // Doodle-Oop's first video piece: its blake3 as label-blake3.mjs wrote it, the hash iroh names it by.
    let h = hash_from_hex("06b95460c4af39c4ba47f1fc5a87372721b4defbb6cfebeafbbdb0697304aa70").unwrap();
    assert_eq!(h.to_hex().to_string(), "06b95460c4af39c4ba47f1fc5a87372721b4defbb6cfebeafbbdb0697304aa70");
    assert!(hash_from_hex("06B95460c4af39c4ba47f1fc5a87372721b4defbb6cfebeafbbdb0697304aa70").is_none(), "lower case only");
    assert!(hash_from_hex("bafkr4iagxfkgbrfphhclur7r7rnionzheg2n565wz7v6v655wbuxgbfkoa").is_none(), "hex, not a BLAKE3 CID");
    assert_eq!(
        parse_at_uri("at://did:plc:rqbqpaaluty5v47jwciowpik/cafe.thunderbird.video.track/3n3l4rodhakw5").unwrap(),
        ("did:plc:rqbqpaaluty5v47jwciowpik".into(), "cafe.thunderbird.video.track".into(), "3n3l4rodhakw5".into())
    );
    assert!(parse_at_uri("https://pdsls.dev/at://x").is_err());
    assert!(parse_at_uri("at://did:plc:x/a.b.c").is_err());
    assert!(parse_at_uri("at://did:plc:x/a.b.c/k?x=1").is_err());
    // HOLDER: the node id, or a whole sendme ticket (with or without addresses; any folder): the same holder.
    let key = SecretKey::generate();
    let id = key.public();
    assert_eq!(holder_addr(&id.to_string()).unwrap(), EndpointAddr::new(id));
    let with_addr = EndpointAddr::new(id).with_ip_addr("192.0.2.7:1234".parse().unwrap());
    for addr in [EndpointAddr::new(id), with_addr] {
        let ticket = iroh_blobs::ticket::BlobTicket::new(addr.clone(), Hash::new(b"a folder"), iroh_blobs::BlobFormat::HashSeq).to_string();
        assert!(ticket.starts_with("blob"));
        assert_eq!(holder_addr(&format!(" {ticket}\n")).unwrap(), addr, "the holder from the ticket, not its folder");
    }
    assert!(holder_addr("nonsense").is_err());
    // The same answer as muxl-pieces-lab's cidOf for the same bytes.
    assert_eq!(cid_of(b"hello"), "bafkreibm6jg3ux5qumhcn2b3flc3tyu6dmlb4xa7u5bf44yegnrjhc4yeq");
}

#[tokio::test]
async fn reads_the_record_and_index_json_then_fetches_by_blake3_from_a_renamed_copy() {
    let v = video();
    let (pds, plc) = start_pds(&v).await;
    let holder = start_holder(&v, None, SecretKey::generate(), "127.0.0.1:0".parse().unwrap()).await;
    let gw = iroh_gateway(&holder, &plc, quick());
    assert_eq!(gw.piece(&v.cid("media/header.mp4")).await.outcome, Outcome::Loading, "before the records are read");
    gw.load().await.unwrap();
    assert_eq!(*pds.asks.lock().unwrap(), vec!["plc", "getRecord", "getBlob"], "the DID, the record, index.json: nothing else");
    let status = gw.status();
    assert!(status.contains("Video: Test Video (at://did:plc:testvideoaccount/cafe.thunderbird.video.track/3n3testvideo2; record bafyreitestrecord): 8 pieces by BLAKE3, 1 without a label"), "{status}");
    // index.json came from the PDS, checked against the record: already a copy.
    assert_eq!(gw.piece(&cid_of(&v.index)).await.outcome, Outcome::Copy);
    // Every labelled piece, from a holder that has them all under other names, in another order.
    for p in ["media/header.mp4", "media/video/init.mp4", "media/video/segment_0000.m4s", "media/video/segment_0001.m4s", "media/audio/init.mp4", "media/audio/segment_0000.m4s"] {
        let a = gw.piece(&v.cid(p)).await;
        assert_eq!(a.outcome, Outcome::Fetched, "{p}");
        assert_eq!(a.bytes.unwrap(), v.get(p), "{p}");
        assert_eq!(a.path.as_deref(), Some(p), "the log names index.json's path");
    }
    assert_eq!(gw.piece(&v.cid("media/video/segment_0001.m4s")).await.outcome, Outcome::Copy, "then from memory");
    assert!(gw.status().contains("Held in memory: 7 pieces"), "{}", gw.status());
    // Holder gone: copies still answer.
    holder.router.shutdown().await.unwrap();
    assert_eq!(gw.piece(&v.cid("media/video/segment_0000.m4s")).await.outcome, Outcome::Copy);
}

#[tokio::test]
async fn unlabelled_unlisted_wrongly_labelled_and_missing_pieces_get_404s_and_the_holder_isnt_counted_down() {
    let v = video();
    let (_pds, plc) = start_pds(&v).await;
    let holder = start_holder(&v, Some(&v.missing), SecretKey::generate(), "127.0.0.1:0".parse().unwrap()).await;
    let gw = iroh_gateway(&holder, &plc, quick());
    gw.load().await.unwrap();
    assert_eq!(gw.piece(&v.cid("media/audio/segment_0001.m4s")).await.outcome, Outcome::Unlabelled);
    assert_eq!(gw.piece(&v.cid("media/audio/segment_0003.m4s")).await.outcome, Outcome::Unknown, "in index.json, not in the record");
    assert_eq!(gw.piece(&cid_of(b"something else")).await.outcome, Outcome::Unknown);
    assert_eq!(gw.piece("not-a-cid").await.outcome, Outcome::Unknown);
    // A label naming other bytes: the holder sends those, the sha-256 check refuses them, nothing kept.
    let wrong = gw.piece(&v.cid("media/video/segment_0002.m4s")).await;
    assert_eq!(wrong.outcome, Outcome::Mismatch, "{:?}", wrong.note);
    assert!(wrong.bytes.is_none());
    // The holder's copy lacks a piece: a 404 for it, and the holder is still asked for the next one at once.
    let missing = gw.piece(&v.cid(&v.missing)).await;
    assert_eq!(missing.outcome, Outcome::NotHeld, "{:?}", missing.note);
    assert!(!gw.holder_down());
    assert_eq!(gw.piece(&v.cid("media/header.mp4")).await.outcome, Outcome::Fetched);
    holder.router.shutdown().await.unwrap();
}

#[tokio::test]
async fn refused_an_index_json_that_isnt_the_records() {
    let v = video();
    let (pds, plc) = start_pds(&v).await;
    // The PDS hands back other bytes under index.json's CID.
    pds.blobs.lock().unwrap().insert(cid_of(&v.index), Bytes::from_static(b"{\"muxl\":1}"));
    let holder = start_holder(&v, None, SecretKey::generate(), "127.0.0.1:0".parse().unwrap()).await;
    let gw = iroh_gateway(&holder, &plc, quick());
    let err = gw.load().await.unwrap_err();
    assert!(format!("{err:#}").contains("not the"), "{err:#}");
    assert_eq!(gw.piece(&v.cid("media/header.mp4")).await.outcome, Outcome::Loading, "nothing served from it");
    assert!(gw.status().contains("Not read yet"), "{}", gw.status());
    // Fixed: read on the next try (start_loading keeps trying).
    pds.blobs.lock().unwrap().insert(cid_of(&v.index), v.index.clone());
    gw.start_loading();
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(gw.piece(&v.cid("media/header.mp4")).await.outcome, Outcome::Fetched);
    // And a record that isn't a MUXL video.
    pds.record.lock().unwrap()["format"] = json!("webm");
    let gw2 = iroh_gateway(&holder, &plc, quick());
    assert!(format!("{:#}", gw2.load().await.unwrap_err()).contains("isn't a MUXL video"));
    holder.router.shutdown().await.unwrap();
}

#[tokio::test]
async fn holder_closed_one_wait_then_instant_404s_until_a_background_check_gets_through() {
    let v = video();
    let (_pds, plc) = start_pds(&v).await;
    let key = SecretKey::generate();
    let holder = start_holder(&v, None, key.clone(), "127.0.0.1:0".parse().unwrap()).await;
    let at = holder.addr.ip_addrs().next().copied().unwrap();
    let gw = iroh_gateway(&holder, &plc, quick());
    gw.load().await.unwrap();
    assert_eq!(gw.piece(&v.cid("media/video/segment_0000.m4s")).await.outcome, Outcome::Fetched);

    // sendme closed (Ctrl+C) mid-video.
    holder.router.shutdown().await.unwrap();
    holder.router.endpoint().close().await;
    drop(holder);
    let t0 = Instant::now();
    let a = gw.piece(&v.cid("media/video/segment_0001.m4s")).await;
    assert!(matches!(a.outcome, Outcome::HolderError | Outcome::Slow), "{:?} {:?}", a.outcome, a.note);
    assert!(t0.elapsed() < Duration::from_millis(1400), "the one wait: {:?}", t0.elapsed());
    assert!(gw.holder_down());

    // MX28: for several check periods (500 ms here, 10 s live), every ask is an instant 404: no real piece waits on a
    // retry (Round C's skips), while the background check keeps asking the holder.
    let pieces = ["media/header.mp4", "media/video/segment_0001.m4s", "media/audio/segment_0000.m4s", "media/video/init.mp4"];
    let until = Instant::now() + Duration::from_millis(2600);
    let mut asks = 0;
    while Instant::now() < until {
        let t = Instant::now();
        let a = gw.piece(&v.cid(pieces[asks % pieces.len()])).await;
        assert_eq!(a.outcome, Outcome::Remembered);
        assert!(t.elapsed() < Duration::from_millis(50), "ask {asks} waited {:?}", t.elapsed());
        asks += 1;
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(gw.status().contains("not answering for"), "{}", gw.status());

    // sendme started again (same IROH_SECRET: same node id), here at the same address.
    let again = start_holder(&v, None, key, at).await;
    let t1 = Instant::now();
    while gw.holder_down() && t1.elapsed() < Duration::from_secs(8) {
        // Still instant while the check hasn't got through.
        let t = Instant::now();
        assert_eq!(gw.piece(&v.cid("media/video/segment_0001.m4s")).await.outcome, Outcome::Remembered);
        assert!(t.elapsed() < Duration::from_millis(50));
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(!gw.holder_down(), "a background check got through");
    // The check fetched the smallest piece (the audio init): it's kept.
    assert_eq!(gw.piece(&v.cid("media/audio/init.mp4")).await.outcome, Outcome::Copy);
    // And pieces come from the holder again at once.
    let b = gw.piece(&v.cid("media/video/segment_0001.m4s")).await;
    assert_eq!(b.outcome, Outcome::Fetched, "{:?}", b.note);
    assert_eq!(b.bytes.unwrap(), v.get("media/video/segment_0001.m4s"));
    again.router.shutdown().await.unwrap();
}

/// A stand-in holder that serves blobs from memory, slowly for one.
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

fn stand_in(v: &Video, slow_path: &str, delay: Duration) -> Arc<SlowHolder> {
    let blobs = v.files.iter().map(|(_, b)| (Hash::new(b), b.clone())).collect();
    let slow = v.files.iter().find(|(p, _)| p == slow_path).map(|(_, b)| Hash::new(b)).unwrap_or(Hash::EMPTY);
    Arc::new(SlowHolder { blobs, slow, delay })
}

#[tokio::test]
async fn a_slow_piece_is_given_up_at_one_second_kept_when_it_arrives_and_the_holder_is_back_after_one_check() {
    let v = video();
    let (_pds, plc) = start_pds(&v).await;
    let gw = gateway(stand_in(&v, "media/video/segment_0001.m4s", Duration::from_millis(1500)), &plc, quick());
    gw.load().await.unwrap();
    let s1 = v.cid("media/video/segment_0001.m4s");
    let t0 = Instant::now();
    assert_eq!(gw.piece(&s1).await.outcome, Outcome::Slow);
    let took = t0.elapsed();
    assert!(took >= Duration::from_millis(950) && took < Duration::from_millis(1200), "{took:?}");
    assert!(gw.holder_down());
    // Arrives at 1.5 s and is kept.
    tokio::time::sleep(Duration::from_millis(700)).await;
    let b = gw.piece(&s1).await;
    assert_eq!(b.outcome, Outcome::Copy);
    assert_eq!(b.bytes.unwrap(), v.get("media/video/segment_0001.m4s"));
    // A slow holder is still a holder: the first background check gets through.
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert!(!gw.holder_down());
    assert_eq!(gw.piece(&v.cid("media/header.mp4")).await.outcome, Outcome::Fetched);
}

#[tokio::test]
async fn http_answers_like_muxl_pieces_lab() {
    let v = video();
    let (_pds, plc) = start_pds(&v).await;
    let gw = gateway(stand_in(&v, "none", Duration::ZERO), &plc, quick());
    gw.load().await.unwrap();
    let app = router(gw.clone());
    let s0 = v.get("media/video/segment_0000.m4s");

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

    // Unknown, unlabelled, mismatched and odd paths: 404 with the same headers, never a body that could pass for a piece.
    for path in [
        format!("/pieces/{}", cid_of(b"nope")),
        format!("/pieces/{}", v.cid("media/audio/segment_0001.m4s")),
        format!("/pieces/{}", v.cid("media/video/segment_0002.m4s")),
        "/pieces/x".into(),
        "/other".into(),
    ] {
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
    assert!(text.contains("muxl-iroh-gateway 0.2.0") && text.contains("Video: Test Video") && text.contains("#lab-pieces=iroh") && text.contains("The holder: testholder…"), "{text}");
}
