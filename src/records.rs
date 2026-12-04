//! Reading a video record and its index.json (B5). The record names index.json by its sha-256 CID (`muxl.index`), so
//! index.json, and the BLAKE3 labels on its lines (B2), are trusted that way. A line is used only if the record lists
//! its CID among its MUXL blobs; a line without a label is noted (a video not relabelled) and not served.

use std::{collections::HashSet, sync::Arc, time::Duration};

use anyhow::{anyhow, bail, Context as _};
use bytes::Bytes;
use iroh_blobs::Hash;
use serde_json::Value;

use crate::{cid_of, hash_from_hex, looks_like_cid, VERSION};

/// The largest index.json the gateway reads (Doodle-Oop's is 68 KB with labels; a long concert's a few hundred KB).
pub const MAX_INDEX_BYTES: usize = 4 * 1024 * 1024;
/// The largest record or DID document.
const MAX_JSON_BYTES: usize = 2 * 1024 * 1024;

/// One piece a record lists, from its index.json line.
#[derive(Clone, Debug)]
pub struct Line {
    pub cid: String,
    pub path: String,
    pub size: u64,
    pub blake3: Option<Hash>,
}

/// A video record as read: its address and version, its title, its index.json (checked) and the pieces' lines.
#[derive(Debug)]
pub struct Video {
    pub uri: String,
    pub record_cid: String,
    pub title: String,
    pub index_cid: String,
    pub index_bytes: Bytes,
    pub lines: Vec<Line>,
}

/// Where records come from: the DID's PDS, found through plc.directory (or a did:web's own host).
#[derive(Clone)]
pub struct RecordSource {
    plc: String,
    client: reqwest::Client,
}

/// `at://did/collection/rkey` → its three parts.
pub fn parse_at_uri(uri: &str) -> anyhow::Result<(String, String, String)> {
    let rest = uri.strip_prefix("at://").ok_or_else(|| anyhow!("{uri} isn't an at:// address"))?;
    let parts: Vec<&str> = rest.split('/').collect();
    let ok = |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_alphanumeric() || b".:-_~".contains(&b));
    if parts.len() != 3 || !parts[0].starts_with("did:") || !parts.iter().all(|p| ok(p)) {
        bail!("{uri} isn't at://did/collection/rkey");
    }
    Ok((parts[0].to_string(), parts[1].to_string(), parts[2].to_string()))
}

/// The CIDs a record lists in its `muxl` section: index.json, the header, each init and piece.
pub fn muxl_blobs(value: &Value) -> HashSet<String> {
    fn walk(v: &Value, out: &mut HashSet<String>) {
        match v {
            Value::Array(a) => a.iter().for_each(|x| walk(x, out)),
            Value::Object(o) => {
                if o.get("$type").and_then(|t| t.as_str()) == Some("blob") {
                    if let Some(link) = o.get("ref").and_then(|r| r.get("$link")).and_then(|l| l.as_str()) {
                        out.insert(link.to_string());
                    }
                } else {
                    o.values().for_each(|x| walk(x, out));
                }
            }
            _ => {}
        }
    }
    let mut out = HashSet::new();
    if let Some(m) = value.get("muxl") {
        walk(m, &mut out);
    }
    out
}

/// index.json's lines (the header, each track's init and pieces) that the record lists, with their labels.
pub fn lines_of(index: &Value, listed: &HashSet<String>) -> anyhow::Result<Vec<Line>> {
    if index.get("muxl").and_then(|m| m.as_u64()) != Some(1) {
        bail!("index.json isn't MUXL's (no \"muxl\": 1)");
    }
    let mut raw = Vec::new();
    if let Some(h) = index.get("header") {
        raw.push(h);
    }
    for track in index.get("tracks").and_then(|t| t.as_array()).into_iter().flatten() {
        raw.extend(track.get("init"));
        raw.extend(track.get("segments").and_then(|s| s.as_array()).into_iter().flatten());
    }
    let mut lines = Vec::new();
    for v in raw {
        let Some(cid) = v.get("cid").and_then(|c| c.as_str()).filter(|c| looks_like_cid(c)) else { continue };
        if !listed.contains(cid) {
            continue;
        }
        let blake3 = match v.get("blake3") {
            None => None,
            Some(b) => Some(b.as_str().and_then(hash_from_hex).ok_or_else(|| anyhow!("index.json's blake3 for {cid} isn't 64 hex digits"))?),
        };
        lines.push(Line {
            cid: cid.to_string(),
            path: v.get("path").and_then(|p| p.as_str()).unwrap_or("?").to_string(),
            size: v.get("bytes").and_then(|b| b.as_u64()).unwrap_or(0),
            blake3,
        });
    }
    if lines.is_empty() {
        bail!("index.json lists none of the record's pieces");
    }
    Ok(lines)
}

impl RecordSource {
    /// `plc`: where did:plc documents are read (https://plc.directory; a stand-in in tests).
    pub fn new(plc: &str) -> anyhow::Result<Self> {
        let tls = rustls::ClientConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
            .with_safe_default_protocol_versions()?
            .with_root_certificates(rustls::RootCertStore { roots: webpki_roots::TLS_SERVER_ROOTS.to_vec() })
            .with_no_client_auth();
        let client = reqwest::Client::builder()
            .tls_backend_preconfigured(tls)
            .user_agent(format!("muxl-iroh-gateway/{VERSION}"))
            .connect_timeout(Duration::from_secs(5))
            .timeout(Duration::from_secs(20))
            .build()?;
        Ok(Self { plc: plc.trim_end_matches('/').to_string(), client })
    }

    async fn get(&self, url: &str, max: usize) -> anyhow::Result<Bytes> {
        let res = self.client.get(url).send().await.with_context(|| format!("asking {url}"))?;
        let status = res.status();
        if !status.is_success() {
            bail!("{url} answered {status}");
        }
        if res.content_length().is_some_and(|n| n as usize > max) {
            bail!("{url} is over {max} bytes");
        }
        let body = res.bytes().await.with_context(|| format!("reading {url}"))?;
        if body.len() > max {
            bail!("{url} is over {max} bytes");
        }
        Ok(body)
    }

    async fn json(&self, url: &str) -> anyhow::Result<Value> {
        let body = self.get(url, MAX_JSON_BYTES).await?;
        serde_json::from_slice(&body).with_context(|| format!("{url} didn't answer with JSON"))
    }

    /// The PDS a DID names in its document.
    pub async fn pds_of(&self, did: &str) -> anyhow::Result<String> {
        let url = if did.starts_with("did:plc:") {
            format!("{}/{did}", self.plc)
        } else if let Some(host) = did.strip_prefix("did:web:") {
            format!("https://{host}/.well-known/did.json")
        } else {
            bail!("{did}: only did:plc and did:web are read");
        };
        let doc = self.json(&url).await?;
        let pds = doc
            .get("service")
            .and_then(|s| s.as_array())
            .into_iter()
            .flatten()
            .find(|s| {
                s.get("id").and_then(|i| i.as_str()).is_some_and(|i| i.ends_with("#atproto_pds"))
                    || s.get("type").and_then(|t| t.as_str()) == Some("AtprotoPersonalDataServer")
            })
            .and_then(|s| s.get("serviceEndpoint"))
            .and_then(|e| e.as_str())
            .ok_or_else(|| anyhow!("{did}'s document names no PDS"))?;
        Ok(pds.trim_end_matches('/').to_string())
    }

    /// Read one video record (B5): the record, then its index.json by the CID it gives, checked, then the lines.
    pub async fn video(&self, uri: &str) -> anyhow::Result<Video> {
        let (did, collection, rkey) = parse_at_uri(uri)?;
        let pds = self.pds_of(&did).await?;
        let rec = self
            .json(&format!("{pds}/xrpc/com.atproto.repo.getRecord?repo={did}&collection={collection}&rkey={rkey}"))
            .await
            .context("reading the record")?;
        let value = rec.get("value").ok_or_else(|| anyhow!("the record has no value"))?;
        let record_cid = rec.get("cid").and_then(|c| c.as_str()).unwrap_or("?").to_string();
        if value.get("format").and_then(|f| f.as_str()) != Some("muxl") {
            bail!("the record isn't a MUXL video (format isn't \"muxl\")");
        }
        let index_cid = value
            .pointer("/muxl/index/ref/$link")
            .and_then(|l| l.as_str())
            .filter(|c| looks_like_cid(c))
            .ok_or_else(|| anyhow!("the record names no index.json"))?
            .to_string();
        let index_bytes = self
            .get(&format!("{pds}/xrpc/com.atproto.sync.getBlob?did={did}&cid={index_cid}"), MAX_INDEX_BYTES)
            .await
            .context("fetching index.json")?;
        let got = cid_of(&index_bytes);
        if got != index_cid {
            bail!("index.json from the PDS is {got}, not the {index_cid} the record names");
        }
        let index: Value = serde_json::from_slice(&index_bytes).context("reading index.json")?;
        let listed = muxl_blobs(value);
        let lines = lines_of(&index, &listed)?;
        let title = value.get("title").and_then(|t| t.as_str()).unwrap_or("a MUXL video").to_string();
        Ok(Video { uri: uri.to_string(), record_cid, title, index_cid, index_bytes, lines })
    }
}
