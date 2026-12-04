//! Runs the gateway (0.2.0, the BLAKE3 round). Settings (Fly secrets or plain environment):
//!   RECORDS        the video records to serve: at:// addresses, separated by commas or spaces (Doodle-Oop for now)
//!   HOLDER         the holder's iroh node id, or the ticket sendme prints (its node id, and any addresses in it)
//!   PLC_DIRECTORY  where did:plc documents are read (default https://plc.directory)
//!   ALLOW_ORIGINS  origins named in CORS answers, comma-separated (default Raku's two)
//!   PORT           default 8080
//! (SENDME_TICKET, Round C's setting, is no longer read.)

use anyhow::{bail, Context as _};
use iroh::{endpoint::presets, Endpoint};
use muxl_iroh_gateway::{holder_addr, http, log, records::parse_at_uri, Config, Gateway, IrohHolder, MakeEndpoint, RecordSource, VERSION};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let holder = std::env::var("HOLDER").context("HOLDER isn't set: fly secrets set HOLDER=… (the ticket sendme send prints, or its node id)")?;
    let addr = holder_addr(&holder)?;
    let id = addr.id;
    let records: Vec<String> = std::env::var("RECORDS")
        .context("RECORDS isn't set: fly secrets set RECORDS=at://… (the video records to serve)")?
        .split([',', ' ', '\n'])
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .collect();
    if records.is_empty() {
        bail!("RECORDS names no records");
    }
    for r in &records {
        parse_at_uri(r)?;
    }
    let plc = std::env::var("PLC_DIRECTORY").unwrap_or_else(|_| "https://plc.directory".into());
    let mut config = Config::default();
    if let Ok(list) = std::env::var("ALLOW_ORIGINS") {
        config.origins = list.split(',').map(|s| s.trim().to_string()).filter(|s| !s.is_empty()).collect();
    }
    let port: u16 = std::env::var("PORT").ok().and_then(|p| p.parse().ok()).unwrap_or(8080);

    // A fresh identity for each endpoint (the gateway only asks; nobody needs to find it). N0: iroh's relays and its
    // DNS address lookup, so the holder is found by its node id alone, wherever it is.
    let make: MakeEndpoint = Box::new(|| Box::pin(async { Ok(Endpoint::bind(presets::N0).await?) }));
    let holder = IrohHolder::new(make, addr);
    let gateway = Gateway::new(std::sync::Arc::new(holder), id.to_string(), RecordSource::new(&plc)?, records.clone(), config.clone());
    log(format!(
        "muxl-iroh-gateway {VERSION} on port {port}; holder {id}; records {}; answering {}",
        records.join(", "),
        config.origins.join(", ")
    ));
    gateway.start_loading();

    let listener = tokio::net::TcpListener::bind(("0.0.0.0", port)).await?;
    axum::serve(listener, http::router(gateway)).with_graceful_shutdown(async {
        let _ = tokio::signal::ctrl_c().await;
    })
    .await?;
    Ok(())
}
