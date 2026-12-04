//! Runs the gateway: the ticket from SENDME_TICKET (a Fly secret), port 8080 unless PORT says otherwise,
//! Raku's two origins unless ALLOW_ORIGINS (comma-separated) says otherwise.

use std::str::FromStr;

use anyhow::{bail, Context as _};
use iroh::{endpoint::presets, Endpoint};
use iroh_blobs::{ticket::BlobTicket, BlobFormat};
use muxl_iroh_gateway::{http, log, Config, Gateway, IrohHolder, MakeEndpoint};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let ticket = std::env::var("SENDME_TICKET").context("SENDME_TICKET isn't set: fly secrets set SENDME_TICKET=…")?;
    let ticket = BlobTicket::from_str(ticket.trim()).context("SENDME_TICKET isn't a sendme ticket")?;
    if ticket.format() != BlobFormat::HashSeq {
        bail!("SENDME_TICKET names a single file, not a folder: run sendme send on the media folder");
    }
    let mut config = Config::default();
    if let Ok(list) = std::env::var("ALLOW_ORIGINS") {
        config.origins = list.split(',').map(|s| s.trim().to_string()).filter(|s| !s.is_empty()).collect();
    }
    let port: u16 = std::env::var("PORT").ok().and_then(|p| p.parse().ok()).unwrap_or(8080);

    // A fresh identity for each endpoint (the gateway only asks; nobody needs to find it). N0: iroh's relays and its
    // DNS address lookup, so a ticket that names only the holder's id (sendme's --ticket-type id) still finds it.
    let make: MakeEndpoint = Box::new(|| Box::pin(async { Ok(Endpoint::bind(presets::N0).await?) }));
    let holder = IrohHolder::new(make, ticket.addr().clone());
    let gateway = Gateway::new(std::sync::Arc::new(holder), ticket.hash(), config.clone());
    log(format!(
        "muxl-iroh-gateway on port {port}; holder {}; collection {}; answering {}",
        ticket.addr().id,
        ticket.hash(),
        config.origins.join(", ")
    ));
    gateway.start_pairing();

    let listener = tokio::net::TcpListener::bind(("0.0.0.0", port)).await?;
    axum::serve(listener, http::router(gateway)).with_graceful_shutdown(async {
        let _ = tokio::signal::ctrl_c().await;
    })
    .await?;
    Ok(())
}
