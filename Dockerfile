# muxl-iroh-gateway: built by Fly at `fly deploy` (nothing to install on the owner's computer).
# A Rust build stage, then a slim run stage with only the binary and CA certificates.
FROM rust:1-slim-bookworm AS build
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY src ./src
RUN cargo build --release --locked

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates && rm -rf /var/lib/apt/lists/*
COPY --from=build /src/target/release/muxl-iroh-gateway /usr/local/bin/muxl-iroh-gateway
EXPOSE 8080
CMD ["muxl-iroh-gateway"]
