# muxl-iroh-gateway

Round C of Raku's mixed-sources lab (`claude/muxl-mixed-sources-notes.md`, MX20 to MX27). A small Fly app that hands Raku the pieces of one MUXL video ("Doodle-Oop") over HTTPS, exactly as muxl-pieces-lab does, but **holds none of its own**: on the first ask for a piece it fetches it **over iroh, by its BLAKE3 hash, from the owner's computer** (`sendme send` on Doodle-Oop's media folder), checks it against the sha-256 CID Raku asked for, keeps it in memory and hands it on. Raku checks every piece again before Clips sees it, so trust doesn't move.

Lab only: turned on in Raku with `#lab-pieces=iroh` (`#lab-pieces=off` turns it off). It can be stopped or deleted after the test without touching anything live.

## What it answers

- `GET /pieces/<sha-256 CID>`: the piece, as `application/octet-stream`, `Cache-Control: no-store`, `X-Content-Type-Options: nosniff`, CORS only for `https://raku.lexicographer.space` and `http://127.0.0.1:5180` (`ALLOW_ORIGINS`, comma-separated, to change). Anything it can't give (not paired, not in the list, the holder not answering, the bytes not matching): **404**, and Raku asks the PDS.
- `GET /`: what it is, how many pieces are paired and held in memory, and how it's connected to the holder (directly or through an iroh relay).
- A log line per ask, for `fly logs`: the CID's last 8 characters, then `copy` (from memory), `fetched` (from the holder just now), `slow` (no piece within 1 s), `error`, `down` (the holder failed in the last 10 s: not asked), `mismatch`, `unknown` or `unpaired`; the size, the time, the path and the asking origin. `late` lines: a piece given up on at 1 s that arrived afterwards (checked and kept). `holder` lines: each connection, its time, and whether it runs directly or via a relay.

## How it works

- **Pairing (MX24).** The `sendme` ticket names a collection: every file in the folder, by path and BLAKE3 hash. At start the gateway fetches that list and `index.json` over iroh and pairs them by path (`media/video/segment_0040.m4s` → its sha-256 CID in `index.json` → its BLAKE3 hash in the list). `index.json` itself is paired by the sha-256 CID of its own bytes (the record's `index` blob). If the holder can't be reached at start, it tries again every 10 s.
- **Memory only (MX26).** A 512 MB machine; Doodle-Oop is about 32 MB. A restart (`fly machine restart`) or Fly's idle stop empties it.
- **A holder that can't be reached (MX27).** No piece within about 1 s, or an error → a 404 at once (Raku asks the PDS), and the gateway remembers for about 10 s that the holder isn't answering (instant 404s meanwhile), then tries again with a fresh connection (and a fresh iroh endpoint: one that has seen a holder go away waits out iroh's 15 s path timeout before reaching it again). A connection attempt is cut off after 5 s. A piece that arrives after its 404 is still checked and kept.
- iroh 1.6.0 and iroh-blobs 0.103.1: exactly what `sendme` v0.37.2 uses, so the two speak the same protocol.

## The owner's computer: the holder

`sendme` v0.37.2 is in `C:\thunderbird-cafe\tools\sendme` (on the PATH). Start it from `C:\thunderbird-cafe\tools` (it makes a temporary folder where it starts and removes it on Ctrl+C; never start it inside a git repo):

```
sendme send C:\thunderbird-cafe\video-tracks\videos\doodle-oop\media --ticket-type id
```

With `IROH_SECRET` set (a user environment variable, kept on the computer only) and `--ticket-type id`, the ticket is **the same every run** (the node's id and the folder's hash, nothing else), so the Fly secret is set once. Without `--ticket-type id` the ticket also carries the computer's current addresses, which change each run. It serves while its window is open; Ctrl+C stops it.

## Running it

```
fly apps create muxl-iroh-gateway
fly secrets set SENDME_TICKET=blob… --app muxl-iroh-gateway --stage
fly deploy --ha=false
```

Fly builds it from the `Dockerfile` (Rust is needed only there). Open https://muxl-iroh-gateway.fly.dev/ to wake it and see it paired.

## Tests

`cargo test`: the gateway against a real iroh-blobs node serving a small folder as `sendme` stores one (pairing by path, a piece fetched by hash then answered from memory, unknown CIDs and a mismatch, the holder closed and started again), a stand-in holder for the slow case, and the HTTP answers (headers, CORS, 404s, OPTIONS, the home page).
