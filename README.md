# muxl-iroh-gateway

A small server that fetches the pieces of a MUXL video over [iroh](https://www.iroh.computer/), by each piece's BLAKE3
hash, from whichever computer holds them, and hands them to a web page over HTTPS. It was written for a lab test in
[Raku](https://raku.lexicographer.space/), a browser for web tiles, and is written up on
[thunderbird.cafe](https://thunderbird.cafe/blog/). It's an experiment: one holder, pieces kept in memory only, and
answers only for Raku. Names like `claude/…` and codes like MX28 point to the author's own planning notes, which aren't
public.

The BLAKE3 round of Raku's mixed-sources lab (`claude/muxl-blake3-round-notes.md`, B1 to B6), after Round C
(`claude/muxl-mixed-sources-notes.md`, MX20 to MX28). A small Fly app that hands Raku the pieces of a MUXL video over
HTTPS, exactly as muxl-pieces-lab does, but **holds none of its own**: on the first ask for a piece it fetches it
**over iroh, by its BLAKE3 hash, from one holder** (`sendme` on the owner's computer), checks it against the sha-256
CID Raku asked for, keeps it in memory and hands it on. Raku checks every piece again before Clips sees it, so trust
doesn't move.

Lab only: turned on in Raku with `#lab-pieces=iroh` (`#lab-pieces=off` turns it off). It can be stopped or deleted after the test without touching anything live.

## What it's told (0.2.0)

- `RECORDS`: the video records to serve, as `at://` addresses (commas or spaces between them). Doodle-Oop for now:
  `at://did:plc:rqbqpaaluty5v47jwciowpik/cafe.thunderbird.video.track/3n3l4rodhakw5`.
- `HOLDER`: who holds the pieces: the ticket `sendme send` prints, or just its node id. Only the holder is taken from a
  ticket (its node id, and any addresses in it); the folder it names doesn't matter. With `IROH_SECRET` kept the
  same, the node id never changes, so this is set once.
- Optional: `ALLOW_ORIGINS` (comma-separated; Raku's two origins by default), `PLC_DIRECTORY` (https://plc.directory by
  default), `PORT` (8080).

`SENDME_TICKET` (Round C's setting) is no longer read.

## What it answers

- `GET /pieces/<sha-256 CID>`: the piece, as `application/octet-stream`, `Cache-Control: no-store`, `X-Content-Type-Options: nosniff`, CORS only for `https://raku.lexicographer.space` and `http://127.0.0.1:5180`. Anything it can't give: **404**, and Raku asks the PDS.
- `GET /`: what it is, each video it read (its record's version, how many pieces carry a BLAKE3 label), how many pieces
  are held in memory, and how it's connected to the holder (directly or through an iroh relay; whether it's answering).
- A log line per ask, for `fly logs`: the CID's last 8 characters, then `copy` (from memory), `fetched` (from the
  holder just now), `slow` (no piece within 1 s), `error`, `down` (the holder isn't answering: not asked),
  `not-held` (the holder answered but hasn't that piece), `mismatch` (the bytes for that BLAKE3 hash aren't the CID's),
  `unlabelled` (its `index.json` line has no `blake3`), `unknown` or `loading`; then the size, the time, the path
  `index.json` gives it and the asking origin. Also: `records` lines (each record read), `holder` lines (connections,
  directly or via a relay; not answering; the background checks; answering again) and `late` lines (a piece given up on
  at 1 s that arrived afterwards: checked and kept).

## How it works

- **The records (B5).** At start it reads each record from its author's PDS (the DID through plc.directory), fetches
  the `index.json` the record names (from the PDS), checks its sha-256 against the record's CID for it, and takes from
  `index.json`'s lines each piece's sha-256 CID and BLAKE3 hash (`"blake3"`, hex, B2; written by video-tracks'
  `make-media.mjs`, or added by its `label-blake3.mjs`). Only pieces the record lists are served. If a record can't be
  read, it tries again every 10 s.
- **By what it is, not where it is (B1, B6).** Each piece is asked for by its BLAKE3 hash. No collection, no paths:
  the holder can keep the files in any folder under any names (the renamed-folder test).
- **Memory only.** A 512 MB machine; Doodle-Oop is about 32 MB. A restart (`fly machine restart`) or Fly's idle stop
  empties it.
- **A holder that isn't answering (MX27, MX28).** No piece within about 1 s, or an error → a 404 at once (Raku asks the
  PDS), and from then on **every ask gets an instant 404** while a background check asks the holder for one small
  piece (an init, a few hundred bytes) every 10 s. Only when a check gets it, whole and matching, are pieces asked for
  again. So a holder going away costs one wait, not one every 10 s (Round C's skips). A connection attempt is cut off
  after 5 s and each check after 5 s; after a failure the next try uses a fresh iroh endpoint. A holder that answers
  but lacks one piece (`not-held`) isn't counted as down. A piece that arrives after its 404 is still checked and kept.
- iroh 1.6.0 and iroh-blobs 0.103.1: exactly what `sendme` v0.37.2 uses, so the two speak the same protocol. Records
  are read with the HTTP client, TLS and certificate roots iroh already brings (no other crates).

## The owner's computer: the holder

`sendme` v0.37.2 is in `C:\thunderbird-cafe\tools\sendme` (on the PATH). Start it from `C:\thunderbird-cafe\tools`
(it makes a temporary folder where it starts and removes it on Ctrl+C; never start it inside a git repo), on any
folder holding the pieces, for example the renamed copy for the BLAKE3 round's test:

```
sendme send C:\thunderbird-cafe\tools\doodle-oop-renamed --ticket-type id
```

With `IROH_SECRET` set (a user environment variable, kept on the computer only) the node id is the same every run.
It serves while its window is open; Ctrl+C stops it.

## Running it

```
fly secrets set HOLDER=blob… RECORDS=at://did:plc:rqbqpaaluty5v47jwciowpik/cafe.thunderbird.video.track/3n3l4rodhakw5 --app muxl-iroh-gateway --stage
fly secrets unset SENDME_TICKET --app muxl-iroh-gateway --stage
fly deploy --ha=false
```

Fly builds it from the `Dockerfile` (Rust is needed only there). Open https://muxl-iroh-gateway.fly.dev/ to wake it
and see the record read.

## Tests

`cargo test`: a stand-in PDS (the DID document, the record, `index.json`) and a real iroh-blobs node serving the pieces
under other names (every labelled piece fetched by hash, then from memory; unlabelled, unlisted, wrongly labelled and
missing pieces; an `index.json` that isn't the record's; the holder closed: one wait, then instant 404s through
several checks, then back after a check gets through), a stand-in holder for the slow case, `HOLDER` as a node id or
a ticket, and the HTTP answers (headers, CORS, 404s, OPTIONS, the home page).
