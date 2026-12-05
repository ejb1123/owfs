# Design: TLS between nodes, encryption at rest, key management

Status: **implemented**: TLS between all nodes, encryption at rest per volume and per filesystem (`LEVEL_ENCRYPTION` 10, `LEVEL_FS_KEYS` 14), encrypted backups. File-log encryption (`LEVEL_FILE_CRYPT` 21) in progress.

## Goals and threat model

1. **In flight.** Anyone on the storage network can read and forge traffic
   today (a bearer token in clear). With TLS on, every TCP connection between
   owfs processes is TLS 1.3 with mutual authentication against a cluster CA:
   client↔meta HTTP, Raft between metadata servers, manager↔everyone, and the
   client↔chunk server data protocol (`OWD1`). The data-path part can be
   turned off on a trusted fabric. RDMA is not encrypted by the transport
   (see "RDMA").
2. **At rest.** A stolen or decommissioned drive, or a compromised chunk
   server, must not reveal volume data. Volumes can be encrypted with a
   per-volume key; data is encrypted **in the client before erasure coding**,
   so drives, chunk servers, the manager and the metadata service never see
   plaintext or a plaintext key. Keys are wrapped by a master key (KEK) held
   by a key provider (a key file or a HashiCorp Vault / OpenBao transit
   engine).

Not goals (documented limits): integrity against an attacker who can rewrite
ciphertext on a drive (XTS is not authenticated, as with dm-crypt and WEKA;
per-block CRC32C catches accidents, not forgeries); hiding metadata (names,
sizes, stripe maps, segment summaries' LBA lists stay plaintext in the
metadata service and segment summaries). Segment summaries' per-block
integrity tags are not CRCs of plaintext on encrypted volumes: they are
masked with `VolumeCipher::tag_mask` (on-disk-formats.md), so they don't
let anyone confirm a guess of a block's contents.

## Part 1: TLS

### Crate `owfs-tls` (new, security)

One place for configuration, certificates, reload, the handshake and kernel
TLS. Used by `owfs-auth` (HTTP), `owfs-wire` (data path) and the daemons.

- rustls 0.23 (ring provider), **TLS 1.3 only**, suites AES-128-GCM,
  AES-256-GCM, ChaCha20-Poly1305 (AES-GCM first: VAES/AES-NI on the servers).
- **mTLS always**: servers require a client certificate chaining to the
  cluster CA; clients verify the server chain and, by default, that the
  server's certificate names the host they dialed (SAN DNS or IP).
- **Kernel TLS (kTLS) on every server-side accept and on data-path
  connects.** The handshake runs in rustls, fed one TLS record at a time
  from the socket so no byte past the handshake is consumed; then the
  traffic secrets and sequence numbers go to the socket (`TCP_ULP "tls"`,
  `TLS_TX`/`TLS_RX`), and the caller gets back an ordinary `TcpStream`.
  Session tickets are off (a post-handshake record would reach the kTLS
  reader as a control record). Why kTLS:
  - `owfs-wire`'s `FrameSink` writes with non-blocking `try_write_vectored`
    on the TCP half from whichever task has frames; a userspace TLS stream
    can't do that without a rewrite of the hot path. With kTLS the wire code
    is unchanged after connect/accept.
  - One fewer copy and no extra task per connection; the crypto runs in the
    kernel's AES-GCM (VAES), and NICs with TLS offload (ConnectX-6 Dx and
    later) take it over with no code change.
  - Requires Linux with the `tls` module (packaging adds
    `/etc/modules-load.d/owfs.conf`); a clear error otherwise.
- HTTP **clients** (`reqwest`) use userspace rustls (control plane).
- **Reload for rotation.** Certificate, key and CA bundle are re-read when
  their files change (mtime checked at most once a second, on handshakes).
  New connections use the new material; nothing restarts.

### Configuration (env, like `OWFS_TOKEN`; also read from `/etc/owfs/owfs.env`)

| variable | default | meaning |
|---|---|---|
| `OWFS_TLS` | `off` | `off`, `on` (servers accept TLS only; clients use TLS), `mixed` (servers accept both; clients use TLS: rolling enablement) |
| `OWFS_TLS_DIR` | `/etc/owfs/tls` | holds `ca.crt` (trust bundle, may hold several CAs), `node.crt` (leaf, optionally + chain), `node.key` |
| `OWFS_TLS_CA` / `_CERT` / `_KEY` | in `OWFS_TLS_DIR` | individual overrides |
| `OWFS_TLS_DATA` | `on` | data path (`OWD1`) over kTLS. `off`: clients connect in plaintext and servers accept plaintext data connections (trusted storage fabric); HTTP stays TLS |
| `OWFS_TLS_VERIFY_NAME` | `on` | `off`: accept any server certificate from the cluster CA, whatever host was dialed |
| `OWFS_TLS_RDMA` | `deny` | with data TLS on, RDMA (unencrypted) is used only if `allow` |

URL schemes are cosmetic: with TLS on, `http://` URLs (configured or stored
in metadata) are dialed as `https://`, and the reverse with TLS off
(`owfs_auth::url()` at the few places URLs enter). The token stays: mTLS
says "a cluster member", the token is the existing shared authorization.

### Where TLS plugs in

| path | change | owner |
|---|---|---|
| HTTP clients | `owfs_auth::http_builder()` adds the rustls client config (cluster CA, client cert). Every client already goes through it | security |
| meta HTTP + Raft server | `axum::serve(owfs_auth::listener(tcp), ...)`: an axum `Listener` that sniffs TLS vs plaintext and handshakes off the accept loop | security (main.rs, 1 line) |
| chunk server port (OWD1 + HTTP) | the per-connection task: first byte `0x16` → TLS accept; ALPN `owd1` → `serve_conn_advertising`, else hyper, both on the kTLS `TcpStream`. Plaintext when TLS is required → refused (`OWD1`: status 6; HTTP: `426`) | **HOOK(perf)** ~15 lines in `serve_with_rdma` |
| data client | `Conn::connect`: after `TcpStream::connect`, `owfs_tls::connect_data(stream, host)` (no-op when data TLS is off). OWD1's own handshake (token, versions) then runs inside TLS, unchanged | **HOOK(perf)** 2 lines |
| data client key limits | AES-GCM must not encrypt more than 2^24.5 records per key; kTLS can't rekey through rustls. `Conn` counts records both ways (≥ 1 per frame + bytes/16 KiB) and the pool replaces a connection past 2^23 records or 1 h of age (also picks up rotated certs); the old one drains in-flight requests | **HOOK(perf)** in `WireClient` pool |
| manager, owfsctl, nbd/ublk/fuse | none beyond the shared builder and URL helper | — |

The wire protocol version and frames don't change: TLS is below `OWD1`, and
a client talks TLS only when its own config says so, so mixed-config errors
are clear ("TLS required by server" / handshake failure), never misparsed.

### Certificates: `owfsctl tls`

- `owfsctl tls init-ca --dir D [--days 3650]`: ECDSA P-256 CA, `ca.key` 0600.
- `owfsctl tls issue --ca D --out O --name N [--san host|ip]... [--days 397]`:
  a node certificate (serverAuth + clientAuth; every owfs process is both),
  writes `node.crt`, `node.key` (0600) and `ca.crt`.
- `owfsctl tls show [--dir D]`: subject, SANs, expiry, chain check.
- `owfsctl tls trust --dir D --add new-ca.crt` / `--remove <fingerprint>`.
- Daemons warn in the log when their certificate expires within 30 days.

**Rotation.** Leaf: issue a new cert, replace the files: picked up on the
next handshake. CA: `trust --add` the new CA everywhere, reissue leaves from
the new CA, then `trust --remove` the old one. Data connections live at most
1 h, so every connection has been re-authenticated after that.

### Enabling on a running cluster

1. Issue certificates, copy them out, `OWFS_TLS=mixed` everywhere, rolling
   restart (servers now take both; clients now speak TLS).
2. `OWFS_TLS=on`, rolling restart (plaintext refused).

### Performance check (data path)

Measured with `wirebench` (TLS off/on, 4 KiB and 1 MiB, CPU per GB) and
the volume benchmark; results in `docs/benchmarks.md`. The default of
`OWFS_TLS_DATA` follows the numbers: on unless the cost is large, in which
case the default stays on and the docs say when `off` is reasonable.

Measured 2026-12-04 (loopback, EPYC 73F3): the cost is large for big I/O.
1 MiB GET drops 4.94 → 2.27 GiB/s, PUT 2.38 → 1.72 GiB/s, 4 KiB reads lose
11%, and each end pays about 0.6–1.0 extra CPU-s per GiB. **Default: `on`.**
`off` is reasonable when the storage network is a dedicated, trusted fabric
(the same assumption as `OWFS_TLS_RDMA=allow`). The control plane (metadata,
manager, Raft) stays TLS either way, so certificates and tokens are never in
the clear. To keep data confidential without data TLS, use encrypted
volumes: XTS costs 0.29 CPU-s per GiB on the client only. What that leaves
visible on the wire: chunk ids, sizes and timing. It also gives no transport
integrity for plaintext volumes, although chunk CRCs and (with reduce)
integrity tags still catch corruption.

### RDMA

RoCE carries `OWD1` payloads as RDMA READ/WRITE straight from registered
memory; TLS can't sit in that path and NIC IPsec offload is out of scope.
Position: with data TLS on, clients don't use RDMA unless
`OWFS_TLS_RDMA=allow` (a statement that the fabric is trusted). Encrypted
volumes (part 2) put only ciphertext on the RDMA wire either way, so
"encrypted volumes + RDMA" protects data contents; chunk ids and the RDMA
token hash remain visible.

## Part 2: encryption at rest

### Crate `owfs-crypt` (new, security)

- **Data cipher: XTS-AES-256** per 4 KiB block (length-preserving, so
  slots, shards, GET_RANGE and CRCs are untouched). Stripes and segment slots
  are always whole 4 KiB blocks (stripes are zero-padded before EC).
- **Tweak = physical identity of the block**, 128 bits:
  `trunc104(SHA-256("owfs-xts-v1" | owner ino | stripe | version)) || block u24`
  where `(owner ino, stripe, version)` is the chunk family (`ChunkId`
  without the shard index) and `block` is the 4 KiB block's index within the
  stripe's data (stripes: `offset / 4096`; segments: data slot number).
  Consequences:
  - Repair, rebalance, scrub and the manager move and check **ciphertext
    only**; ChunkIds don't change, so neither does the tweak. The manager
    never needs a key.
  - Snapshots and clones read the owner's chunks with the owner's key: a
    clone (stripe or segment) inherits its origin's key set.
  - Every write lands in a new version / segment slot, so rewriting a block
    with the same data gives different ciphertext (no equality leak over
    time).
  - The segment cleaner, which runs in the lease holder's session (it has
    the key), decrypts what it moves and re-encrypts it in the new segment.
    Compression and dedup (reduce) work on plaintext; encryption is the last
    step before EC, decryption the first after a slot's CRC checks.
- **WAL records**: AES-256-GCM per record (key derived with HKDF from the
  volume key, random 96-bit nonce): an `OWWL` incompat flag `ENCRYPTED`
  (old binaries refuse with `TooNew`, as designed), then
  `nonce[12] | ciphertext | tag[16]` in place of the plaintext body.

### Keys

- **Volume key (DEK)**: 64 random bytes (XTS-AES-256's two keys) per key
  generation, created by the client (`owfsctl volume create --encrypt`),
  wrapped by the KEK, stored wrapped in metadata. Plaintext keys exist only
  in the memory of processes that open the volume (nbd/ublk/fuse/owfsctl).
- **Key providers** (`OWFS_KMS`):
  - `file:/etc/owfs/kek`: a directory of 32-byte key files `<id>.key`; the
    `current` file names the one to wrap with. Wrap = AES-256-GCM with the
    volume ino as associated data. Rotation = add a file, point `current`.
  - `vault:https://vault:8200/<transit mount>/<key name>` (Vault or OpenBao
    transit engine; token from `VAULT_TOKEN` / `OWFS_VAULT_TOKEN_FILE`,
    namespace `VAULT_NAMESPACE`, CA `VAULT_CACERT`): `encrypt`, `decrypt`,
    `rewrap` with `context` = volume ino. The KEK never leaves Vault.
  - KMIP: a later provider behind the same trait (not in round 1).
- **Metadata** (additive field, gated by `LEVEL_ENCRYPTION`):
  `Inode.crypt: Option<VolCrypt { fmt: u32 (1), cipher: "aes-256-xts",
  keys: [{ gen: u8, provider: String, kek: String, wrapped: bytes,
  retired: bool }] }>`. New ops: `SetVolumeKeys { ino, expect_gens, keys }`
  (conditional replace: add a generation, rewrap, retire). Clones copy the
  origin's `crypt`.
- **Which key generation encrypted a block**:
  - stripes: the low byte of the stripe version (`version = random & !0xff
    | gen`, gen 1..=255; never 0 so never a hole) — **HOOK(stripes)**
    in `new_version` callers for encrypted inodes.
  - segments: per epoch, `SegLog.epoch_keys: [(epoch, gen)]`, recorded by
    `EpochStart` (additive field `key_gen`, set by the writer) —
    **HOOK(metashard/cleaner)**.
  - Metadata rejects (`EKEYREVOKED`) a commit or epoch start that names a
    retired generation, so a stale writer can't write data under a key that
    is about to be dropped.

### Rotation

- **KEK rotation** (the usual compliance requirement): `owfsctl volume
  rekey --kek` rewraps every generation of every encrypted volume (Vault:
  server-side `rewrap`), one conditional `SetVolumeKeys` each. Online, no
  data moves.
- **Volume key rotation**: `owfsctl volume rekey <vol>` adds a generation;
  writers pick it up at their next refresh (at most 60 s) and use it for
  all new data. Old data is re-encrypted as it is rewritten: segment volumes
  through the cleaner (`rekey` asks the cleaner to treat epochs with older
  generations as dirty), stripe volumes by a background pass in the session
  that rewrites stripes whose version carries an older generation.
  `rekey --retire <gen>` succeeds only once nothing references it.

### Compatibility (format-versioned)

- Encryption needs `LEVEL_ENCRYPTION` (placeholder, LEVELS.md). Once the
  cluster is at that level, the metadata service refuses requests from
  clients that don't send `X-Owfs-Features: crypt1` (all clients built with
  this change send it through `owfs_auth::http_builder()`), with `412
  EUPGRADE`: an old client can never read ciphertext as data.
- `VolCrypt.fmt` names the cipher and tweak scheme; a client refuses a
  volume whose `fmt` it doesn't know.
- WAL: incompat flag, as above. Chunk store, segment summary and checkpoint
  formats: unchanged.
- Backups (snapshot-to-object): an encrypted volume's push is sealed
  (keyed chunk ids, AES-256-GCM bodies, wrapped keys in the manifest);
  design-tiering.md "Encrypted volumes". Restoring needs the same key
  provider. Tiering's mover copies stored ciphertext as is.

### Hook points in the data path (to agree on the board)

| where | what | owner |
|---|---|---|
| `owfs-client::Client` | `set_cipher(ino, Arc<VolumeCipher>)`; `write_stripe_once`: encrypt the padded stripe buffer before `encode_stripe`; `read_stripe` / range reads: decrypt after decode / CRC check, before truncation; holes (version 0) skip decryption | **stripes** |
| `cache.rs` WAL append / replay | encrypt record body / decrypt on replay | **stripes** |
| `seglog.rs` segment build | encrypt every data slot (plain or reduce's PACKED slots) as the last step before EC; tweak block = slot number | **reduce**, **cleaner** |
| `seglog.rs` read | decrypt slot blocks after their CRC checks, before unpacking/decompressing | **readpath** |
| `seglog.rs` cleaner | decrypt → re-encrypt with the newest gen when moving; force-clean epochs of old gens on rekey | **cleaner** |
| `owfs-meta` | `Inode.crypt`, `SegLog.epoch_keys`, `SetVolumeKeys` (per-inode class), `EpochStart.key_gen`, feature-header check | **metashard** (security writes it) |

`owfs-crypt` gives them one call each: `VolumeCipher::encrypt_blocks(
chunk_family, first_block, &mut [u8])` / `decrypt_blocks(...)`, in place,
any multiple of 4 KiB.

## Order of work

1. `owfs-tls`, HTTP TLS (meta, Raft, manager, chunk server admin), `owfsctl
   tls`, reload, tests. Then data-path kTLS behind the agreed hooks, record
   limits, benchmark.
2. `owfs-crypt` (cipher, providers, Vault test double), metadata ops +
   level, owfsctl, then the data-path hooks with their owners, rotation.
