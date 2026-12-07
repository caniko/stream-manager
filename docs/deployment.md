# Deployment runbook: central service on Nomad, clients on Murph/Atlas/Nomad

Agreed topology (not yet deployed): Nomad owns provider connections, tokens,
shared chat state and action admission; Murph/Atlas/Nomad run clients. Can
administers; Dejana can read/send/moderate assigned channels but can't
administer accounts. Full original Chat scope ships before deployment; no
read-only pilot or local-subscription fallback when Nomad is down. See
[`docs/chat-capabilities.md`](chat-capabilities.md) and
[`docs/chat-handoff.md`](chat-handoff.md).

## What exists in this checkout

- `stream-manager-server` binary and library: v2 wire protocol under `/v1/`
  HTTP paths (idempotent commands, cursor-ordered events, snapshot+gap resync),
  channel-scoped bearer auth, shared chat coordinator/gate. The server encrypts
  tokens and verifies imports. Logout forgets credentials and attempts supported
  revocation with a usable token.
- `nixosModules.stream-manager-server`: disabled by default; DynamicUser,
  state directory, systemd credentials for every secret file, and an
  enabled-module evaluation check. No firewall changes or automatic subscriptions.
- `nixosModules.kick-chat-relay` with the same credential treatment.
- Home Manager exposes `chat.serverUrl` and `chat.serverTokenPath`. The app
  parses both settings, but Check server only calls unauthenticated `/health`.
- Per-system `packages.stream-manager-server` output (`.#stream-manager-server`).

## Server architecture and invariants

### Protocol and admission

- The server filters snapshots/events and authorizes
  connect/disconnect/cancel/send/moderation/reconcile. Mutations echo
  `expected_boot` and `expected_room` from the approved snapshot. Stale
  boot or room rejects before network I/O. Connect requires a same-provider
  account whose channel matches (Rumble excepted, no OAuth account); the server
  resolves rooms/broadcast IDs instead of trusting client fields. Import and
  refresh require the verified user ID to equal the account channel ID (a
  matching display name with a different ID rejects as foreign). Session
  capabilities derive from scopes.
- `plan_mutation` checks permission, capability, boot, room and session and
  creates the intent and ticket under one lock. The queued→dispatched→settled
  gate uses prepare→dispatch→fire→settle for send/delete/ban. Prepare deletes
  and resolve ban targets before dispatch; lookup failures reject. Cancel
  before dispatch prevents mutation (`Accepted` with no warning); after
  dispatch the cancel receipt still returns `Accepted` with a warning, while
  the original action keeps its eventual verdict (with a cancel/move warning
  on intents, events, and receipts).
  Intent events track delete/ban through settlement; aborts link to their rejection receipt.
- Operator and request ID plus a payload digest guard repeats (reusing a
  request ID with a different payload rejects). In-flight repeats report
  `Duplicate`; finished repeats (including unknown and reconciled) return the
  authoritative receipt without replay. Unknown stays unknown end to end
  (receipt, row, repeat) until reconciled. Mock HTTP tests count zero or one
  provider mutation across confirmed/unknown repeats and both cancel windows.

### Persistence and recovery

- A lifetime kernel `flock` on a persistent anchor (held from before migration
  to shutdown) prevents a second live owner; a crash releases the lock, not the
  anchor. `BEGIN IMMEDIATE` serializes racing claims for one ID so at most one
  executes. Reservation writes a durable `dispatched` row before the in-memory
  gate transitions: pre-dispatch queued cancellations never dispatch, and on
  restart unfinished `dispatched` rows recover to outcome-unknown (meaning
  possibly dispatched, not proof a request left the process).
- Forward-only v7 repair tombstones legacy ownerless rows; claims also refuse
  any ownerless row. V8 receipts carry provider/channel authorization context.
  `ReconcileUnknown` requires channel authorization and evidence, refuses
  decided outcomes, and never replays. The `reconcile` path commits a
  transactional unknown-to-terminal update before publishing, keeping concurrent
  and post-restart attestations consistent.
- SQLite stays authoritative after memory eviction, without tombstoning.
  Rotation preserves unknowns. Tombstones have no count cap; expired IDs
  reject. IDs must be UUIDs. Durability errors annotate returned and cached
  receipts. Admin commands manage accounts after transactional one-time
  seeding. The Nix module exposes `databasePath`; credential paths use the
  unit suffix.

### Lifecycle and workers

- Lock order: `acct-op → topo → key → state`. Account
  refresh/import/logout/upsert/remove serialize per account; connects serialize
  per source. Revalidate room, binding and session under the topology lock
  when installing and registering workers. Disconnect during lookup cannot
  resurrect loops/credentials. Identity changes, removals and logout
  invalidate sessions/eras; identity-changing upserts park bound sources.
- Source-ID replacement requires read rights on the old channel and advances
  the room. Rumble selectors cannot name another channel, and rooms derive from
  the permitted channel. Confirmations apply only to the admitted room.
- Future cursors resync with gap and snapshot. Controls (delete/clear/conn/gap)
  apply backpressure; ingest drops stale-room messages. Workers abort on
  replace/disconnect/logout and report unexpected exits as offline via
  `WorkerExited` (preserving terminal `Ended` states, verified by the
  panic/Ended supervision test).

## What is NOT done (do not deploy until closed)

1. **Native client cutover.** Replace standalone accounts, subscriptions and
   sends with server-backed views. Keep drafts local and show an explicit
   offline state. (Separately, remote API metadata publishing is still unwired;
   decide whether it ships with or after central Chat cutover.)
2. **Public HTTPS ingress.** LAN serves clients, not Kick webhooks. Resolve
   existing Fleetix/Caddy routing first; otherwise decide on direct Nomad
   ingress. No domain or listener is provisioned here.
3. **Live verification.** None recorded for the server path.
   Verify per provider where supported: receive, operator-authored send,
   moderation (excluding Rumble), revocation (excluding Kick), and Nomad
   sleep/resume behavior.
4. **Paced acceptance.** 100 events/s × 60 s with concurrent metadata
   editing, measured RSS/queues/latency, three clients sharing one
   session, screenshots and a `.op` update.

## Parent (canix) integration — proposal, not applied

Canix already pins this input. When ready, bump the pin to a reviewed
revision, never trunk:

```nix
# canix flake inputs
stream-manager.url = "github:caniko/stream-manager/<rev>";
```

Nomad (`root/hosts/nomad/...`, exact file per maintainer placement):

```nix
imports = [ inputs.stream-manager.nixosModules.stream-manager-server ];
services.stream-manager-server = {
  enable = true;
  instance = "nomad";
  listen = "127.0.0.1:8921";
  operators = [
    { id = "can"; role = "admin"; tokenSha256 = "<can-client-hash>"; channels = []; }
    { id = "dejana"; role = "operator"; tokenSha256 = "<dejana-client-hash>";
      channels = [ { provider = "twitch"; channel = "<channel>"; } ]; }
  ];
  accounts = [
    # { id = "twitch-main"; provider = "twitch"; channelId = "<numeric id>"; channelName = "<login>"; }
  ];
  clientIds = {
    # twitch = "<public client id>";
  };
  tokenKeyFile = config.age.secrets.stream-manager-token-key.path;
  kickClientSecretFile = config.age.secrets.stream-manager-kick-secret.path; # if Kick is used
  # kickRelayUrl / rumbleApiUrlFile / kickRelayBearerFile as needed
};
```

Clients (Home Manager per user/host):

```nix
services.stream-manager = {
  enable = true;
  chat.serverUrl = "https://<approved-private-proxy>";
  chat.serverTokenPath = "<client bearer file, e.g. agenix path>";
};
```

Nomad binds `127.0.0.1:8921` here (no built-in TLS). Point remote clients at an
HTTPS private proxy, or reserve plain HTTP for a local loopback tunnel endpoint;
never send bearer tokens over raw cross-host HTTP.

Secrets (agenix, per consumer): runtime token key (Nomad only),
Kick app secret (Nomad only), per-client bearer tokens (each client),
Rumble API URL + relay bearer (Nomad only). The server matches one hash per
operator entry, so independent client revocation requires a separate operator
entry and token per client (clients sharing an entry are revoked together). Run
`stream-manager-server --gen-token` for each entry; it prints the plaintext
token and its hash—store only hashes in Nix.

## Rollout order

1. Authorize the release revision; build and publish from Atlas via the
   approved cache workflow. Back up existing app databases.
2. Start the Nomad server without issuing Connect commands (the server module
   has no auto-connect option); verify health, auth rejection, permission
   denials, idempotent duplicates.
3. Install clients (Can on Atlas; Can/Dejana on Nomad; Dejana on Murph);
   verify Check server (`/health`) from each client, and after cutover verify
   authenticated snapshots and allowed/denied commands for each role.
4. Resolve public ingress; register Kick webhooks explicitly.
5. Import provider tokens (admin); connect one source at a time.
6. Live-verify receive → operator-authored send → moderation, one
   provider at a time, on controlled test messages.
7. Record the final capability matrix and runbook (rotation,
   revocation, Nomad sleep/outage, gap recovery).

## Rollback

Disable connections and outbound admission, then stop/unregister affected
ingress subscriptions. Restore prior package/config generations and restore
backups if the older binary can't read the schema. Never replay uncertain actions.
