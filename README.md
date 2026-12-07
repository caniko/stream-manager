# stream-manager

Native Rust/iced app for drafting livestream metadata. The Metadata/UI MVP
records approvals but doesn't publish through provider APIs. Masking is deferred:
[`docs/adr-live-masking.md`](docs/adr-live-masking.md) (ADR-001).

Not an OBS replacement. InstantClone keeps ingest/forwarding and stream keys;
Canix/Home Manager/agenix keep installation and credential provisioning.

UI design source: `design/stream-manager.op` (OpenPencil) plus
replayable `design/p*.js` scripts (p6 = Chat).

Private Chat merges selected feeds with per-source replies, health and
moderation. No viewer relay, video overlay or masking coupling.
See [`docs/chat-capabilities.md`](docs/chat-capabilities.md) for provider limits
and [`docs/chat-handoff.md`](docs/chat-handoff.md) for live setup.

## Launch

```sh
nix run .#stream-manager
STREAM_MANAGER_DEMO=1 nix run .#stream-manager  # labelled offline demo
```

Dev shell / checks:

```sh
nix develop
cargo test --workspace --locked
cargo clippy --workspace --all-targets -- --deny warnings
cargo fmt --all -- --check
nix flake check --no-update-lock-file
```

CI runs Cargo tests and Clippy with `--all-features`.

## Account onboarding (operator, no production action here)

1. Provision ingest (`canix secret instantclone …`). Destinations shows
   transport and metadata authorization separately.
2. Register Twitch, Google and Kick OAuth apps with a loopback redirect
   (default `http://127.0.0.1:8912/callback`). Set `services.stream-manager.chat.*ClientId`.
3. Set `services.stream-manager.tokenKeyPath` to a 32-byte key file.
   Without it, the store stays locked, not plaintext. Provision Kick's app secret via agenix
   (`chat.kickClientSecretPath`).
4. Connect each account in the Chat tab (separate from metadata publishing; start
   read-only and add send scope only if needed). Rumble needs only its API-URL
   file (`chat.rumbleApiUrlPath`). Kick receive needs `chat.kickRelayUrl` and
   `chat.kickRelayBearerPath`; without relay access it shows Relay required.
5. Review → apply per destination: Apply currently records the approved review,
   queues manual Rumble work, and blocks API destinations until provider metadata
   APIs are wired. For Rumble, copy rendered text from History, apply it in the
   Rumble dashboard, paste the public URL back, and record completion. Retry
   failed actions only; reconcile ambiguity first.

Kick relay (opt-in, never auto-deployed):

```sh
kick-chat-relay --listen 127.0.0.1:8913 --public-key PATH --bearer PATH --channels PATH
```

Put it behind a TLS proxy, register the public URL in Kick's developer
portal and set `chat.kickRelayUrl` to the proxy.
`nixosModules.kick-chat-relay` is disabled by default.

## Current status

- **Metadata.** SQLite saves plans and destinations together and rejects stale
  revisions without losing edits. Saves are single-writer: a save in flight
  queues one follow-up to converge on the persisted revision, creates wait, and
  errors never auto-retry. Epoch tags discard stale loads and errors after demo
  switches/navigation. Apply rechecks the persisted plan revision and builds
  immutable review snapshots through one central gate, binding approvals to edit
  generation and database epoch. CTA presets require a fresh, error-free review.
- **Chat** (`crates/chat` + `src/ui/chat.rs`). The coordinator caps the buffer
  at 5,000 timeline entries or 8 MiB of accounted timeline data by default
  (overridable in desktop configuration), including controls. It dedupes by
  provider/room/id and tracks tombstones, gaps,
  per-source drafts, reply targets and broadcaster-authored multi-target
  messages with preview. The cancel/logout/disconnect/rebind/session-reset paths
  invalidate tickets. The gate rechecks before dispatch and annotates mid-flight
  outcomes. OAuth uses PKCE, state checks and loopback; AES-256-GCM protects
  stored tokens. Scopes gate send/delete/ban-timeout. The demo is deterministic.
- **Providers.** Twitch uses Helix-managed EventSub and provider send verdicts.
  YouTube resolves the selected live chat and handles paid/member/deleted/ended
  events. Kick filters relay envelopes by channel and supports typed send/delete.
  Rumble polls read-only; no send/moderation. No credentials were collected and
  no live provider calls have been verified.
- **Central service** (`crates/server`, `nixosModules.stream-manager-server`).
  Disabled by default, it reuses the coordinator/gate/adapters with configured
  per-operator roles. V2 uses SHA-256 payload digests for idempotency.
  SQLite stores accounts and receipts; the server supervises the source/account
  lifecycle. Logout forgets credentials and attempts revocation only for
  supported providers with usable tokens, excluding Kick. Clients remain
  standalone; see [`docs/deployment.md`](docs/deployment.md) for rollout gates.
- **Offload.** The separate `crates/offload` crate and packaged OBS dock handle
  an SRT-to-FFmpeg landscape/portrait workflow. This is independent of Chat and
  does not implement ADR-001.

Workspace tests use mock HTTP to cover confirmed/unknown repeats and request
counts, stale-room/boot rejection, both cancel windows,
unbound/foreign/mismatched account rejection, account upsert/dup, durable
recovery, and worker exit handling that preserves `Ended`. Flake checks include
the enabled server-module evaluation, and CI is configured to run formatting,
Nix checks, workspace tests, and Clippy at `-D warnings`.

The 6,000-event probe was an unpaced coordinator loop without rendering or RSS
measurement. A paced 60-second UI workload is still open. Also pending: live
provider checks, YouTube gRPC streamList and bans, Kick cross-channel sends and
ban/timeout, real-display screenshots, the Chat `.op` update, and live masking
(ADR acceptance gates unmet).
