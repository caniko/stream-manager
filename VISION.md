# stream-manager vision

`stream-manager` is a native Rust/iced desktop app for preparing a livestream
and managing its chat. The MVP drafts titles, descriptions, tags and funnels
per destination, saves them in SQLite, and records what the operator approved.
Publishing metadata through provider APIs is a goal, not a feature today.

## Problem

Streaming to Twitch, YouTube, Kick and Rumble means repeating edits across four
dashboards and watching four chats. A single review shows each platform's
overrides and binds every field to a provider capability. Per-destination
outcomes keep one platform's failure from invalidating the others. A merged chat
feed gives operators one place to read and reply to the right source.

## Principles

- **Capabilities are enforced per provider.** [`docs/chat-capabilities.md`](docs/chat-capabilities.md)
  separates documented, implemented, authorized and live-verified support.
  Sends require the right scopes; failures surface instead of retrying blindly.
  Retry failed actions only; reconcile ambiguous outcomes before retrying.
- **Keep secrets out of command-line arguments, logs and the app DB.** Stream
  keys stay with InstantClone and out of FFmpeg arguments. Store provider tokens
  with AES-256-GCM and an operator-provisioned runtime key; report locked rather
  than use plaintext.
- **Transport is not authorization.** The Destinations tab shows forwarding
  configuration separately from metadata credentials.
- **Operators opt in to infrastructure.** The Kick relay and central server
  do not auto-deploy, register anything by themselves, or open listeners or
  firewall ports by default.

## Scope

- **Desktop today.** Draft with reusable templates, funnels and
  provider-specific validation rendered from reviewed provider documentation.
  Apply records immutable review snapshots and History tracks outcomes,
  including manual Rumble completion.
- **Chat today.** Standalone desktop clients manage their own accounts,
  connections and sends. OAuth uses loopback redirects and supports scope
  upgrades. Chat shows source health and gates replies and moderation
  (delete, ban, timeout) by capability. The headless core and optional Kick
  relay support this work.
- **Still ahead.** Wire API-based metadata publishing into the Apply/publish
  flow. Cut desktop clients over to the optional central service for shared
  chat, account and action state.

## Non-goals

- The desktop metadata and Chat app leaves video alone. As the README notes,
  it does not replace OBS or own encoding, ingest or forwarding. InstantClone
  and Canix secret tooling handle ingest and stream keys; the separate
  `crates/offload` workflow uses SRT and FFmpeg for landscape and portrait.
- Chat is private to operators: no viewer-message relay, video overlays or
  coupling to live masking. Per-destination masking (ADR-001) is an accepted
  design that stays deferred until its acceptance gates pass; offload does not
  implement it.

## Direction

[`docs/chat-handoff.md`](docs/chat-handoff.md) lists the operator work that
blocks live verification: OAuth app registration, runtime key and Kick
secret provisioning, and Rumble API URL setup. The checked-in design scripts
cover `p1`–`p6`; the narrower p7/p8 Chat layouts are not checked in.

## Place in the fleet

Canix tracks the repo through Atlas's Simit updater. The repo ships
`nix/home-manager.nix` for the client and a `nixosModules` service for the
central server. [`docs/deployment.md`](docs/deployment.md) proposes Nomad as
the canonical chat-state owner, with clients on Murph, Atlas and Nomad. That
topology is not deployed and is separate from any offload service.
