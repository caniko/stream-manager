# Chat handoff

Operators must complete setup before live verification. See
[`docs/chat-capabilities.md`](chat-capabilities.md) for what each provider supports.

## Operator setup

1. Register one OAuth app per provider (Twitch, Google, Kick) with the
   loopback redirect `http://127.0.0.1:8912/callback` (or another loopback
   port). Start with Twitch `user:read:chat`, Google `youtube.readonly`
   and Kick `events:subscribe`; add `user:write:chat`, `youtube.force-ssl`,
   `chat:write` or moderation scopes as needed.
2. Set the public client IDs in Home Manager
   (`services.stream-manager.chat.{twitch,youtube,kick}ClientId`).
3. Point `services.stream-manager.tokenKeyPath` at an operator-only file
   with 32 random bytes (raw/hex/base64). No usable key means **locked**,
   not plaintext.
4. Provision the Kick token-exchange secret with agenix at `chat.kickClientSecretPath`.
5. Create the Rumble Live Stream API URL in account settings and point
   `chat.rumbleApiUrlPath` at the file containing it.
6. Kick relay (optional): put `kick-chat-relay` behind a TLS proxy, register
   its public URL and `chat.message.sent` in Kick's developer portal, and set
   `chat.kickRelayUrl` plus `chat.kickRelayBearerPath`. The `nix/kick-relay.nix`
   module is disabled by default; it doesn't open firewall ports or subscribe.

## Deployment posture (central service)

Agreed topology (not yet deployed): Nomad owns canonical state
(`stream-manager-server` + `nixosModules.stream-manager-server`), Murph/Atlas/Nomad
run clients, Can administers, and Dejana operates assigned channels. Still open
before any deployment: native client cutover, public HTTPS ingress, live
verification, paced acceptance, screenshots, and `.op` update (see
[`docs/deployment.md`](deployment.md) for rollout and rollback).

## Known limitations to verify live before claiming

No provider has live verification recorded.

- **Twitch:** Check sender/broadcaster resolution via `helix/users`,
  EventSub subscriptions, keepalive, reconnect migration without
  resubscribing, and Shared Chat.
- **YouTube:** Verify the collection endpoint (`.../liveChat/messages?part=snippet`),
  explicit broadcast selection by plan remote ID, and REST quota.
  gRPC `streamList` and bans are not wired.
- **Kick:** Cross-channel sends refuse until a channel directory lookup
  (needing `channel:read` plus target broadcaster ID resolution) is implemented.
  Planned ban/timeout and moderation-event subscriptions are not wired.
- **Rumble:** No verified send/moderation endpoint.

## Suggested next measurements

- Measure YouTube REST quota over a 1-hour live broadcast and relay
  latency/throughput in a busy Kick channel.
- Measure a paced 60-second UI workload. The unpaced 6,000-event probe
  measured neither rendering nor RSS.
- Review real-display Chat screenshots (only virtual-display launch has been
  exercised) and update the `.op` design.
- The detached window mirrors the same iced `application` view; per-window
  routing needs separate per-window view routing.
