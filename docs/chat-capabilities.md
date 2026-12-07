# Chat capabilities

Operator-only chat: no viewer relay, overlays or masking. No live verification
recorded. See [`docs/chat-handoff.md`](chat-handoff.md) for operator setup and
live checks, and [`docs/deployment.md`](deployment.md) for rollout and acceptance.

## Twitch

- **Receive.** EventSub at `wss://eventsub.wss.twitch.tv/ws` handles welcome
  (session ID), notification, keepalive, ping, reconnect, revocation and close.
  Subscribe via Helix on fresh sessions only, addressing conditions to the
  resolved broadcaster ID (never the auth user); 409 counts as success,
  401/403 stops the loop, and the source becomes Live only after Helix confirms.
  Requested reconnects resume at the given URL and migrate subscriptions
  server-side without resubscribing; dead connections start fresh. Missed
  keepalive deadlines (advertised keepalive plus 10 s) trigger reconnect; no
  replay is promised. Duplicate connects while receiving are refused so one
  source owns one loop and subscription set, deduping envelope IDs across
  `channel.chat.message`, `channel.chat.notification`,
  `channel.chat.message_delete` and `channel.chat.clear`.
  See <https://dev.twitch.tv/docs/eventsub/handling-websocket-events/>.
- **Send.** `POST https://api.twitch.tv/helix/chat/messages` with `Client-Id`
  and a user bearer, limited to 500 characters (enforced before POST). Replies
  use `reply_parent_message_id`; `data[].is_sent` and `drop_reason` give the
  verdict. Shared Chat badges keep `source_broadcaster_user_login`; sends target
  the resolved broadcaster, not the auth user.
  See <https://dev.twitch.tv/docs/chat/send-receive-messages/>.
- **Auth and moderation.** `user:read:chat` for receive, `user:write:chat`
  for send, `moderator:manage:chat_messages` for `DELETE …/moderation/chat`,
  and `moderator:manage:banned_users` for ban or timeout (`POST …/moderation/bans`).
  Twitch resolves Twitch user IDs only. See <https://dev.twitch.tv/docs/chat/authenticating/>.
- [Simulcasting policy](https://help.twitch.tv/s/article/simulcasting-guidelines)
  and [terms](https://legal.twitch.com/en/legal/terms-of-service/).

## YouTube

- **Receive.** Google documents gRPC `V3DataLiveChatMessageService.StreamList`
  at `youtube.googleapis.com:443` (`stream_list.proto`); the app uses REST
  `list` with continuation tokens, `pollingIntervalMillis` (at least 1 s),
  quota/rate-limit backoff, and one poll loop per broadcast (no broad searches
  or aggressive polling). See [gRPC](https://developers.google.com/youtube/v3/live/streaming-live-chat)
  and [REST](https://developers.google.com/youtube/v3/live/docs/liveChatMessages/list).
  `liveBroadcasts.list(mine=true, broadcastStatus=active)` currently attempts
  to resolve `liveChatId` (known compatibility issue: Google's API requires
  exactly one filter parameter rather than both together).
  An explicit plan broadcast ID wins; an absent selection errors instead of
  falling back, and a channel or video ID is never substituted. No active
  broadcast enters an explicit offline state instead of polling.
  A `401` stops polling as unauthorized (reconnect the account); other errors
  back off with a gap. Live starts after the first parsed page.
- **Send and moderate.** `POST .../youtube/v3/liveChat/messages?part=snippet`
  (not `/insert`; 200 characters, enforced before sending). Native replies are
  refused; choose the plain-message fallback explicitly. `liveChatMessages.delete`
  works; bans are planned and timeout is unsupported.
- **Events.** Paid/member events include `superChatEvent`, `superStickerEvent`,
  gifts and new sponsors. `messageDeletedEvent` tombstones; `chatEndedEvent`
  ends the source.
- **Auth.** Read / +send / +mod are UI choices, but Google uses readonly for
  read and `youtube.force-ssl` for both sending and moderation (there is no
  send-only OAuth grant: `+send` requests `youtube.force-ssl`, and both desktop
  and server derive moderation capability from that grant). Use one space-delimited
  `scope` parameter (RFC 6749). Verify identity with `channels.list(mine)`
  and record grants from `oauth2/v3/tokeninfo` (never assumed).

## Kick

- **Receive.** A public HTTPS proxy routes `chat.message.sent` to
  `kick-chat-relay`. The relay verifies the base64 signature over the raw body
  (`messageId.timestamp.rawBody`) using RSA PKCS#1 v1.5 + SHA-256 (never HMAC)
  against Kick's published public key (also fetchable from `/public/v1/public-key`).
  The authenticated stream carries reserialized JSON and the `Kick-Event-Type`
  header forwarded from the signature-checked request (the signature covers the
  ID, timestamp, and raw body, not `Kick-Event-Type`).
  Clients parse numeric IDs, `replies_to` and badges, dropping other channels on
  a shared stream with one visible gap rather than mislabeling. Without relay
  access the source shows `Relay required`, while everything else keeps working.
- **Relay limits.** 64 KiB body cap, 5-minute skew, channel allowlist,
  10k-id dedupe, 512-entry backlog. Ingress: `400` missing/malformed,
  `401` bad signature, `413` oversize, `429` guard, `202` ignored or
  accepted. The stream returns `401` for a bad bearer.
- **Send and moderate.** `POST /public/v1/chat` as `type: "user"` with
  integer `broadcaster_user_id` and optional native `reply_to_message_id`.
  Both limits apply: 500 characters and 2048 UTF-8 bytes. `data.is_sent`
  determines confirmation; `data.message_id` is optional. Only the operator's
  own channel is supported; cross-channel sends need a directory lookup.
  `DELETE /public/v1/chat/{message_id}` works. Ban/timeout/moderation events
  are planned, not wired.
- **Auth and subscriptions.** PKCE plus an operator-provisioned client secret
  (never embedded). `events:subscribe` for receive, `chat:write` for send,
  `moderation:chat_message:manage` for delete; `moderation:ban` is documented.
  Register subscriptions in Kick's portal or events-subscription endpoint;
  unprocessed endpoints auto-unsubscribe after about 1 day (re-subscribe).
- References: <https://docs.kick.com/llms.txt>, <https://docs.kick.com/apis/chat>,
  <https://docs.kick.com/events/event-types.md>, `events/introduction.md`
  and `events/webhook-security.md` in KickEngineering/KickDevDocs.

## Rumble (read-only)

- Poll the [Live Stream API](https://rumble.support/help/how-to-use-rumble-s-live-stream-api)
  every 15 s for `recent_messages` and `recent_rants`. Rumble provides no stable
  message IDs: occurrence-aware overlap reconciliation suffixes repeats by
  occurrence, counts them as ambiguous, and reports moving windows as possible
  loss (never claimed complete).
- A selected stream ID must exist. Without a selection, use the live stream
  or first entry. Central admission also binds the room to the permitted
  channel.
- Read the bearer API URL from an operator-managed file and parse it narrowly;
  don't persist it in the app DB or log it. Responses may contain a stream key.
- Send/moderation is unavailable; open native chat instead. Manual metadata
  completion doesn't authorize sending.

## Execution and storage guarantees

- **Admission and settlement.** One gate checks before dispatch; cancel/logout/
  disconnect/rebind/session-reset invalidate tickets. Cancel marks the gate
  only; the outcome resolves the intent, settling before retiring tickets.
  Mid-flight moves annotate as potentially-sent, never silently confirmed and
  never retried; post-dispatch cancel preserves confirmed verdicts with an
  advisory. See [README](../README.md#current-status) for metadata save and CTA
  preset rules.
- **Credentials and refresh.** AES-256-GCM takes 32 bytes, raw or decoded from
  validated hex/base64. A cross-process file lock guards read-modify-write
  (exclusive 0600 temp files; fsync failures surface). In-process refresh
  serializes per account using the onboarding key and client id/secret; rotated
  tokens persist and continue the send, while failed rotation writes surface as
  confirmed-with-note on desktop sends (never a silent retry). Logout forgets
  credentials and tries supported revocation with a usable token. Logout or
  reset blocks stale OAuth writes. OAuth error redaction exposes status and
  allowlisted codes only (never response bodies in errors or logs).
- **Runtime.** Session and room generations block stale connection results
  and control events (delete/clear/conn/gap). Restored sources bind to their
  database. Backoff and pacing sleeps are cancellable; relay stalls or lag
  produce a reconnect gap. The desktop 4,096-event bus evicts messages before
  controls and reports per-source drops as the only untagged overflow gaps.
  Central controls instead apply backpressure. Insertion-ordered dedupe/tombstone
  guards mark a source desynchronized when tombstones rotate out.

## Matrix legend (UI + `ChatCaps`)

- Documented: `Api`, `Manual`, or `Unsupported`.
- Implemented: whether this checkout wires it (`Planned` means documented `Api`
  without implementation yet).
- Authorized: runtime account scopes/session, separate from static `ChatCaps`.
- Verified: live provider confirmation; none recorded.
