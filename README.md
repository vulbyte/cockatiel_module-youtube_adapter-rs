# YouTube Adapter

Bridges a YouTube live stream's chat into Cockatiel and sends messages back.

## Credentials

- **YouTube Data API v3 key(s)** — required for **both** stream discovery **and**
  reading live chat. Configure them in `module_specific.api_keys` (a list; the
  adapter rotates across them).
- **Google OAuth** (`google_oauth_client_id`, `google_oauth_client_secret`,
  `refresh_token`) — required for **sending** messages and moderation actions.
  An empty OAuth config disables sending only; reading still works with a key.

## Quota — why you may want several keys

YouTube grants each **Google Cloud project** roughly **10,000 quota units per
day**, and **every API key in the same project shares that single pool**. Rotating
keys that live in one project does **not** increase your daily budget — when that
project's quota drains, all of the keys fail together until the daily reset
(midnight Pacific).

To get more read quota, create **each key in its own Google Cloud project**
(`N` projects ≈ `N × 10,000`/day) and list all of them in
`module_specific.api_keys`. The adapter rotates across the ring and backs off
when every key is exhausted, then resumes automatically after the reset.

## Go-live reprompt

The adapter polls the engine's `stream_live` query every
`stream_live_poll_secs` (default 5). A rising edge of `manual_override: true`
(operator pressed "go live") aborts active chat monitoring and re-opens the
stream selection prompt, even if the adapter was scanning quietly or only one
stream exists. Only the explicit manual override triggers this — plain
adapter-reported liveness does not.

## Stream boundaries

When a monitored stream goes live the adapter logs
`[stream-start] youtube: video '<id>' went live at <actualStartTime> — title: "..."`;
when chat closes or the stream ends/concludes it logs
`[stream-end] youtube: video '<id>' went offline at <now>`. These mirror the
Twitch/Kick/Picarto boundary logs consumed by the clip module.

## Notes

- On engine protocol `Shutdown`, the adapter drains queued outbound platform messages FIFO (bounded timeout/ack) before exiting.
- Reading chat uses only the Data API key; it does not use OAuth.
- **Keyless / InnerTube reading is intentionally not used.** It is not part of
  YouTube's public API and is out of scope for this adapter; a valid Data API key
  is required for chat monitoring. (If you want a keyless path, it is open source
  — build your own.)

## Native live-chat polls

When the engine's events module creates a poll targeting YouTube, the adapter
creates a YouTube native live-chat poll message via the OAuth-enabled Data API
(`liveChat/messages`, `youtube.force-ssl` scope). It polls the engine's
`platform_poll_control` query every `poll_control_poll_secs` (default 2) and
reports via `platform_poll_report`.

- Requires an active live chat (an OAuth refresh token and `adapter:poll`).
- Limits: question ≤100 chars, 2–4 options each ≤35 chars (longer text is
  truncated with `...`; extra options beyond 4 are dropped). `multiple` and
  `duration_secs` are not supported by YouTube polls; the adapter always
  creates a single-choice poll and reports `multiple: false`.
- Tallies/status are read from the existing `liveChatMessages.list` loop
  (`pollEvent` items with `snippet.pollDetails`), and reported while active on
  `poll_status_interval_secs` (default 5).
- `end` transitions the poll to `closed`; `delete` does the same (YouTube has no
  poll delete) and reports `deleted`.

Configuration keys (`module_specific`):

| Key | Default | Purpose |
| --- | --- | --- |
| `poll_control_poll_secs` | `2` | How often to poll `platform_poll_control`. |
| `poll_status_interval_secs` | `5` | How often to re-report known active poll counts. |

## Moderation

Chat commands `!ban`, `!timeout`, `!kick`, `!unban`, `!untimeout` are handled
natively via `liveChatBans` when possible. `!kick` deletes tracked recent
messages from the user (YouTube has no kick endpoint). Temporary bans cannot be
removed through the API, and unban requires a ban id stored from the current
session. Every `!unban` request is appended to `youtube_unban_requests.txt`
(override with `YOUTUBE_UNBAN_REQUESTS_PATH`) as a readable line with UTC time,
handle, channel id and reason, so a moderator can complete it manually later.
