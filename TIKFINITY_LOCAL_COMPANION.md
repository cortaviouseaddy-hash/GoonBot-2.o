# GFerryGoon automatic TikTok LIVE announcement (local companion)

**Status: offline-tested, not activated.** No actual start frame has yet been observed. Do not enter a guessed event name or run with --send before verification. The existing Render bot cannot access ws://localhost:21213/ on Goons-PC; localhost on Render refers to the Render container. This companion makes the local connection on the streaming PC and sends only to a Discord channel-scoped incoming webhook. It opens no server or public port and requires no bot token or recurring paid product.

Official references:
- TikFinity local Event API: https://tikfinity.zerody.one/?aff=wgm (the desktop app must run on the same computer, free account, local WebSocket, JSON event/data envelope). The documentation lists viewer events, not a confirmed live-start frame name, room ID path or creator identity path.
- Discord Execute Webhook: https://docs.discord.com/developers/resources/webhook (wait=true confirmation and allowed_mentions).
- Discord rate limits: https://docs.discord.com/developers/topics/rate-limits .

## 1. Observe one real stream (no Discord pings)

On Goons-PC use Node.js 22 or newer (v22.19.0 was verified on this PC). Download `tikfinity_local_companion.mjs` and `test_tikfinity_local_companion.mjs` from the feature branch. No Python, package installation, or third-party dependency needed. In PowerShell in that folder:

    node tikfinity_local_companion.mjs

The config frame only describes configured TikFinity actions; it is not proof of live. The local WebSocket was verified reachable from Goons-PC while offline.

Leave TikFinity's Windows desktop app running, configured to your own GFerryGoon profile. Start the companion before going live; once actually live, connect TikFinity to GFerryGoon normally, then end the stream. Keep a record of the real event names and relevant field paths printed by the companion (no chat messages, viewer data, tokens, or raw room identifiers are logged). Do not use TikFinity's gift/follow simulator as evidence. Reconnect during the same actual stream to confirm the room identifier is stable. Check a second genuine LIVE if needed to confirm its room ID changes.

Confirm three things from the observed actual start event: its event value, a stable unique TikTok LIVE room ID, and a host/creator account handle field (not a viewer's username) matching GFerryGoon. If no such event/fields are exposed, leave notifications disabled. A later room-activity frame could indicate that a stream is active, but is not an immediate start signal; TikFinity's simulator and viewer events are insufficient proof of which stream started, and they are not accepted as start events. OBS streaming-state change is not automatically TikTok LIVE (only useful if the specific OBS output is independently verified to be your TikTok output). There is no invented or assumed fallback.

## 2. Prepare a scoped Discord webhook, then verify only (no test ping)

Only after explicit authorization from the owner, create a new incoming webhook that is restricted to the intended Real G INC. Discord **#general** channel, not a server-wide bot token. In Discord: Server Settings → Integrations → Webhooks, set the webhook channel to #general and use a recognizable name such as GoonBot LIVE. Copy the correct channel's ID (enable Discord Developer Mode, then right-click the intended channel → Copy Channel ID). Get the webhook URL privately; it is a secret which lets its holder post messages to that channel. Do not paste it into ChatGPT, logs, GitHub, or a command stored in shell history. Never use another channel or existing webhook without verifying it. The companion does a read-only authenticated webhook metadata check (GET) for exact matching channel ID before it can post. The owner must ensure the webhook can mention everyone in the designated channel. Actual @everyone only occurs after verified real LIVE start; do not send a test ping.

Set these local environment variables only **after a real capture verified the corresponding names/paths**. The examples are placeholders, not verified TikFinity field names! Use a secured credential store / environment variables for persistent launch rather than storing any secrets in repo files.

    $env:TIKFINITY_VERIFIED_LIVE_START_EVENTS = '<observed real start event>'
    $env:TIKFINITY_ROOM_ID_PATH = '<observed room id path>'
    $env:TIKFINITY_CREATOR_PATH = '<observed room owner username path>'
    $env:DISCORD_GENERAL_CHANNEL_ID = '<copied exact general channel id>'

Read the webhook URL without displaying it (temporary session environment only):

    $secret = Read-Host 'Discord webhook URL' -AsSecureString
    $ptr = [Runtime.InteropServices.Marshal]::SecureStringToBSTR($secret)
    try { $env:DISCORD_LIVE_WEBHOOK_URL = [Runtime.InteropServices.Marshal]::PtrToStringBSTR($ptr) }
    finally { [Runtime.InteropServices.Marshal]::ZeroFreeBSTR($ptr) }

First run **without** --send again and observe the next actual stream; one "DRY RUN ... would send" message should appear once per genuine GFerryGoon room ID, while no ping is sent.

## 3. Activate

Once the observed LIVE start signal and channel are verified, stop the dry-run process and run:

    node tikfinity_local_companion.mjs --send

Run this companion before streaming. Keep it running in the Windows user session or configure a user-authorized Windows startup/scheduled task under that same account, with the secret supplied privately to that process. No configuration or scheduled task has been created by this patch. You can stop it with Ctrl+C. The existing cloud PR96 monitor should remain with **no start events configured** (remove TIKFINITY_LIVE_START_EVENTS only after verifying the existing production setting and receiving approval); don't configure both notification sources together. The cloud monitor can be disabled later if desired to eliminate refused-connection logs.

The real notification will be:

    @everyone Hey y'all, I'm live! Come join the stream!

    TikTok: https://www.tiktok.com/@GFerryGoon
    Twitch: https://www.twitch.tv/gferrygoon

This announces TikTok LIVE; it does not independently assert Twitch is live. Both links are clickable. Only the everyone mention is allowed; link previews are suppressed. Discord confirmation is required and the script reports if the everyone mention is unverified.

## Safety/reliability

- Only actual configured LIVE-start event + exact creator + valid TikTok room ID qualifies. Socket status, viewer activity, unrelated accounts and malformed records never qualify. Configuration defaults to observation-only. --send is explicit, and rejects no-start/room/owner configuration.
- Local state is in LOCALAPPDATA\GoonBotLive\announced_rooms.json (or TIKFINITY_LOCAL_STATE_PATH). It remembers all announced/reserved room IDs across reconnects, ends and process restarts. The Node version uses an exclusive lock file to prevent concurrent sending instances using the same state file. If Node is forcibly killed or the PC crashes, the lock remains; do not remove it until confirming the original companion process is stopped. This is a fail-closed safeguard. A new distinct actual TikTok room ID is the only fresh stream. Do not delete the state file during a stream.
- The room is reserved on disk before posting, preventing duplicate @everyone if Discord accepted the message but its response was lost. A definite 429 can be retried with Discord's retry_after delay (bounded); ambiguous timeout/5xx or other failures fail closed for that room. Check the Discord channel manually before any repeat. This chooses avoiding spam over falsely claiming exactly-once delivery during network failure.
- The script makes no raw TikTok viewer data logs, includes no webhook credentials, rejects redirects/untrusted webhook domains and uses TLS for outbound Discord.
- Reconnect uses backoff; stops on corrupted/unwritable state rather than risking accidental duplicate announcements. One instance only, keep the same state path.

## Offline tests

    node --test test_tikfinity_local_companion.mjs

Tests use a deliberately fictional start event, mocked Discord transport, and simulated durable state. They don't connect to TikFinity or Discord. Passing tests are not evidence of actual LIVE event metadata or active delivery.

The original Python implementation remains on this feature branch for reference, but the Node companion is the preferred Windows version. Do not run both senders.
