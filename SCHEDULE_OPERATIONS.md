# GoonBot schedule operations

## /schedule
- Only the configured founder (or existing Founder role) and configured Sherpa Assistant role can run the command. The creator is the **Sherpa Leader** and occupies one of the total reserved Sherpa slots, even if they lack a Sherpa role. A raid with 2 reserved Sherpa slots has 1 leader, 1 additional Sherpa, and 4 player slots.
- Joined Sherpas and their FIFO backup roster are distinct. Repeated reactions never duplicate a member. Only the founder can globally grant the Sherpa Assistant role with /promote.
- Existing activity queue order (unchecked entries when the event is scheduled) ranks player confirmations and backups before nonqueued signups. Explicit player pre-slots are protected. More-prioritized queued players may bump unlocked lower-priority players before T-2h; within two hours a full roster is not bumped. Vacancies are filled from highest queue priority followed by FIFO nonqueued backups. Backups do not get roster reminders.
- Use MM-DD HH:MM (24h), or YYYY-MM-DD HH:MM for explicit year, plus the timezone dropdown. January dates entered in December roll to the next year. Past dates and ambiguous/nonexistent DST local times are rejected. The bot attempts reminders at T-2h, T-30m and start; when delayed it sends only the relevant phase, not an overdue burst.
- Activity images map to exact local assets. Missing art uses a clearly labeled original card instead of unrelated game imagery. Discord uploads are retained or reattached on updates and freshly uploaded on reposts.

## Operational limits
- Review the PR and ensure no active event needs uninterrupted reminders before merging/deploying. Deployment to Render may restart the process.
- Existing /schedule event records and DM view registrations remain in process memory; a restart can lose active signup controls and reminders. This is not a guarantee of restart-proof event scheduling. A durable private data store and persistent view-registration design should be a separate tested migration.
- Activity queue state uses local snapshot recovery and bot-owned Discord reset checkpoints. Local pre-clear archives depend on persistent local storage; do not assume they survive ephemeral Render storage loss. The checkpoint prevents an old queue board from being auto-restored.
- /clearqueue affects activity queues and their checks/flags, not active scheduled events, unrelated bot data or Discord roles. Confirm any actual live queue reset separately.
- Run `python -m unittest discover -v` in the repo after installing requirements. Tests use mock interactions and temporary queue data and do not connect to Discord.

