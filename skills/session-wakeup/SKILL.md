---
name: session-wakeup
description: "Schedule, update, list, or cancel same-session self-wakeups via the session_wakeup tool so you resume inside this exact conversation at a later time or date with full context intact."
version: 1.0.0
metadata:
  hermes:
    tags: [wakeup, timer, reminder, scheduling, follow-up, session]
---

# Session Wakeup (`session_wakeup`)

Use `session_wakeup` whenever you need to **wake yourself back up inside this exact chat session** at a later time or date — preserving full conversation history, the active model, and all context from the current thread.

Backed by a durable SQLite WAL scheduler (`$HERMES_HOME/session_wakeups.db`), so armed wakeups survive restarts and inject straight back into the originating chat (Telegram, Discord, Slack, WhatsApp, Signal, TUI, Desktop, or CLI).

## When to use `session_wakeup` vs `cronjob_manage`

- **Use `session_wakeup`** for:
  - Contextual follow-ups that depend on this conversation (*"check back in 25 minutes to see if the deploy succeeded"*, *"follow up at 9:00 AM when the window opens"*).
  - Personal reminders and check-ins tied to this chat (*"ping me at 7:45 AM if I haven't texted yet"* — pair with `cancel_on_reply_after` or `cancel_on_reply_within_minutes`).
  - Auto-rearming interval watches (*"check every 30 minutes until the PR merges or CI passes"* — set `every_minutes` + `until`).
  - Staged work where you want to pause and resume without re-explaining the whole backstory.
- **Use `cronjob_manage`** for:
  - Standalone recurring routines (daily digests, independent monitors) that don't need this chat's history and are cheaper to run in a fresh isolated session.

## Tool usage

Your current session identity is injected automatically — you do not need to pass it.

### 1. Schedule a one-shot wakeup
```json
{
  "action": "schedule",
  "at": "7:45 AM",
  "reason": "Backup wake-up ping before 8:00 AM meeting",
  "cancel_on_reply_after": "6:00 AM"
}
```

Supported time inputs (interpreted in the host's local timezone unless an explicit offset is given):
- `at`: ISO-8601 datetime (`"2026-12-15T08:00:00-05:00"`, `"2026-12-15 08:00"`), clock time (`"7:45 AM"`, `"08:00"`, `"20:30"` — today if still ahead, else tomorrow), or relative shorthand (`"30m"`, `"2h"`, `"1h30m"`).
- `in_minutes`: minutes from now (e.g. `15`, `45`).
- `in_hours`: hours from now (e.g. `2`, `6`).
- `delay_seconds`: seconds from now (minimum `10`).

#### Cancel-on-reply windows
Use a window so casual messages right after scheduling don't accidentally cancel a later reminder:
- `cancel_on_reply_after`: start of the cancel window (e.g. `"6:00 AM"` for a `7:45 AM` wake-up — texting *"goodnight"* at `11:30 PM` keeps it armed; texting *"I'm up"* at `6:30 AM` cancels it). Implies `cancel_on_user_reply: true`.
- `cancel_on_reply_within_minutes`: backward window from `fire_at` (e.g. `120` = cancel only if the user replies within the last 2 hours before firing). Implies `cancel_on_user_reply: true`.
- `cancel_on_user_reply: true` alone cancels on *any* inbound user message immediately.

#### Auto-rearming interval watch
One `schedule` call covers the entire watch — do not manually re-arm on each tick:
```json
{
  "action": "schedule",
  "every_minutes": 30,
  "in_minutes": 30,
  "until": "6:00 PM",
  "max_hops": 24,
  "cancel_on_user_reply": false,
  "reason": "Check CI status on PR #42. If green, cancel this wakeup and alert the user; if still running, post a one-line status update."
}
```
- **Set `cancel_on_user_reply: false`** for watches so casual mid-watch messages don't silently disarm them.
- **Put the full checklist in `reason`** — what to verify, what triggers completion, and what to do when it triggers.
- **Cancel first, act second:** once the condition is met, call `action="cancel"` before doing lengthy work so ticks cannot overlap.
- **Report quiet ticks in one line** and end the turn.

### 2. Update an existing wakeup in place
```json
{
  "action": "update",
  "wakeup_id": "wk_a1b2c3d4",
  "at": "9:00 AM",
  "cancel_on_reply_after": "7:30 AM"
}
```
Pass any subset of `at`, `in_minutes`, `in_hours`, `delay_seconds`, `reason`, `every_minutes` (`0` disables repeating), `until` (`"clear"` removes it), `cancel_on_user_reply`, `cancel_on_reply_after` (`"clear"` removes the window), `cancel_on_reply_within_minutes`, or `max_hops`.

### 3. List armed wakeups
```json
{ "action": "list" }
```
Pass `"all_sessions": true` only if the user asks about wakeups across other chats.

### 4. Cancel a wakeup
```json
{ "action": "cancel", "wakeup_id": "wk_a1b2c3d4" }
```
Or pass `"wakeup_id": "all"` to clear all pending wakeups in this session.

## Guardrails & best practices

1. **Multi-day reminders get no cancel flags:** For anything a day or more out (trial renewals, deadlines, follow-ups), set `cancel_on_user_reply: false` and use an explicit ISO-8601 `at` datetime.
2. **Avoid duplicates:** Call `session_wakeup(action="list")` first if unsure, and prefer `action="update"` over cancelling and recreating.
3. **Respect hop limits:** Self-chained wakeups without a user reply default to **15 hops** (max **48** via `max_hops`; rapid `<10m` loops stay capped at **5**). Any real user reply resets the hop counter.
4. **Act cleanly when woken:** When a `[Session wakeup: ...]` turn fires, execute the planned task immediately and report concisely without narrating the internal header back to the user.
