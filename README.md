# hermes-session-wakeup

**Self-scheduled same-session wakeups for [Hermes Agent](https://github.com/NousResearch/hermes-agent).**

Unlike cron jobs—which spin up a cold, isolated session with zero memory of your conversation—`session_wakeup` lets Hermes schedule timers and auto-rearming interval watches that **wake the agent back up inside the exact same chat** with your full history, active model, and context intact.

Works natively across Hermes Gateway platforms (**Telegram, Discord, Slack, WhatsApp, Signal, IRC**), **TUI / Desktop**, and the **CLI REPL** with zero external Python dependencies and zero core Hermes patches.

---

## Features

- **Same-session resumption** — injects the wake turn directly back into the originating conversation via `PluginContext.inject_message`.
- **Flexible time parsing** — ISO-8601 datetimes (`2026-12-15T08:00:00-05:00`), local clock times (`7:45 AM`, `20:30`), relative shorthands (`30m`, `2h`, `1h30m`), or `in_minutes` / `in_hours` / `delay_seconds`.
- **Smart cancel-on-reply windows** — `cancel_on_reply_after` (e.g. `"6:00 AM"` for a `7:45 AM` alarm) or `cancel_on_reply_within_minutes` so saying *"thanks, goodnight"* right after setting an alarm doesn't disarm it, while replying in the morning does.
- **Auto-rearming interval watches** — `every_minutes` + `until` for hands-off *"check every 30m until CI passes / the window opens"* loops with drift-free next-tick anchoring.
- **Durable SQLite WAL store + zero-polling sleeper** — persists across restarts (`$HERMES_HOME/session_wakeups.db`), recovers from crashes, retries failed injections with backoff (`30s`, `120s`), and sleeps on a single `threading.Event` with 0% idle CPU.
- **Built-in anti-loop guardrails** — max 10 pending wakeups per session, configurable self-chain hop limit (default 15, max 48; rapid `<10m` loops capped at 5), automatically reset on any human reply.
- **In-chat `/wakeup` slash command & `hermes wakeup` CLI** — inspect or cancel timers anytime, even while the agent is mid-turn.

---

## Quick Start

### 1. Install the plugin

```bash
hermes plugins install ofvcode/hermes-session-wakeup
```

*(Or clone manually:)*
```bash
git clone https://github.com/ofvcode/hermes-session-wakeup ~/.hermes/plugins/session-wakeup
hermes plugins enable session-wakeup
```

### 2. Enable gateway injection

Hermes requires explicit opt-in before a plugin can inject scheduled turns into gateway/TUI chats. Run the included setup command:

```bash
hermes wakeup setup
```

*(Or add this manually to `~/.hermes/config.yaml`:)*
```yaml
plugins:
  entries:
    session-wakeup:
      allow_gateway_injection: true
```

### 3. Restart your Hermes gateway (if running)

```bash
hermes gateway restart
```

That's it—ask Hermes in any chat:
- *"Check back in 20 minutes to see if that deploy finished."*
- *"Wake me up at 7:45 AM if I haven't messaged you after 6:00 AM."*
- *"Check PR #42 every 30 minutes until 6 PM and ping me the second CI turns green."*

---

## Commands

### In-chat slash command (`/wakeup`)
Works in Telegram, Discord, Slack, TUI, Desktop, and CLI (even while Hermes is running a turn):

| Command | Description |
|---|---|
| `/wakeup` or `/wakeup list` | List armed wakeups in the current chat |
| `/wakeup list --all` | List armed wakeups across all sessions |
| `/wakeup cancel <id>` | Cancel a specific wakeup (`wk_...`) |
| `/wakeup cancel all` | Cancel all pending wakeups in the current chat |
| `/wakeup status` | Check scheduler status, DB path, and config readiness |

### Terminal CLI (`hermes wakeup`)

```bash
hermes wakeup setup                    # Enable allow_gateway_injection in config.yaml
hermes wakeup status                   # Check DB path, pending count, and config status
hermes wakeup list                     # List all pending wakeups
hermes wakeup list --history           # Include fired, cancelled, and missed wakeups
hermes wakeup list --json              # Machine-readable JSON output
hermes wakeup cancel wk_a1b2c3d4       # Cancel one wakeup
hermes wakeup cancel all --session KEY # Cancel all pending wakeups for a session
```

---

## Tool Reference (`session_wakeup`)

| Action | Key Parameters | Purpose |
|---|---|---|
| `schedule` | `reason`, `at` / `in_minutes` / `in_hours` / `delay_seconds`, optional `cancel_on_user_reply`, `cancel_on_reply_after`, `cancel_on_reply_within_minutes`, `every_minutes`, `until`, `max_hops` | Arm a one-shot wakeup or auto-rearming interval watch |
| `update` | `wakeup_id` + any fields to modify (`"clear"` clears cancel window / `until`; `every_minutes: 0` disables repeating) | Edit a pending wakeup in place |
| `list` | optional `all_sessions` | List armed wakeups |
| `cancel` | `wakeup_id` (or `"all"`) | Cancel a pending wakeup or all wakeups in this session |

---

## Configuration

Optional settings in `~/.hermes/config.yaml`:

```yaml
plugins:
  entries:
    session-wakeup:
      allow_gateway_injection: true
      settings:
        db_path: "~/.hermes/session_wakeups.db"  # Custom SQLite path (optional)
        grace_seconds: 1800                      # Catch-up window after downtime (default: 30m)
        default_max_hops: 15                     # Default self-chain cap without user reply (max: 48)
```

---

## Architecture

```
session_wakeup tool ──► WakeupStore (SQLite WAL: $HERMES_HOME/session_wakeups.db)
                              │
                              ▼
                     WakeupScheduler (single threading.Event sleeper, 0% idle CPU)
                              │  fires at earliest fire_at
                              ▼
                  ctx.inject_message(prompt, session_key=...)
                              │
                              ▼
             Originating Hermes chat (Telegram / Discord / Slack / TUI / CLI)
                              ▲
   post_gateway_admission & pre_llm_call hooks reset hop chains & honor cancel_on_user_reply
```

---

## Development & Tests

```bash
python3 -m unittest -v
hermes plugins validate .
```

## License

[MIT](LICENSE)
