"""Hermes Agent plugin: self-scheduled same-session wakeups (``session_wakeup``).

Lets Hermes schedule, update, list, or cancel timers and auto-rearming interval watches
that wake the agent back up inside the exact same conversation (preserving full history,
active model, and context) instead of spawning a cold isolated cron job.

Works natively across Hermes Gateway platforms (Telegram, Discord, Slack, WhatsApp,
Signal, IRC, etc.), TUI/Desktop, and the classic CLI REPL via ``PluginContext.inject_message``.
"""

from __future__ import annotations

import argparse
import json
import logging
import os
from pathlib import Path
from typing import Any, Dict, List, Mapping, Optional, Tuple

from .scheduler import (
    DEFAULT_GRACE_SECONDS,
    DEFAULT_MAX_HOPS,
    WAKEUP_PROMPT_PREFIX,
    WakeupScheduler,
    WakeupStore,
    build_wakeup_prompt,
    format_relative_delta,
    parse_wakeup_time,
)

logger = logging.getLogger("hermes.plugin.session_wakeup")

_SYSTEM_PROMPT_GUIDANCE = """## Same-Session Self-Wakeups (`session_wakeup`)
You have the `session_wakeup` tool to wake yourself back up inside this exact conversation at a later time or date — preserving full chat history, active model, and state (unlike `cronjob_manage`, which starts a cold isolated session).
- Use `session_wakeup` for contextual follow-ups, timed reminders, waiting on builds/deploys/PRs, or interval watches (`every_minutes` + `until`) tied to this conversation.
- Use `cancel_on_reply_after` or `cancel_on_reply_within_minutes` for check-in alarms so casual messages right after scheduling don't disarm a later reminder; leave cancel flags `false` for hard tasks, multi-day reminders, and interval watches.
- On interval watches, put the full checklist in `reason`, report quiet ticks in one concise line, and call `action="cancel"` first once the trigger condition is met.
- When a `[Session wakeup: ...]` turn fires, carry out the planned task right away and report concisely without narrating the internal header."""

SESSION_WAKEUP_SCHEMA: Dict[str, Any] = {
    "name": "session_wakeup",
    "description": (
        "Schedule, update, list, or cancel a self-wakeup in THIS exact conversation session at a later time or date. "
        "Unlike cronjob_manage (which starts a fresh isolated session with no history), session_wakeup wakes "
        "YOU back up inside this same chat with full conversation context, model, and state intact. "
        "Use for follow-ups, checking back on builds/deploys/PRs, timed reminders, or interval watches. "
        "Up to 10 pending wakeups can be armed per session. Self-chained wakeups without a user reply are "
        "capped at 15 hops by default (max 48; sub-10m rapid loops stay capped at 5)."
    ),
    "parameters": {
        "type": "object",
        "properties": {
            "action": {
                "type": "string",
                "enum": ["schedule", "update", "list", "cancel"],
                "description": (
                    "'schedule' arms a new wakeup; 'update' edits an existing pending wakeup in place by wakeup_id; "
                    "'list' shows armed wakeups; 'cancel' cancels by wakeup_id (or 'all')."
                ),
            },
            "at": {
                "type": "string",
                "description": (
                    "When to wake up: ISO-8601 datetime ('2026-12-15T08:00:00-05:00' or '2026-12-15 08:00'), "
                    "local clock time ('7:45 AM', '08:00'), or relative shorthand ('30m', '2h', '1h30m')."
                ),
            },
            "in_minutes": {
                "type": "number",
                "description": "Alternative to 'at': wake up this many minutes from now (e.g. 15, 45).",
            },
            "in_hours": {
                "type": "number",
                "description": "Alternative to 'at': wake up this many hours from now (e.g. 2, 6).",
            },
            "delay_seconds": {
                "type": "number",
                "description": "Alternative to 'at': wake up this many seconds from now (minimum 10).",
            },
            "reason": {
                "type": "string",
                "description": (
                    "Required for action='schedule' (optional for action='update'). "
                    "Concise, actionable description of what you need to do when you wake up."
                ),
            },
            "cancel_on_user_reply": {
                "type": "boolean",
                "description": (
                    "If true, automatically cancel this wakeup if the user sends a message in this chat before it fires. "
                    "Prefer pairing with cancel_on_reply_after or cancel_on_reply_within_minutes so casual messages "
                    "right after scheduling don't disarm a later reminder. Default false."
                ),
            },
            "cancel_on_reply_after": {
                "type": "string",
                "description": (
                    "Optional start of the cancel-on-reply window (clock time like '6:00 AM', ISO datetime, or relative like '2h'; "
                    "pass 'clear' on action='update' to remove the window). Implies cancel_on_user_reply=true."
                ),
            },
            "cancel_on_reply_within_minutes": {
                "type": "number",
                "description": (
                    "Optional cancel-on-reply window measured backward from fire_at "
                    "(e.g. 120 = only cancel if the user replies within the last 2 hours before fire_at). "
                    "Implies cancel_on_user_reply=true."
                ),
            },
            "every_minutes": {
                "type": "number",
                "description": (
                    "Optional auto-rearming interval watch in minutes (e.g. 60 for hourly checks). "
                    "The scheduler automatically rearms the next tick after each fire until 'until', max_hops, "
                    "or you call action='cancel'. Pass 0 on action='update' to turn off repeating."
                ),
            },
            "until": {
                "type": "string",
                "description": (
                    "Optional stop time for an 'every_minutes' interval watch (clock time like '8:00 PM', "
                    "ISO datetime, or relative like '12h'; pass 'clear' on action='update' to remove)."
                ),
            },
            "max_hops": {
                "type": "integer",
                "description": (
                    "Optional max self-chained wakeup hops before requiring a user reply "
                    "(default 15, max 48; rapid <10m loops stay capped at 5)."
                ),
            },
            "wakeup_id": {
                "type": "string",
                "description": "Required for action='update' or action='cancel': the wakeup id (e.g. 'wk_a1b2c3d4'; 'all' is also valid for cancel).",
            },
            "all_sessions": {
                "type": "boolean",
                "description": "For action='list': if true, list pending wakeups across all sessions instead of only this session.",
            },
        },
        "required": ["action"],
    },
}


def _resolve_hermes_home() -> Path:
    try:
        from hermes_state import get_hermes_home

        return Path(get_hermes_home())
    except Exception:
        raw = os.environ.get("HERMES_HOME")
        return Path(raw).expanduser() if raw else Path.home() / ".hermes"


def _resolve_db_path(ctx: Any) -> Path:
    custom = ctx.get_config("db_path")
    if isinstance(custom, str) and custom.strip():
        return Path(custom.strip()).expanduser()
    return _resolve_hermes_home() / "session_wakeups.db"


def _current_session_key() -> str:
    return (os.environ.get("HERMES_SESSION_KEY") or "").strip()


def _current_surface(ctx: Any) -> str:
    try:
        surface = (ctx.session_surface() or "").strip()
        if surface:
            return surface
    except Exception:
        pass
    return (os.environ.get("HERMES_SESSION_PLATFORM") or "").strip()


def _resolve_session_identity(ctx: Any, kw: Mapping[str, Any]) -> Tuple[str, str, str]:
    """Return ``(session_id, session_key, surface)`` for the calling turn.

    Hermes passes ``conversation_id`` (= the gateway/TUI ``session_key``) and ``session_id``
    directly into tool handlers on both in-process and isolated host runtimes.
    """
    skey = (
        str(kw.get("conversation_id") or "").strip()
        or str(kw.get("session_key") or "").strip()
        or _current_session_key()
    )
    sid = str(kw.get("session_id") or "").strip() or (os.environ.get("HERMES_SESSION_ID") or "").strip()
    surface = str(kw.get("platform") or "").strip() or _current_surface(ctx)
    if not sid and skey:
        sid = skey
    if not sid and surface == "cli":
        sid = "cli:local"
    return sid, skey, surface


def _check_gateway_injection_enabled(plugin_id: str) -> bool:
    """Best-effort check whether ``plugins.entries.<id>.allow_gateway_injection`` is enabled."""
    cfg_path = _resolve_hermes_home() / "config.yaml"
    if not cfg_path.exists():
        return False
    try:
        import yaml  # type: ignore[import-untyped]

        data = yaml.safe_load(cfg_path.read_text(encoding="utf-8")) or {}
        if not isinstance(data, dict):
            return False
        entries = (data.get("plugins") or {}).get("entries") or {}
        entry = entries.get(plugin_id) if isinstance(entries, dict) else None
        return isinstance(entry, dict) and entry.get("allow_gateway_injection") is True
    except Exception:
        return False


def _align_cancel_after(raw: str, fire_ts: float) -> float:
    ts = parse_wakeup_time(at=raw)
    while ts > fire_ts and (ts - fire_ts) < 86400.0:
        ts -= 86400.0
    return ts


def _align_until(raw: str, fire_ts: float) -> float:
    ts = parse_wakeup_time(at=raw)
    while ts <= fire_ts and (fire_ts - ts) < 86400.0:
        ts += 86400.0
    return ts


def _format_wakeup_list(items: List[Dict[str, Any]], *, show_session: bool = False) -> str:
    if not items:
        return "No pending wakeups."
    lines: List[str] = []
    for item in items:
        rel = format_relative_delta(item["fireAt"]) if item["status"] == "pending" else item["status"]
        flags: List[str] = []
        if item.get("everyMinutes") is not None:
            em = float(item["everyMinutes"])
            lbl = f"{int(em)}m" if em.is_integer() else f"{em:g}m"
            flags.append(f"every {lbl}")
        if item.get("untilAtLocal"):
            flags.append(f"until {item['untilAtLocal']}")
        if item.get("cancelOnReplyAfterLocal"):
            flags.append(f"cancel-on-reply after {item['cancelOnReplyAfterLocal']}")
        elif item.get("cancelOnUserReply"):
            flags.append("cancel-on-reply")
        meta = f" [{', '.join(flags)}]" if flags else ""
        sess = f" ({item['sessionKey'] or item['sessionId']})" if show_session else ""
        lines.append(
            f"- {item['id']} · {item['fireAtLocal']} ({rel}){sess}{meta}: {item['reason']}"
        )
    return "\n".join(lines)


def _enable_gateway_injection_in_config(plugin_id: str) -> Tuple[bool, str]:
    """Set ``plugins.entries.<plugin_id>.allow_gateway_injection: true`` in ``$HERMES_HOME/config.yaml``."""
    cfg_path = _resolve_hermes_home() / "config.yaml"
    cfg_path.parent.mkdir(parents=True, exist_ok=True)
    try:
        import yaml  # type: ignore[import-untyped]
    except ImportError:
        return (
            False,
            f"PyYAML is not installed. Manually add this to {cfg_path}:\n\n"
            f"plugins:\n  entries:\n    {plugin_id}:\n      allow_gateway_injection: true\n",
        )

    data: Dict[str, Any] = {}
    if cfg_path.exists():
        raw_text = cfg_path.read_text(encoding="utf-8")
        loaded = yaml.safe_load(raw_text) if raw_text.strip() else {}
        if isinstance(loaded, dict):
            data = loaded

    plugins_cfg = data.setdefault("plugins", {})
    if not isinstance(plugins_cfg, dict):
        plugins_cfg = {}
        data["plugins"] = plugins_cfg

    entries = plugins_cfg.setdefault("entries", {})
    if not isinstance(entries, dict):
        entries = {}
        plugins_cfg["entries"] = entries

    entry = entries.setdefault(plugin_id, {})
    if not isinstance(entry, dict):
        entry = {}
        entries[plugin_id] = entry

    already = entry.get("allow_gateway_injection") is True
    entry["allow_gateway_injection"] = True

    # If plugins.enabled is an explicit allowlist, make sure this plugin is listed
    enabled_list = plugins_cfg.get("enabled")
    if isinstance(enabled_list, list) and plugin_id not in enabled_list:
        enabled_list.append(plugin_id)

    cfg_path.write_text(yaml.safe_dump(data, sort_keys=False), encoding="utf-8")
    if already:
        return True, f"Already configured in {cfg_path} (allow_gateway_injection: true)."
    return (
        True,
        f"Enabled plugins.entries.{plugin_id}.allow_gateway_injection in {cfg_path}.\n"
        "Restart `hermes gateway` (if running) so scheduled wakeups can inject turns into your chats.",
    )


def register(ctx: Any) -> None:
    """Plugin entrypoint called by Hermes PluginManager."""
    plugin_id = str(getattr(ctx, "plugin_id", "session-wakeup") or "session-wakeup")
    grace_seconds = float(ctx.get_config("grace_seconds", DEFAULT_GRACE_SECONDS) or DEFAULT_GRACE_SECONDS)
    default_max_hops = int(ctx.get_config("default_max_hops", DEFAULT_MAX_HOPS) or DEFAULT_MAX_HOPS)

    store = WakeupStore(_resolve_db_path(ctx))

    def _fire_wakeup(item: Dict[str, Any]) -> bool:
        prompt = build_wakeup_prompt(item)
        skey = (item.get("sessionKey") or "").strip()
        if skey:
            return bool(ctx.inject_message(prompt, role="user", session_key=skey))
        return bool(ctx.inject_message(prompt, role="user"))

    scheduler = WakeupScheduler(store, on_fire=_fire_wakeup, grace_seconds=grace_seconds)
    scheduler.start()
    ctx.on_unload(scheduler.stop)

    # ── Tool handler ────────────────────────────────────────────────────────────

    def _handle_tool(args: Dict[str, Any], **kw: Any) -> str:
        act = str(args.get("action") or "").strip().lower()
        sid, skey, surface = _resolve_session_identity(ctx, kw)

        if act in ("schedule", "set", "create"):
            if not sid:
                return json.dumps(
                    {
                        "ok": False,
                        "error": "No active session_id or session_key available; cannot schedule a same-session wakeup.",
                    }
                )
            reason = str(args.get("reason") or "").strip()
            if not reason:
                return json.dumps({"ok": False, "error": "'reason' is required when action='schedule'."})

            at = args.get("at")
            in_minutes = args.get("in_minutes")
            in_hours = args.get("in_hours")
            delay_seconds = args.get("delay_seconds")
            every_minutes = args.get("every_minutes")
            until_raw = args.get("until")
            cancel_on_user_reply = args.get("cancel_on_user_reply")
            cancel_on_reply_after = args.get("cancel_on_reply_after")
            cancel_on_reply_within_minutes = args.get("cancel_on_reply_within_minutes")
            max_hops = args.get("max_hops")

            try:
                has_explicit_time = any(
                    v is not None and (not isinstance(v, str) or bool(v.strip()))
                    for v in (at, delay_seconds, in_minutes, in_hours)
                )
                eff_in_minutes = float(in_minutes) if in_minutes is not None else None
                if not has_explicit_time and every_minutes is not None:
                    eff_in_minutes = float(every_minutes)

                fire_ts = parse_wakeup_time(
                    at=str(at).strip() if at is not None and str(at).strip() else None,
                    delay_seconds=float(delay_seconds) if delay_seconds is not None else None,
                    in_minutes=eff_in_minutes,
                    in_hours=float(in_hours) if in_hours is not None else None,
                )

                cancel_after_ts: Optional[float] = None
                if cancel_on_reply_within_minutes is not None:
                    mins = float(cancel_on_reply_within_minutes)
                    if mins <= 0:
                        raise ValueError("cancel_on_reply_within_minutes must be positive.")
                    cancel_after_ts = fire_ts - mins * 60.0
                elif cancel_on_reply_after is not None and str(cancel_on_reply_after).strip():
                    cancel_after_ts = _align_cancel_after(str(cancel_on_reply_after).strip(), fire_ts)

                until_ts: Optional[float] = None
                if until_raw is not None and str(until_raw).strip():
                    until_ts = _align_until(str(until_raw).strip(), fire_ts)

                item = store.schedule(
                    session_id=sid,
                    session_key=skey,
                    surface=surface,
                    fire_at=fire_ts,
                    reason=reason,
                    cancel_on_user_reply=bool(cancel_on_user_reply or cancel_after_ts is not None),
                    cancel_on_reply_after=cancel_after_ts,
                    every_minutes=float(every_minutes) if every_minutes is not None else None,
                    until_at=until_ts,
                    max_hops=int(max_hops) if max_hops is not None else default_max_hops,
                )
                scheduler.poke()
            except ValueError as exc:
                return json.dumps({"ok": False, "error": str(exc)}, ensure_ascii=False)

            resp: Dict[str, Any] = {"ok": True, "wakeup": item}
            if skey and not _check_gateway_injection_enabled(plugin_id):
                resp["warning"] = (
                    f"plugins.entries.{plugin_id}.allow_gateway_injection is not set to true in config.yaml yet; "
                    "run `hermes wakeup setup` and restart the gateway so scheduled wakeups can fire."
                )
            return json.dumps(resp, ensure_ascii=False)

        if act in ("update", "edit", "modify", "reschedule"):
            wid = str(args.get("wakeup_id") or "").strip()
            if not wid:
                return json.dumps(
                    {
                        "ok": False,
                        "error": "'wakeup_id' is required for action='update' (e.g. 'wk_a1b2c3d4').",
                    }
                )
            existing = store.get(wid)
            if not existing or existing.get("status") != "pending":
                return json.dumps({"ok": False, "error": f"Pending wakeup not found: {wid}"})

            at = args.get("at")
            in_minutes = args.get("in_minutes")
            in_hours = args.get("in_hours")
            delay_seconds = args.get("delay_seconds")
            reason = args.get("reason")
            cancel_on_user_reply = args.get("cancel_on_user_reply")
            cancel_on_reply_after = args.get("cancel_on_reply_after")
            cancel_on_reply_within_minutes = args.get("cancel_on_reply_within_minutes")
            every_minutes = args.get("every_minutes")
            until_raw = args.get("until")
            max_hops = args.get("max_hops")

            has_time_update = any(
                v is not None and (not isinstance(v, str) or bool(v.strip()))
                for v in (at, delay_seconds, in_minutes, in_hours)
            )
            has_any_update = has_time_update or any(
                v is not None
                for v in (
                    reason,
                    cancel_on_user_reply,
                    cancel_on_reply_after,
                    cancel_on_reply_within_minutes,
                    every_minutes,
                    until_raw,
                    max_hops,
                )
            )
            if not has_any_update:
                return json.dumps(
                    {
                        "ok": False,
                        "error": (
                            "Provide at least one field to update (at, in_minutes, in_hours, delay_seconds, "
                            "reason, every_minutes, until, cancel_on_user_reply, cancel_on_reply_after, "
                            "cancel_on_reply_within_minutes, or max_hops)."
                        ),
                    }
                )

            try:
                new_fire_ts: Optional[float] = None
                if has_time_update:
                    new_fire_ts = parse_wakeup_time(
                        at=str(at).strip() if at is not None and str(at).strip() else None,
                        delay_seconds=float(delay_seconds) if delay_seconds is not None else None,
                        in_minutes=float(in_minutes) if in_minutes is not None else None,
                        in_hours=float(in_hours) if in_hours is not None else None,
                    )
                target_fire_ts = new_fire_ts if new_fire_ts is not None else float(existing["fireAt"])

                cancel_after_ts: Optional[float] = None
                clear_window = False
                if cancel_on_reply_within_minutes is not None:
                    mins = float(cancel_on_reply_within_minutes)
                    if mins <= 0:
                        raise ValueError("cancel_on_reply_within_minutes must be positive.")
                    cancel_after_ts = target_fire_ts - mins * 60.0
                elif cancel_on_reply_after is not None:
                    raw_after = str(cancel_on_reply_after).strip()
                    if not raw_after or raw_after.lower() in ("none", "clear", "off"):
                        clear_window = True
                    else:
                        cancel_after_ts = _align_cancel_after(raw_after, target_fire_ts)

                until_ts: Optional[float] = None
                clear_until = False
                if until_raw is not None:
                    raw_until = str(until_raw).strip()
                    if not raw_until or raw_until.lower() in ("none", "clear", "off"):
                        clear_until = True
                    else:
                        until_ts = _align_until(raw_until, target_fire_ts)

                clear_interval = every_minutes is not None and float(every_minutes) <= 0
                updated = store.update(
                    wid,
                    session_id=skey or sid or None,
                    fire_at=new_fire_ts,
                    reason=str(reason).strip() if reason is not None else None,
                    cancel_on_user_reply=None if cancel_on_user_reply is None else bool(cancel_on_user_reply),
                    cancel_on_reply_after=cancel_after_ts,
                    clear_cancel_window=clear_window,
                    every_minutes=None if clear_interval else (float(every_minutes) if every_minutes is not None else None),
                    clear_interval=clear_interval,
                    until_at=until_ts,
                    clear_until=clear_until,
                    max_hops=int(max_hops) if max_hops is not None else None,
                )
                if not updated:
                    return json.dumps({"ok": False, "error": f"Pending wakeup not found: {wid}"})
                scheduler.poke()
                return json.dumps({"ok": True, "wakeup": updated}, ensure_ascii=False)
            except ValueError as exc:
                return json.dumps({"ok": False, "error": str(exc)}, ensure_ascii=False)

        if act == "list":
            all_sessions = bool(args.get("all_sessions", False))
            target_id = None if all_sessions else (skey or sid or None)
            items = store.list_wakeups(session_id=target_id)
            return json.dumps({"ok": True, "wakeups": items}, ensure_ascii=False)

        if act in ("cancel", "remove", "delete"):
            wid = str(args.get("wakeup_id") or "").strip()
            if not wid:
                return json.dumps(
                    {
                        "ok": False,
                        "error": "'wakeup_id' is required for action='cancel' (or pass wakeup_id='all').",
                    }
                )
            if wid.lower() == "all":
                target_id = skey or sid
                if not target_id:
                    return json.dumps({"ok": False, "error": "No active session to cancel wakeups for."})
                count = store.cancel_all_for_session(target_id, reason="cancelled")
                if count > 0:
                    scheduler.poke()
                return json.dumps({"ok": True, "cancelled": count}, ensure_ascii=False)
            cancelled = store.cancel(wid, reason="cancelled")
            if not cancelled:
                return json.dumps({"ok": False, "error": f"Pending wakeup not found: {wid}"})
            scheduler.poke()
            return json.dumps({"ok": True, "wakeup": cancelled}, ensure_ascii=False)

        return json.dumps(
            {
                "ok": False,
                "error": f"Unknown action {act!r}. Use 'schedule', 'update', 'list', or 'cancel'.",
            }
        )

    ctx.register_tool(
        name="session_wakeup",
        toolset="session_wakeup",
        schema=SESSION_WAKEUP_SCHEMA,
        handler=_handle_tool,
        check_fn=lambda: True,
        description="Schedule, update, list, or cancel same-session self-wakeups.",
        emoji="⏱️",
    )

    # ── Hooks ───────────────────────────────────────────────────────────────────

    def _on_gateway_message(session_key: str = "", **_: Any) -> None:
        """Reset hop chain & cancel eligible cancel_on_user_reply timers on real human gateway messages."""
        if not session_key:
            return
        cancelled, _ = store.on_user_reply(session_key)
        if cancelled > 0:
            scheduler.poke()
            logger.debug("Cancelled %d cancel-on-reply wakeup(s) for %s", cancelled, session_key)

    def _on_pre_llm_call(
        session_id: str = "",
        messages: Optional[List[Dict[str, Any]]] = None,
        platform: str = "",
        **_: Any,
    ) -> None:
        """Catch human replies on local surfaces (CLI / TUI / Desktop) where gateway admission doesn't fire."""
        if platform not in ("", "cli", "tui", "desktop", "local"):
            return
        if not isinstance(messages, list) or not messages:
            return
        last_user = ""
        for msg in reversed(messages):
            if isinstance(msg, dict) and msg.get("role") == "user":
                content = msg.get("content")
                if isinstance(content, str):
                    last_user = content.strip()
                break
        if not last_user or last_user.startswith(WAKEUP_PROMPT_PREFIX):
            return
        ident = _current_session_key() or (session_id or "").strip() or ("cli:local" if platform == "cli" else "")
        if ident:
            cancelled, _ = store.on_user_reply(ident)
            if cancelled > 0:
                scheduler.poke()

    def _on_session_cleanup(session_id: str = "", session_key: str = "", **_: Any) -> None:
        target = (session_key or session_id or "").strip()
        if not target:
            return
        count = store.cancel_all_for_session(target, reason="session_closed")
        if count > 0:
            scheduler.poke()

    ctx.register_hook("post_gateway_admission", _on_gateway_message)
    ctx.register_hook("pre_llm_call", _on_pre_llm_call)
    ctx.register_hook("on_session_reset", _on_session_cleanup)
    ctx.register_hook("on_session_delete", _on_session_cleanup)

    # ── System prompt guidance ──────────────────────────────────────────────────

    ctx.register_system_prompt_section(
        "session-wakeup-guidance",
        _SYSTEM_PROMPT_GUIDANCE,
        position="after_memory",
    )

    # ── In-chat /wakeup slash command ───────────────────────────────────────────

    def _handle_slash(raw_args: str, session_id: str = "", session_key: str = "", **_: Any) -> str:
        argv = raw_args.strip().split()
        sub = argv[0].lower() if argv else "list"
        ident = (session_key or session_id or "").strip()

        if sub in ("help", "-h", "--help"):
            return (
                "Usage:\n"
                "  /wakeup                — list armed wakeups in this chat\n"
                "  /wakeup list [--all]   — list wakeups (this chat or all sessions)\n"
                "  /wakeup cancel <id>    — cancel a wakeup by id (or 'all' for this chat)\n"
                "  /wakeup status         — show scheduler health & config status"
            )

        if sub == "list":
            show_all = "--all" in argv or "-a" in argv
            items = store.list_wakeups(session_id=None if show_all else (ident or None))
            return _format_wakeup_list(items, show_session=show_all)

        if sub == "cancel":
            if len(argv) < 2:
                return "Usage: /wakeup cancel <wakeup_id | all>"
            target = argv[1].strip()
            if target.lower() == "all":
                if not ident:
                    return "No active session identified."
                count = store.cancel_all_for_session(ident, reason="cancelled")
                if count > 0:
                    scheduler.poke()
                return f"Cancelled {count} wakeup(s) in this chat."
            item = store.cancel(target, reason="cancelled")
            if not item:
                return f"No pending wakeup found with id `{target}`."
            scheduler.poke()
            return f"Cancelled `{item['id']}` ({item['fireAtLocal']} · {item['reason']})."

        if sub == "status":
            pending = store.list_wakeups()
            inj_ok = _check_gateway_injection_enabled(plugin_id)
            return (
                f"Session Wakeup Scheduler\n"
                f"  Running: {'yes' if scheduler.is_running else 'no'}\n"
                f"  DB: {store.db_path}\n"
                f"  Pending (all sessions): {len(pending)}\n"
                f"  allow_gateway_injection: {'enabled' if inj_ok else 'DISABLED — run `hermes wakeup setup`'}"
            )

        return f"Unknown subcommand `{sub}`. Try `/wakeup help`."

    ctx.register_command(
        "wakeup",
        handler=_handle_slash,
        description="List, inspect, or cancel armed session wakeups.",
        args_hint="[list [--all] | cancel <id|all> | status]",
        busy_policy="dispatch",
    )

    # ── CLI subcommand: `hermes wakeup ...` ─────────────────────────────────────

    def _setup_cli(parser: argparse.ArgumentParser) -> None:
        sub = parser.add_subparsers(dest="wakeup_cmd")

        sub.add_parser(
            "setup",
            help="Enable allow_gateway_injection in config.yaml so wakeups can resume gateway/TUI chats.",
        )

        p_list = sub.add_parser("list", help="List armed (or historical) session wakeups.")
        p_list.add_argument("--session", default=None, help="Filter to a specific session_id or session_key.")
        p_list.add_argument("--history", action="store_true", help="Include fired, cancelled, and missed wakeups.")
        p_list.add_argument("--json", action="store_true", dest="as_json", help="Output raw JSON.")

        p_cancel = sub.add_parser("cancel", help="Cancel a pending wakeup by id (or --session to clear a session).")
        p_cancel.add_argument("wakeup_id", nargs="?", help="Wakeup id (e.g. wk_a1b2c3d4) or 'all' with --session.")
        p_cancel.add_argument("--session", default=None, help="Session id/key when cancelling 'all'.")

        sub.add_parser("status", help="Show wakeup database path, pending count, and config readiness.")

    def _handle_cli(args: argparse.Namespace) -> None:
        cmd = getattr(args, "wakeup_cmd", None) or "list"
        cli_store = WakeupStore(_resolve_db_path(ctx))

        if cmd == "setup":
            ok, msg = _enable_gateway_injection_in_config(plugin_id)
            print(msg)
            if not ok:
                raise SystemExit(1)
            return

        if cmd == "status":
            pending = cli_store.list_wakeups()
            inj_ok = _check_gateway_injection_enabled(plugin_id)
            print(f"DB:                      {cli_store.db_path}")
            print(f"Pending wakeups:         {len(pending)}")
            print(f"allow_gateway_injection: {'enabled' if inj_ok else 'disabled (run `hermes wakeup setup`)'}")
            return

        if cmd == "list":
            items = cli_store.list_wakeups(
                session_id=getattr(args, "session", None),
                include_history=bool(getattr(args, "history", False)),
            )
            if getattr(args, "as_json", False):
                print(json.dumps(items, indent=2))
            else:
                print(_format_wakeup_list(items, show_session=True))
            return

        if cmd == "cancel":
            wid = getattr(args, "wakeup_id", None)
            sess = getattr(args, "session", None)
            if not wid:
                print("Usage: hermes wakeup cancel <wakeup_id>  (or: hermes wakeup cancel all --session <key>)")
                raise SystemExit(2)
            if wid.lower() == "all":
                if not sess:
                    print("Pass --session <session_id_or_key> when cancelling all wakeups.")
                    raise SystemExit(2)
                count = cli_store.cancel_all_for_session(sess, reason="cancelled")
                print(f"Cancelled {count} wakeup(s) for {sess}.")
                return
            item = cli_store.cancel(wid, reason="cancelled")
            if not item:
                print(f"Pending wakeup not found: {wid}")
                raise SystemExit(1)
            print(f"Cancelled {item['id']} ({item['fireAtLocal']} · {item['reason']}).")
            return

    ctx.register_cli_command(
        "wakeup",
        help="Manage same-session wakeups (setup, list, cancel, status)",
        setup_fn=_setup_cli,
        handler_fn=_handle_cli,
    )
