"""Durable SQLite store and zero-polling background scheduler for same-session wakeups.

Pure Python standard library (sqlite3 + threading + datetime). No external dependencies.
Source of truth: ``<HERMES_HOME>/session_wakeups.db`` (WAL mode, isolated from Hermes state.db).
"""

from __future__ import annotations

import contextlib
import logging
import re
import sqlite3
import threading
import time
import uuid
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Tuple

logger = logging.getLogger("hermes.plugin.session_wakeup")

MIN_DELAY_SECONDS = 10.0
MAX_DELAY_SECONDS = 30 * 86400.0  # 30 days
MAX_PENDING_PER_SESSION = 10
DEFAULT_MAX_HOPS = 15
MAX_ALLOWED_HOPS = 48
RAPID_CHAIN_DELAY_SECONDS = 600.0  # self-chains under 10m stay tightly capped against spin-loops
RAPID_CHAIN_MAX_HOPS = 5
MIN_INTERVAL_MINUTES = 1.0
MAX_INTERVAL_MINUTES = 7 * 1440.0  # 7 days
RETRY_BACKOFF_SECONDS = (30.0, 120.0)
DEFAULT_MAX_RETRIES = len(RETRY_BACKOFF_SECONDS)
DEFAULT_GRACE_SECONDS = 1800.0  # 30 min catch-up window after downtime
_CHAIN_WINDOW_SECONDS = 1800.0  # if a session woke recently with no human reply, treat as self-chain

WAKEUP_PROMPT_PREFIX = "[Session wakeup:"


def _local_tz():
    return datetime.now().astimezone().tzinfo


def parse_wakeup_time(
    *,
    fire_at: Optional[float] = None,
    at: Optional[str] = None,
    delay_seconds: Optional[float] = None,
    in_minutes: Optional[float] = None,
    in_hours: Optional[float] = None,
    now: Optional[float] = None,
) -> float:
    """Resolve any supported time specification into a UTC epoch float."""
    now_ts = time.time() if now is None else float(now)

    if fire_at is not None:
        ts = float(fire_at)
        if ts > 1e12:
            ts = ts / 1000.0
        return ts

    rel = 0.0
    has_rel = False
    if delay_seconds is not None:
        rel += float(delay_seconds)
        has_rel = True
    if in_minutes is not None:
        rel += float(in_minutes) * 60.0
        has_rel = True
    if in_hours is not None:
        rel += float(in_hours) * 3600.0
        has_rel = True
    if has_rel:
        return now_ts + rel

    if not at or not str(at).strip():
        raise ValueError(
            "Provide 'at' (ISO datetime, clock time, or relative shorthand), "
            "'delay_seconds', 'in_minutes', or 'in_hours'."
        )

    raw = str(at).strip()

    # Numeric epoch string (seconds or milliseconds)
    if re.fullmatch(r"\d+(?:\.\d+)?", raw):
        ts = float(raw)
        return ts / 1000.0 if ts > 1e12 else ts

    # Relative shorthand: "+15m", "30m", "2h", "90s", "1h30m"
    m_rel = re.fullmatch(
        r"\+?\s*(?:(\d+(?:\.\d+)?)h)?\s*(?:(\d+(?:\.\d+)?)m)?\s*(?:(\d+(?:\.\d+)?)s)?",
        raw.lower(),
    )
    if m_rel and any(m_rel.groups()):
        h = float(m_rel.group(1) or 0)
        m = float(m_rel.group(2) or 0)
        s = float(m_rel.group(3) or 0)
        return now_ts + h * 3600.0 + m * 60.0 + s

    tz = _local_tz()
    now_dt = datetime.fromtimestamp(now_ts, tz=tz)

    # Clock time only: "7:45 AM", "08:00", "20:15", "8am"
    m_clk = re.fullmatch(r"(\d{1,2})(?::(\d{2}))?(?::(\d{2}))?\s*(am|pm)?", raw.lower())
    if m_clk and (m_clk.group(2) is not None or m_clk.group(4) is not None):
        hh = int(m_clk.group(1))
        mm = int(m_clk.group(2) or 0)
        ss = int(m_clk.group(3) or 0)
        ampm = m_clk.group(4)
        if ampm:
            if hh < 1 or hh > 12:
                raise ValueError(f"Invalid 12-hour clock time: {raw!r}")
            if ampm == "pm" and hh != 12:
                hh += 12
            elif ampm == "am" and hh == 12:
                hh = 0
        if hh > 23 or mm > 59 or ss > 59:
            raise ValueError(f"Invalid clock time: {raw!r}")
        cand = now_dt.replace(hour=hh, minute=mm, second=ss, microsecond=0)
        if cand.timestamp() <= now_ts + 5:
            cand = cand + timedelta(days=1)
        return cand.timestamp()

    # ISO-8601 datetime ("2026-12-15T08:00:00-05:00", "2026-12-15 08:00", "...Z")
    iso_raw = raw[:-1] + "+00:00" if raw.endswith(("Z", "z")) else raw
    try:
        dt = datetime.fromisoformat(iso_raw)
    except ValueError as exc:
        raise ValueError(
            f"Unrecognized time format {raw!r}. Use ISO-8601 (e.g. '2026-12-15T08:00:00-05:00'), "
            f"clock time ('7:45 AM', '08:00'), or relative ('30m', '2h')."
        ) from exc
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=tz)
    return dt.timestamp()


def format_local_time(ts: float) -> str:
    dt = datetime.fromtimestamp(ts, tz=_local_tz())
    now_dt = datetime.now(tz=_local_tz())
    hour = dt.strftime("%I").lstrip("0") or "12"
    hm = f"{hour}:{dt.strftime('%M %p %Z')}".strip()
    if dt.date() == now_dt.date():
        return hm
    if dt.date() == (now_dt + timedelta(days=1)).date():
        return f"Tomorrow {hm}"
    return f"{dt.strftime('%b')} {dt.day}, {hm}"


def format_relative_delta(ts: float, now: Optional[float] = None) -> str:
    now_ts = time.time() if now is None else float(now)
    secs = max(0, int(round(ts - now_ts)))
    if secs < 60:
        return f"in {secs}s"
    mins = secs // 60
    if mins < 60:
        return f"in {mins}m"
    hours = mins // 60
    rem_mins = mins % 60
    if hours < 24:
        return f"in {hours}h {rem_mins}m" if rem_mins else f"in {hours}h"
    days = hours // 24
    rem_hours = hours % 24
    return f"in {days}d {rem_hours}h" if rem_hours else f"in {days}d"


class WakeupStore:
    """Durable SQLite store for self-scheduled session wakeups."""

    def __init__(self, db_path: Path) -> None:
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._init_db()

    @contextlib.contextmanager
    def _connect(self):
        conn = sqlite3.connect(str(self.db_path), timeout=5.0)
        conn.row_factory = sqlite3.Row
        try:
            conn.execute("PRAGMA journal_mode=WAL")
            conn.execute("PRAGMA synchronous=NORMAL")
            conn.execute("PRAGMA busy_timeout=5000")
            with conn:
                yield conn
        finally:
            conn.close()

    def _init_db(self) -> None:
        with self._connect() as conn:
            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS session_wakeups (
                    id TEXT PRIMARY KEY,
                    session_id TEXT NOT NULL,
                    session_key TEXT NOT NULL DEFAULT '',
                    surface TEXT NOT NULL DEFAULT '',
                    fire_at REAL NOT NULL,
                    reason TEXT NOT NULL,
                    cancel_on_user_reply INTEGER NOT NULL DEFAULT 0,
                    cancel_on_reply_after REAL,
                    every_minutes REAL,
                    until_at REAL,
                    retry_count INTEGER NOT NULL DEFAULT 0,
                    max_retries INTEGER NOT NULL DEFAULT 2,
                    hop_count INTEGER NOT NULL DEFAULT 0,
                    max_hops INTEGER NOT NULL DEFAULT 15,
                    status TEXT NOT NULL DEFAULT 'pending',
                    created_at REAL NOT NULL,
                    fired_at REAL,
                    cancelled_at REAL,
                    cancel_reason TEXT
                );
                CREATE INDEX IF NOT EXISTS idx_wakeups_status_fire
                    ON session_wakeups(status, fire_at);
                CREATE INDEX IF NOT EXISTS idx_wakeups_session_status
                    ON session_wakeups(session_id, status, fire_at);
                CREATE INDEX IF NOT EXISTS idx_wakeups_session_key_status
                    ON session_wakeups(session_key, status, fire_at);

                CREATE TABLE IF NOT EXISTS session_wakeup_chain (
                    session_id TEXT PRIMARY KEY,
                    last_hop INTEGER NOT NULL DEFAULT 0,
                    last_fired_at REAL NOT NULL DEFAULT 0
                );
                """
            )
            cols = {
                r["name"]
                for r in conn.execute("PRAGMA table_info(session_wakeups)").fetchall()
            }
            if "session_key" not in cols:
                conn.execute("ALTER TABLE session_wakeups ADD COLUMN session_key TEXT NOT NULL DEFAULT ''")
            if "surface" not in cols:
                conn.execute("ALTER TABLE session_wakeups ADD COLUMN surface TEXT NOT NULL DEFAULT ''")
            if "cancel_on_reply_after" not in cols:
                conn.execute("ALTER TABLE session_wakeups ADD COLUMN cancel_on_reply_after REAL")
            if "every_minutes" not in cols:
                conn.execute("ALTER TABLE session_wakeups ADD COLUMN every_minutes REAL")
            if "until_at" not in cols:
                conn.execute("ALTER TABLE session_wakeups ADD COLUMN until_at REAL")
            if "retry_count" not in cols:
                conn.execute("ALTER TABLE session_wakeups ADD COLUMN retry_count INTEGER NOT NULL DEFAULT 0")
            if "max_retries" not in cols:
                conn.execute("ALTER TABLE session_wakeups ADD COLUMN max_retries INTEGER NOT NULL DEFAULT 2")
            # Recover any row stuck in 'firing' across an unexpected crash
            conn.execute("UPDATE session_wakeups SET status = 'pending' WHERE status = 'firing'")

    @staticmethod
    def _row_to_dict(row: sqlite3.Row) -> Dict[str, Any]:
        fire_at = float(row["fire_at"])
        cancel_after = row["cancel_on_reply_after"]
        cancel_after_f = float(cancel_after) if cancel_after is not None else None
        every_mins = row["every_minutes"]
        every_mins_f = float(every_mins) if every_mins is not None else None
        until_at = row["until_at"]
        until_at_f = float(until_at) if until_at is not None else None
        return {
            "id": str(row["id"]),
            "sessionId": str(row["session_id"]),
            "sessionKey": str(row["session_key"] or ""),
            "surface": str(row["surface"] or ""),
            "fireAt": fire_at,
            "fireAtLocal": format_local_time(fire_at),
            "reason": str(row["reason"]),
            "cancelOnUserReply": bool(row["cancel_on_user_reply"]),
            "cancelOnReplyAfter": cancel_after_f,
            "cancelOnReplyAfterLocal": format_local_time(cancel_after_f) if cancel_after_f is not None else None,
            "everyMinutes": every_mins_f,
            "untilAt": until_at_f,
            "untilAtLocal": format_local_time(until_at_f) if until_at_f is not None else None,
            "retryCount": int(row["retry_count"] or 0),
            "maxRetries": int(row["max_retries"] if row["max_retries"] is not None else DEFAULT_MAX_RETRIES),
            "hopCount": int(row["hop_count"]),
            "maxHops": int(row["max_hops"]),
            "status": str(row["status"]),
            "createdAt": float(row["created_at"]),
            "firedAt": float(row["fired_at"]) if row["fired_at"] is not None else None,
            "cancelledAt": float(row["cancelled_at"]) if row["cancelled_at"] is not None else None,
            "cancelReason": row["cancel_reason"],
        }

    def schedule(
        self,
        *,
        session_id: str,
        fire_at: float,
        reason: str,
        session_key: str = "",
        surface: str = "",
        cancel_on_user_reply: bool = False,
        cancel_on_reply_after: Optional[float] = None,
        every_minutes: Optional[float] = None,
        until_at: Optional[float] = None,
        max_hops: int = DEFAULT_MAX_HOPS,
        now: Optional[float] = None,
    ) -> Dict[str, Any]:
        sid = session_id.strip()
        skey = session_key.strip()
        clean_reason = " ".join(reason.strip().split())
        if not sid:
            raise ValueError("session_id is required")
        if not clean_reason:
            raise ValueError("reason is required")
        if len(clean_reason) > 500:
            clean_reason = clean_reason[:497] + "..."

        now_ts = time.time() if now is None else float(now)
        delay = fire_at - now_ts
        if delay < MIN_DELAY_SECONDS:
            raise ValueError(
                f"Wakeup time must be at least {int(MIN_DELAY_SECONDS)} seconds in the future."
            )
        if delay > MAX_DELAY_SECONDS:
            raise ValueError("Wakeup time cannot be more than 30 days in the future.")

        if cancel_on_reply_after is not None:
            cancel_on_reply_after = float(cancel_on_reply_after)
            if cancel_on_reply_after >= fire_at:
                raise ValueError("cancel_on_reply_after must be earlier than the wakeup fire time.")
            cancel_on_user_reply = True

        if every_minutes is not None:
            every_minutes = float(every_minutes)
            if every_minutes < MIN_INTERVAL_MINUTES or every_minutes > MAX_INTERVAL_MINUTES:
                raise ValueError(
                    f"every_minutes must be between {int(MIN_INTERVAL_MINUTES)} and {int(MAX_INTERVAL_MINUTES)}."
                )

        if until_at is not None:
            until_at = float(until_at)
            if until_at <= fire_at:
                raise ValueError("until must be later than the first wakeup fire time.")
            if (until_at - now_ts) > MAX_DELAY_SECONDS:
                raise ValueError("until cannot be more than 30 days in the future.")

        clamped_max_hops = max(1, min(int(max_hops or DEFAULT_MAX_HOPS), MAX_ALLOWED_HOPS))
        wid = f"wk_{uuid.uuid4().hex[:8]}"

        with self._connect() as conn:
            pending_count = conn.execute(
                "SELECT COUNT(*) FROM session_wakeups WHERE session_id = ? AND status = 'pending'",
                (sid,),
            ).fetchone()[0]
            if pending_count >= MAX_PENDING_PER_SESSION:
                raise ValueError(
                    f"Too many pending wakeups ({pending_count}) for this session. Cancel one first."
                )

            chain_row = conn.execute(
                "SELECT last_hop, last_fired_at FROM session_wakeup_chain WHERE session_id = ?",
                (sid,),
            ).fetchone()
            hop_count = 0
            if chain_row is not None:
                last_hop = int(chain_row["last_hop"])
                last_fired_at = float(chain_row["last_fired_at"])
                if last_hop > 0 and (now_ts - last_fired_at) <= _CHAIN_WINDOW_SECONDS:
                    hop_count = last_hop
            effective_cap = clamped_max_hops
            if hop_count > 0 and delay < RAPID_CHAIN_DELAY_SECONDS:
                effective_cap = min(effective_cap, RAPID_CHAIN_MAX_HOPS)
            if hop_count >= effective_cap:
                if hop_count > 0 and delay < RAPID_CHAIN_DELAY_SECONDS and effective_cap < clamped_max_hops:
                    raise ValueError(
                        f"Rapid self-wakeup loop limit reached ({hop_count}/{effective_cap} for <10m intervals). "
                        "Use a >=10m interval or wait for the user to reply."
                    )
                raise ValueError(
                    f"Self-wakeup hop limit reached ({hop_count}/{effective_cap}). "
                    "Wait for the user to reply before scheduling another self-wakeup."
                )

            conn.execute(
                """
                INSERT INTO session_wakeups (
                    id, session_id, session_key, surface, fire_at, reason,
                    cancel_on_user_reply, cancel_on_reply_after,
                    every_minutes, until_at, retry_count, max_retries,
                    hop_count, max_hops, status, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, ?, ?, ?, 'pending', ?)
                """,
                (
                    wid,
                    sid,
                    skey,
                    surface.strip(),
                    float(fire_at),
                    clean_reason,
                    1 if cancel_on_user_reply else 0,
                    cancel_on_reply_after,
                    every_minutes,
                    until_at,
                    DEFAULT_MAX_RETRIES,
                    hop_count + 1,
                    clamped_max_hops,
                    now_ts,
                ),
            )
            row = conn.execute("SELECT * FROM session_wakeups WHERE id = ?", (wid,)).fetchone()
            return self._row_to_dict(row)

    def list_wakeups(
        self,
        session_id: Optional[str] = None,
        *,
        include_history: bool = False,
        limit: int = 50,
    ) -> List[Dict[str, Any]]:
        with self._connect() as conn:
            if session_id:
                sid = session_id.strip()
                if include_history:
                    rows = conn.execute(
                        """
                        SELECT * FROM session_wakeups
                        WHERE session_id = ? OR session_key = ?
                        ORDER BY CASE status WHEN 'pending' THEN 0 WHEN 'firing' THEN 1 ELSE 2 END,
                                 fire_at ASC
                        LIMIT ?
                        """,
                        (sid, sid, limit),
                    ).fetchall()
                else:
                    rows = conn.execute(
                        """
                        SELECT * FROM session_wakeups
                        WHERE (session_id = ? OR session_key = ?) AND status = 'pending'
                        ORDER BY fire_at ASC
                        LIMIT ?
                        """,
                        (sid, sid, limit),
                    ).fetchall()
            else:
                if include_history:
                    rows = conn.execute(
                        """
                        SELECT * FROM session_wakeups
                        ORDER BY CASE status WHEN 'pending' THEN 0 WHEN 'firing' THEN 1 ELSE 2 END,
                                 fire_at ASC
                        LIMIT ?
                        """,
                        (limit,),
                    ).fetchall()
                else:
                    rows = conn.execute(
                        """
                        SELECT * FROM session_wakeups
                        WHERE status = 'pending'
                        ORDER BY fire_at ASC
                        LIMIT ?
                        """,
                        (limit,),
                    ).fetchall()
            return [self._row_to_dict(r) for r in rows]

    def get(self, wakeup_id: str) -> Optional[Dict[str, Any]]:
        with self._connect() as conn:
            row = conn.execute(
                "SELECT * FROM session_wakeups WHERE id = ?", (wakeup_id.strip(),)
            ).fetchone()
            return self._row_to_dict(row) if row else None

    def update(
        self,
        wakeup_id: str,
        *,
        session_id: Optional[str] = None,
        fire_at: Optional[float] = None,
        reason: Optional[str] = None,
        cancel_on_user_reply: Optional[bool] = None,
        cancel_on_reply_after: Optional[float] = None,
        clear_cancel_window: bool = False,
        every_minutes: Optional[float] = None,
        clear_interval: bool = False,
        until_at: Optional[float] = None,
        clear_until: bool = False,
        max_hops: Optional[int] = None,
        now: Optional[float] = None,
    ) -> Optional[Dict[str, Any]]:
        wid = wakeup_id.strip()
        if not wid:
            raise ValueError("wakeup_id is required")
        now_ts = time.time() if now is None else float(now)
        with self._connect() as conn:
            row = conn.execute(
                "SELECT * FROM session_wakeups WHERE id = ? AND status = 'pending'",
                (wid,),
            ).fetchone()
            if row is None:
                return None
            if session_id:
                sid = session_id.strip()
                if str(row["session_id"]) != sid and str(row["session_key"] or "") != sid:
                    raise ValueError(f"Wakeup {wid} belongs to a different session.")

            new_fire_at = float(row["fire_at"])
            if fire_at is not None:
                new_fire_at = float(fire_at)
                delay = new_fire_at - now_ts
                if delay < MIN_DELAY_SECONDS:
                    raise ValueError(
                        f"Wakeup time must be at least {int(MIN_DELAY_SECONDS)} seconds in the future."
                    )
                if delay > MAX_DELAY_SECONDS:
                    raise ValueError("Wakeup time cannot be more than 30 days in the future.")

            new_reason = str(row["reason"])
            if reason is not None:
                clean_reason = " ".join(reason.strip().split())
                if not clean_reason:
                    raise ValueError("reason cannot be empty")
                if len(clean_reason) > 500:
                    clean_reason = clean_reason[:497] + "..."
                new_reason = clean_reason

            new_cancel_on_reply = bool(row["cancel_on_user_reply"])
            new_cancel_after: Optional[float] = (
                float(row["cancel_on_reply_after"])
                if row["cancel_on_reply_after"] is not None
                else None
            )
            if clear_cancel_window:
                new_cancel_after = None
            if cancel_on_user_reply is not None:
                new_cancel_on_reply = bool(cancel_on_user_reply)
                if not new_cancel_on_reply and cancel_on_reply_after is None:
                    new_cancel_after = None
            if cancel_on_reply_after is not None:
                new_cancel_after = float(cancel_on_reply_after)
                new_cancel_on_reply = True
            if new_cancel_after is not None and new_cancel_after >= new_fire_at:
                raise ValueError("cancel_on_reply_after must be earlier than the wakeup fire time.")

            new_every: Optional[float] = (
                float(row["every_minutes"]) if row["every_minutes"] is not None else None
            )
            if clear_interval:
                new_every = None
            elif every_minutes is not None:
                val = float(every_minutes)
                if val <= 0:
                    new_every = None
                elif val < MIN_INTERVAL_MINUTES or val > MAX_INTERVAL_MINUTES:
                    raise ValueError(
                        f"every_minutes must be between {int(MIN_INTERVAL_MINUTES)} and {int(MAX_INTERVAL_MINUTES)}."
                    )
                else:
                    new_every = val

            new_until: Optional[float] = (
                float(row["until_at"]) if row["until_at"] is not None else None
            )
            if clear_until:
                new_until = None
            elif until_at is not None:
                new_until = float(until_at)
                if (new_until - now_ts) > MAX_DELAY_SECONDS:
                    raise ValueError("until cannot be more than 30 days in the future.")
            if new_until is not None and new_until <= new_fire_at:
                raise ValueError("until must be later than the wakeup fire time.")

            new_max_hops = int(row["max_hops"])
            if max_hops is not None:
                new_max_hops = max(1, min(int(max_hops), MAX_ALLOWED_HOPS))

            conn.execute(
                """
                UPDATE session_wakeups
                SET fire_at = ?, reason = ?, cancel_on_user_reply = ?,
                    cancel_on_reply_after = ?, every_minutes = ?, until_at = ?,
                    max_hops = ?
                WHERE id = ? AND status = 'pending'
                """,
                (
                    new_fire_at,
                    new_reason,
                    1 if new_cancel_on_reply else 0,
                    new_cancel_after,
                    new_every,
                    new_until,
                    new_max_hops,
                    wid,
                ),
            )
            updated = conn.execute("SELECT * FROM session_wakeups WHERE id = ?", (wid,)).fetchone()
            return self._row_to_dict(updated) if updated else None

    def cancel(self, wakeup_id: str, reason: str = "cancelled") -> Optional[Dict[str, Any]]:
        wid = wakeup_id.strip()
        now = time.time()
        with self._connect() as conn:
            cur = conn.execute(
                """
                UPDATE session_wakeups
                SET status = 'cancelled', cancelled_at = ?, cancel_reason = ?
                WHERE id = ? AND status = 'pending'
                """,
                (now, reason, wid),
            )
            if cur.rowcount == 0:
                return None
            row = conn.execute("SELECT * FROM session_wakeups WHERE id = ?", (wid,)).fetchone()
            return self._row_to_dict(row) if row else None

    def cancel_all_for_session(self, session_id: str, reason: str = "cancelled") -> int:
        sid = session_id.strip()
        if not sid:
            return 0
        now = time.time()
        with self._connect() as conn:
            cur = conn.execute(
                """
                UPDATE session_wakeups
                SET status = 'cancelled', cancelled_at = ?, cancel_reason = ?
                WHERE (session_id = ? OR session_key = ?) AND status = 'pending'
                """,
                (now, reason, sid, sid),
            )
            return cur.rowcount

    def on_user_reply(
        self, session_identifier: str, now: Optional[float] = None
    ) -> Tuple[int, List[Dict[str, Any]]]:
        """Reset self-wakeup hop chain for `session_identifier` and cancel eligible `cancel_on_user_reply` timers."""
        sid = session_identifier.strip()
        if not sid:
            return 0, []
        now_ts = time.time() if now is None else float(now)
        with self._connect() as conn:
            # Clear chain records matching either session_id or any session_id tied to this session_key
            linked_ids = [
                str(r[0])
                for r in conn.execute(
                    "SELECT DISTINCT session_id FROM session_wakeups WHERE session_id = ? OR session_key = ?",
                    (sid, sid),
                ).fetchall()
            ]
            for lid in set(linked_ids) | {sid}:
                conn.execute("DELETE FROM session_wakeup_chain WHERE session_id = ?", (lid,))

            cur = conn.execute(
                """
                UPDATE session_wakeups
                SET status = 'cancelled', cancelled_at = ?, cancel_reason = 'user_replied'
                WHERE (session_id = ? OR session_key = ?)
                  AND status = 'pending'
                  AND cancel_on_user_reply = 1
                  AND (cancel_on_reply_after IS NULL OR cancel_on_reply_after <= ?)
                """,
                (now_ts, sid, sid, now_ts),
            )
            cancelled = cur.rowcount
            remaining = conn.execute(
                """
                SELECT * FROM session_wakeups
                WHERE (session_id = ? OR session_key = ?) AND status = 'pending'
                ORDER BY fire_at ASC
                """,
                (sid, sid),
            ).fetchall()
            return cancelled, [self._row_to_dict(r) for r in remaining]

    def next_fire_at(self) -> Optional[float]:
        with self._connect() as conn:
            row = conn.execute(
                "SELECT MIN(fire_at) AS next_at FROM session_wakeups WHERE status = 'pending'"
            ).fetchone()
            if row and row["next_at"] is not None:
                return float(row["next_at"])
            return None

    def claim_due(
        self, now: Optional[float] = None, grace_seconds: float = DEFAULT_GRACE_SECONDS
    ) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]]]:
        """Atomically expire stale missed wakeups and claim due wakeups as 'firing'."""
        now_ts = time.time() if now is None else float(now)
        cutoff = now_ts - float(grace_seconds)
        with self._connect() as conn:
            conn.execute("BEGIN IMMEDIATE")
            missed_rows = conn.execute(
                """
                SELECT * FROM session_wakeups
                WHERE status = 'pending' AND fire_at < ?
                ORDER BY fire_at ASC
                """,
                (cutoff,),
            ).fetchall()
            if missed_rows:
                conn.execute(
                    """
                    UPDATE session_wakeups
                    SET status = 'missed', cancelled_at = ?, cancel_reason = 'missed_downtime'
                    WHERE status = 'pending' AND fire_at < ?
                    """,
                    (now_ts, cutoff),
                )

            due_rows = conn.execute(
                """
                SELECT * FROM session_wakeups
                WHERE status = 'pending' AND fire_at <= ?
                ORDER BY fire_at ASC
                """,
                (now_ts,),
            ).fetchall()
            if due_rows:
                ids = [str(r["id"]) for r in due_rows]
                placeholders = ",".join("?" for _ in ids)
                conn.execute(
                    f"UPDATE session_wakeups SET status = 'firing' WHERE id IN ({placeholders})",
                    ids,
                )
            conn.commit()
            return (
                [self._row_to_dict(r) for r in due_rows],
                [self._row_to_dict(r) for r in missed_rows],
            )

    def mark_fired(
        self, wakeup_id: str, session_id: str, hop_count: int, now: Optional[float] = None
    ) -> Optional[Dict[str, Any]]:
        """Mark wakeup fired, update hop chain, and auto-rearm next tick if `every_minutes` is set."""
        now_ts = time.time() if now is None else float(now)
        with self._connect() as conn:
            row = conn.execute(
                "SELECT * FROM session_wakeups WHERE id = ?", (wakeup_id,)
            ).fetchone()
            conn.execute(
                "UPDATE session_wakeups SET status = 'fired', fired_at = ? WHERE id = ?",
                (now_ts, wakeup_id),
            )
            conn.execute(
                """
                INSERT INTO session_wakeup_chain (session_id, last_hop, last_fired_at)
                VALUES (?, ?, ?)
                ON CONFLICT(session_id) DO UPDATE SET
                    last_hop = excluded.last_hop,
                    last_fired_at = excluded.last_fired_at
                """,
                (session_id, int(hop_count), now_ts),
            )
            if row is None or row["every_minutes"] is None:
                return None

            every_mins = float(row["every_minutes"])
            if every_mins < MIN_INTERVAL_MINUTES:
                return None
            max_hops = int(row["max_hops"] or DEFAULT_MAX_HOPS)
            effective_cap = (
                min(max_hops, RAPID_CHAIN_MAX_HOPS)
                if every_mins * 60.0 < RAPID_CHAIN_DELAY_SECONDS
                else max_hops
            )
            cur_hop = int(hop_count)
            if cur_hop >= effective_cap:
                return None

            interval_sec = every_mins * 60.0
            # Anchor next tick to previous fire_at to avoid clock drift, while always staying in the future
            next_fire = float(row["fire_at"]) + interval_sec
            while next_fire <= now_ts + MIN_DELAY_SECONDS:
                next_fire += interval_sec

            until_at = float(row["until_at"]) if row["until_at"] is not None else None
            if until_at is not None and next_fire > until_at:
                return None

            pending_count = conn.execute(
                "SELECT COUNT(*) FROM session_wakeups WHERE session_id = ? AND status = 'pending'",
                (session_id,),
            ).fetchone()[0]
            if pending_count >= MAX_PENDING_PER_SESSION:
                return None

            cancel_after = (
                float(row["cancel_on_reply_after"])
                if row["cancel_on_reply_after"] is not None
                else None
            )
            if cancel_after is not None and cancel_after >= next_fire:
                cancel_after = None

            next_id = f"wk_{uuid.uuid4().hex[:8]}"
            conn.execute(
                """
                INSERT INTO session_wakeups (
                    id, session_id, session_key, surface, fire_at, reason,
                    cancel_on_user_reply, cancel_on_reply_after,
                    every_minutes, until_at, retry_count, max_retries,
                    hop_count, max_hops, status, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, ?, ?, ?, 'pending', ?)
                """,
                (
                    next_id,
                    session_id,
                    str(row["session_key"] or ""),
                    str(row["surface"] or ""),
                    next_fire,
                    str(row["reason"]),
                    int(row["cancel_on_user_reply"] or 0),
                    cancel_after,
                    every_mins,
                    until_at,
                    int(row["max_retries"] if row["max_retries"] is not None else DEFAULT_MAX_RETRIES),
                    cur_hop + 1,
                    max_hops,
                    now_ts,
                ),
            )
            next_row = conn.execute("SELECT * FROM session_wakeups WHERE id = ?", (next_id,)).fetchone()
            return self._row_to_dict(next_row) if next_row else None

    def schedule_retry(self, wakeup_id: str, error: str) -> Optional[Dict[str, Any]]:
        """Re-arm a failed wakeup with backoff if retries remain; returns updated item or None if exhausted."""
        now = time.time()
        with self._connect() as conn:
            row = conn.execute("SELECT * FROM session_wakeups WHERE id = ?", (wakeup_id,)).fetchone()
            if row is None:
                return None
            retry_count = int(row["retry_count"] or 0)
            max_retries = int(row["max_retries"] if row["max_retries"] is not None else DEFAULT_MAX_RETRIES)
            if retry_count >= max_retries:
                conn.execute(
                    """
                    UPDATE session_wakeups
                    SET status = 'missed', cancelled_at = ?, cancel_reason = ?
                    WHERE id = ?
                    """,
                    (now, f"error: {error[:160]}", wakeup_id),
                )
                return None
            backoff = RETRY_BACKOFF_SECONDS[min(retry_count, len(RETRY_BACKOFF_SECONDS) - 1)]
            next_fire = now + backoff
            conn.execute(
                """
                UPDATE session_wakeups
                SET status = 'pending', fire_at = ?, retry_count = ?, cancel_reason = ?
                WHERE id = ?
                """,
                (next_fire, retry_count + 1, f"retry {retry_count + 1}: {error[:120]}", wakeup_id),
            )
            updated = conn.execute("SELECT * FROM session_wakeups WHERE id = ?", (wakeup_id,)).fetchone()
            return self._row_to_dict(updated) if updated else None


class WakeupScheduler:
    """Event-driven background thread scheduler backed by WakeupStore.

    Uses a single ``threading.Event`` sleeper pointed at the earliest pending ``fire_at``
    so idle CPU usage is zero and the scheduler works identically across Gateway, TUI,
    Desktop, and CLI hosts regardless of whether an asyncio loop is active at load time.
    """

    def __init__(
        self,
        store: WakeupStore,
        on_fire: Callable[[Dict[str, Any]], bool],
        *,
        grace_seconds: float = DEFAULT_GRACE_SECONDS,
    ) -> None:
        self.store = store
        self._on_fire = on_fire
        self._grace_seconds = float(grace_seconds)
        self._poke = threading.Event()
        self._stop = threading.Event()
        self._lock = threading.Lock()
        self._thread: Optional[threading.Thread] = None

    def start(self) -> None:
        with self._lock:
            if self._thread is not None and self._thread.is_alive():
                return
            self._stop.clear()
            self._thread = threading.Thread(
                target=self._loop,
                name="hermes-session-wakeup",
                daemon=True,
            )
            self._thread.start()
            self._poke.set()
            logger.info("Session wakeup scheduler started (db=%s)", self.store.db_path)

    def stop(self) -> None:
        with self._lock:
            self._stop.set()
            self._poke.set()
            thread = self._thread
            self._thread = None
        if thread is not None and thread.is_alive() and thread is not threading.current_thread():
            thread.join(timeout=2.0)

    def poke(self) -> None:
        self._poke.set()

    @property
    def is_running(self) -> bool:
        t = self._thread
        return t is not None and t.is_alive() and not self._stop.is_set()

    def _loop(self) -> None:
        while not self._stop.is_set():
            try:
                claimed, missed = self.store.claim_due(grace_seconds=self._grace_seconds)
                for m in missed:
                    logger.info(
                        "Expired missed wakeup %s for session %s (was due %s)",
                        m["id"],
                        m["sessionId"],
                        m["fireAtLocal"],
                    )
                for item in claimed:
                    try:
                        ok = bool(self._on_fire(item))
                        if not ok:
                            raise RuntimeError(
                                "Hermes refused message injection (check plugins.entries.session-wakeup.allow_gateway_injection: true and ensure the host/session is active)"
                            )
                        next_item = self.store.mark_fired(
                            item["id"], item["sessionId"], item["hopCount"]
                        )
                        logger.info(
                            "Fired wakeup %s for session %s (hop %d/%d)%s: %s",
                            item["id"],
                            item["sessionId"],
                            item["hopCount"],
                            item["maxHops"],
                            f" -> rearmed {next_item['id']} at {next_item['fireAtLocal']}" if next_item else "",
                            item["reason"],
                        )
                    except Exception as exc:
                        retried = self.store.schedule_retry(item["id"], str(exc))
                        if retried is not None:
                            logger.warning(
                                "Failed to fire wakeup %s (retry %d/%d scheduled for %s): %s",
                                item["id"],
                                retried["retryCount"],
                                retried["maxRetries"],
                                retried["fireAtLocal"],
                                exc,
                            )
                        else:
                            logger.warning("Wakeup %s failed permanently after retries: %s", item["id"], exc)

                self._poke.clear()
                if self._stop.is_set():
                    break
                next_at = self.store.next_fire_at()
                if next_at is None:
                    # Zero polling while idle: wait until a wakeup is added or plugin unloads
                    self._poke.wait()
                else:
                    delay = max(0.0, next_at - time.time())
                    if delay == 0:
                        continue
                    # Cap wait at 60s to tolerate wall-clock / NTP adjustments cleanly
                    self._poke.wait(timeout=min(delay, 60.0))
            except Exception:
                logger.exception("Session wakeup scheduler loop error")
                self._stop.wait(timeout=5.0)


def build_wakeup_prompt(item: Dict[str, Any]) -> str:
    """Format the internal wake prompt injected into the originating session."""
    remaining = max(0, int(item["maxHops"]) - int(item["hopCount"]))
    every = item.get("everyMinutes")
    if every is not None:
        every_lbl = f"{int(every)}m" if float(every).is_integer() else f"{every:g}m"
        if every >= 60 and every % 60 == 0:
            every_lbl = f"{int(every // 60)}h"
        until_part = f" until {item['untilAtLocal']}" if item.get("untilAtLocal") else ""
        hop_note = (
            f"This is an auto-rearming interval watch (every {every_lbl}{until_part}, {remaining} hop(s) left). "
            "Do NOT manually reschedule the next tick; if your goal is complete or the condition is met, "
            "call session_wakeup(action='list') and cancel the upcoming tick (or wakeup_id='all') to stop the watch."
            if remaining > 0
            else f"This is the final tick of this interval watch (every {every_lbl}{until_part}); it will not auto-rearm again."
        )
    else:
        hop_note = (
            f"You have {remaining} self-wakeup hop(s) left in this chain before requiring a user reply."
            if remaining > 0
            else "This is the final self-wakeup hop in this chain; do not schedule another self-wakeup until the user replies."
        )
    return (
        f"{WAKEUP_PROMPT_PREFIX} {item['id']} | scheduled for {item['fireAtLocal']} | hop {item['hopCount']}/{item['maxHops']}]\n"
        f"Reason: {item['reason']}\n\n"
        f"You scheduled this wakeup for yourself in this session. Carry out what you planned now and report concisely to the user. {hop_note}"
    )
