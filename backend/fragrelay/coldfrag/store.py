"""Cold storage for late or stale mesh fragments."""

from __future__ import annotations

import json
import sqlite3
from datetime import datetime, timedelta
from typing import Any

from backend.fragrelay import db

DRAFT_REASON = "缺孔草稿待补齐"


def store_residual(
    session_key: str,
    seq_no: int,
    payload_b64: str,
    gateway_code: str,
    reason: str,
    ttl_hours: int = 72,
) -> dict[str, Any]:
    expires = (datetime.utcnow() + timedelta(hours=ttl_hours)).isoformat()
    with db.transaction() as conn:
        rid = db.execute(
            conn,
            """
            INSERT INTO cold_fragments(session_key, seq_no, payload_b64, reason, gateway_code, expires_at)
            VALUES (?,?,?,?,?,?)
            """,
            (session_key, seq_no, payload_b64, reason, gateway_code, expires),
        )
        row = db.fetch_one(conn, "SELECT * FROM cold_fragments WHERE id=?", (rid,))
        return db.row_to_dict(row) or {}


def list_cold(limit: int = 80) -> list[dict[str, Any]]:
    with db.transaction() as conn:
        rows = db.fetch_all(
            conn,
            """
            SELECT * FROM cold_fragments
            WHERE reason <> ?
            ORDER BY stored_at DESC LIMIT ?
            """,
            (DRAFT_REASON, limit),
        )
        return db.rows_to_dicts(rows)


def list_drafts(limit: int = 40) -> list[dict[str, Any]]:
    with db.transaction() as conn:
        rows = db.fetch_all(
            conn,
            """
            SELECT * FROM cold_fragments
            WHERE reason = ?
            ORDER BY stored_at DESC LIMIT ?
            """,
            (DRAFT_REASON, limit),
        )
        out = []
        for row in rows:
            item = db.row_to_dict(row) or {}
            try:
                item["missing"] = json.loads(row["payload_b64"] or "{}").get("missing", [])
            except (json.JSONDecodeError, TypeError):
                item["missing"] = []
            out.append(item)
        return out


def purge_expired() -> int:
    with db.transaction() as conn:
        cur = conn.execute("DELETE FROM cold_fragments WHERE expires_at IS NOT NULL AND expires_at < datetime('now')")
        return cur.rowcount


def cold_summary() -> dict[str, Any]:
    with db.transaction() as conn:
        total = db.fetch_one(conn, "SELECT COUNT(*) AS c FROM cold_fragments WHERE reason <> ?", (DRAFT_REASON,))
        drafts = db.fetch_one(conn, "SELECT COUNT(*) AS c FROM cold_fragments WHERE reason = ?", (DRAFT_REASON,))
        reasons = db.fetch_all(
            conn,
            "SELECT reason, COUNT(*) AS c FROM cold_fragments WHERE reason <> ? GROUP BY reason ORDER BY c DESC",
            (DRAFT_REASON,),
        )
        return {
            "total": int(total["c"]) if total else 0,
            "drafts": int(drafts["c"]) if drafts else 0,
            "by_reason": db.rows_to_dicts(reasons),
        }


def lookup_session_cold(session_key: str) -> list[dict[str, Any]]:
    with db.transaction() as conn:
        rows = db.fetch_all(
            conn,
            "SELECT * FROM cold_fragments WHERE session_key=? ORDER BY seq_no",
            (session_key,),
        )
        return db.rows_to_dicts(rows)


def upsert_draft(
    conn: sqlite3.Connection,
    session_key: str,
    gateway_code: str,
    missing: list[int],
) -> None:
    """Keep exactly one draft row per session in the cold store.

    The draft records the session and the current missing-hole list; its
    ``payload_b64`` stays a JSON detail because the actual fragments live in
    ``fragment_ingress`` until the burst is confirmed complete.
    """
    detail = json.dumps({"missing": missing}, ensure_ascii=False)
    row = db.fetch_one(
        conn,
        "SELECT id FROM cold_fragments WHERE session_key=? AND reason=?",
        (session_key, DRAFT_REASON),
    )
    if row:
        db.execute(
            conn,
            "UPDATE cold_fragments SET gateway_code=?, payload_b64=?, stored_at=datetime('now') WHERE id=?",
            (gateway_code, detail, int(row["id"])),
        )
        return
    db.execute(
        conn,
        "INSERT INTO cold_fragments(session_key, seq_no, payload_b64, reason, gateway_code, expires_at) "
        "VALUES (?,?,?,?,?,NULL)",
        (session_key, -1, detail, DRAFT_REASON, gateway_code),
    )


def clear_draft(conn: sqlite3.Connection, session_key: str) -> None:
    """Remove the draft row once the burst is promoted to the formal registry."""
    db.execute(
        conn,
        "DELETE FROM cold_fragments WHERE session_key=? AND reason=?",
        (session_key, DRAFT_REASON),
    )
