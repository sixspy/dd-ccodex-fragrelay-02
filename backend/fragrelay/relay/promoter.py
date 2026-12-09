"""Promote complete bursts into formal message registry.

Promotion is guarded by the *verified* bitmap snapshot: the claimed mask and
the actual ingress rows must agree on every announced fragment.  A full mask
with a missing ingress row therefore stays a draft in cold storage and never
reaches the formal registry.

The insert is idempotent (``INSERT OR IGNORE`` on the unique ``message_uid``)
so two gateways contending for the same session can never produce two formal
rows: exactly one of them wins, the other reads back the winner.
"""

from __future__ import annotations

import base64
import hashlib
import sqlite3
from typing import Any

from backend.fragrelay import db
from backend.fragrelay.burst import bitmap


def _assemble_body(conn: sqlite3.Connection, session_id: int) -> tuple[str, int]:
    rows = db.fetch_all(
        conn,
        "SELECT seq_no, payload_b64 FROM fragment_ingress WHERE session_id=? ORDER BY seq_no",
        (session_id,),
    )
    parts: list[str] = []
    total_bytes = 0
    for row in rows:
        chunk = base64.b64decode(row["payload_b64"].encode()).decode("utf-8", errors="replace")
        parts.append(chunk)
        total_bytes += len(chunk.encode())
    return "".join(parts), total_bytes


def try_promote_session(conn: sqlite3.Connection, session_id: int) -> dict[str, Any] | None:
    sess = db.fetch_one(conn, "SELECT * FROM burst_sessions WHERE id=?", (session_id,))
    if not sess:
        return None
    ver = db.fetch_one(conn, "SELECT * FROM protocol_versions WHERE version_tag=?", (sess["version_tag"],))
    if not ver or not int(ver["is_promotable"]):
        return None

    # Fast path: exactly one formal row already exists for this message.
    existing = db.fetch_one(
        conn,
        "SELECT * FROM formal_messages WHERE message_uid=?",
        (sess["message_uid"],),
    )
    if existing:
        return db.row_to_dict(existing)

    snap = bitmap.session_verdict(conn, session_id)
    if not snap["is_complete"]:
        db.journal_event(
            conn,
            session_id,
            "promotion_blocked_incomplete",
            {
                "missing": snap.get("missing", []),
                "mask_full": snap.get("mask_full"),
                "ingress_count": snap.get("ingress_count"),
                "source": snap.get("source"),
            },
        )
        return None

    body, body_bytes = _assemble_body(conn, session_id)
    checksum = hashlib.sha256(body.encode("utf-8")).hexdigest()

    if not snap["latency_within_budget"]:
        db.journal_event(conn, session_id, "promotion_blocked_latency", {})
        return None

    cur = conn.execute(
        """
        INSERT OR IGNORE INTO formal_messages(
            message_uid, session_id, gateway_id, version_tag, body_text, body_bytes,
            checksum_hex, completeness_verified
        ) VALUES (?,?,?,?,?,?,?,1)
        """,
        (
            sess["message_uid"],
            session_id,
            int(sess["gateway_id"]),
            sess["version_tag"],
            body,
            body_bytes,
            checksum,
        ),
    )
    inserted = int(cur.rowcount or 0)

    row = db.fetch_one(
        conn,
        "SELECT * FROM formal_messages WHERE message_uid=?",
        (sess["message_uid"],),
    )
    if row is None:
        return None

    if inserted:
        db.execute(
            conn,
            "UPDATE burst_sessions SET state='promoted', closed_at=datetime('now') WHERE id=?",
            (session_id,),
        )
        db.journal_event(
            conn,
            session_id,
            "promoted_formal",
            {"formal_id": int(row["id"]), "source": snap.get("source")},
        )
    else:
        db.journal_event(
            conn,
            session_id,
            "promotion_idempotent_readback",
            {"formal_id": int(row["id"])},
        )
    return db.row_to_dict(row)


def list_formal_messages(limit: int = 50) -> list[dict[str, Any]]:
    with db.transaction() as conn:
        rows = db.fetch_all(
            conn,
            """
            SELECT m.*, g.gateway_code, g.callsign, s.session_key
            FROM formal_messages m
            JOIN mesh_gateways g ON g.id = m.gateway_id
            JOIN burst_sessions s ON s.id = m.session_id
            ORDER BY m.promoted_at DESC LIMIT ?
            """,
            (limit,),
        )
        return db.rows_to_dicts(rows)


def get_formal_by_uid(message_uid: str) -> dict[str, Any] | None:
    with db.transaction() as conn:
        row = db.fetch_one(conn, "SELECT * FROM formal_messages WHERE message_uid=?", (message_uid,))
        return db.row_to_dict(row)
