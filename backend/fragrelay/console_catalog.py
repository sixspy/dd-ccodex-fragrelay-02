"""Human-readable catalog strings for mesh console boards."""

from __future__ import annotations

from typing import Any

from backend.fragrelay import db
from backend.fragrelay.burst import bitmap
from backend.fragrelay.coldfrag.store import DRAFT_REASON
from backend.fragrelay.mesh import gateway_registry
from backend.fragrelay.relay import journal_reader


def build_home_snapshot() -> dict[str, Any]:
    with db.transaction() as conn:
        formal = db.fetch_one(conn, "SELECT COUNT(*) AS c FROM formal_messages")
        open_s = db.fetch_one(conn, "SELECT COUNT(*) AS c FROM burst_sessions WHERE state='open'")
        frags = db.fetch_one(conn, "SELECT COUNT(*) AS c FROM fragment_ingress")
        cold = db.fetch_one(conn, "SELECT COUNT(*) AS c FROM cold_fragments WHERE reason <> ?", (DRAFT_REASON,))
        drafts = db.fetch_one(conn, "SELECT COUNT(*) AS c FROM cold_fragments WHERE reason = ?", (DRAFT_REASON,))
        return {
            "formal_messages": int(formal["c"]) if formal else 0,
            "open_sessions": int(open_s["c"]) if open_s else 0,
            "fragments_ingress": int(frags["c"]) if frags else 0,
            "cold_fragments": int(cold["c"]) if cold else 0,
            "cold_drafts": int(drafts["c"]) if drafts else 0,
            "gateways": gateway_registry.gateway_dashboard(),
            "recent_journal": journal_reader.list_events(limit=15),
            "bitmap_board": bitmap.bitmap_summary_for_board(conn, limit=10),
            "completeness_source": bitmap.COMPLETENESS_SOURCE,
        }


def describe_session_state(session_key: str) -> dict[str, Any]:
    with db.transaction() as conn:
        sess = db.fetch_one(
            conn,
            """
            SELECT s.*, g.callsign, g.gateway_code FROM burst_sessions s
            JOIN mesh_gateways g ON g.id = s.gateway_id
            WHERE s.session_key=?
            """,
            (session_key,),
        )
        if not sess:
            return {"found": False}
        sid = int(sess["id"])
        snap = bitmap.session_verdict(conn, sid)
        formal = db.fetch_one(
            conn,
            "SELECT COUNT(*) AS c FROM formal_messages WHERE message_uid=?",
            (sess["message_uid"],),
        )
        draft = db.fetch_one(
            conn,
            "SELECT COUNT(*) AS c FROM cold_fragments WHERE session_key=? AND reason=?",
            (session_key, DRAFT_REASON),
        )
        return {
            "found": True,
            "session": db.row_to_dict(sess),
            "bitmap": snap,
            "light": snap["light"],
            "formal_count": int(formal["c"]) if formal else 0,
            "draft_in_cold": bool(draft and int(draft["c"]) > 0),
            "promotion_permitted": snap["promotion_permitted"],
            "source": snap["source"],
            "journal": journal_reader.list_events(session_id=sid, limit=20),
        }