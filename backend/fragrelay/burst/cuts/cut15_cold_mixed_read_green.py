"""Cut 15: cold residuals must not be mixed into the completeness read.

The verified snapshot only trusts ``fragment_ingress``.  A fragment that sits
in ``cold_fragments`` (stale/late/draft) is *not* a received bit, so a session
whose only "coverage" comes from the cold store stays incomplete.

Payload: ``{"session_key": "..."}``.
"""

from __future__ import annotations

from typing import Any

from backend.fragrelay import db
from backend.fragrelay.burst import bitmap
from backend.fragrelay.coldfrag import store as cold_store


def handle(payload: dict[str, Any]) -> dict[str, Any]:
    session_key = str(payload.get("session_key", "")).strip()
    if not session_key:
        return {"status": "error", "cut": "cut15_cold_mixed_read_green", "detail": "缺少 session_key"}

    with db.transaction() as conn:
        sess = db.fetch_one(conn, "SELECT * FROM burst_sessions WHERE session_key=?", (session_key,))
        if not sess:
            return {"status": "error", "cut": "cut15_cold_mixed_read_green", "detail": "会话不存在"}
        sid = int(sess["id"])
        snap = bitmap.session_verdict(conn, sid)
        cold_rows = db.fetch_all(
            conn,
            "SELECT id, seq_no FROM cold_fragments WHERE session_key=? AND reason <> ?",
            (session_key, cold_store.DRAFT_REASON),
        )
        ingress = db.fetch_all(conn, "SELECT seq_no FROM fragment_ingress WHERE session_id=?", (sid,))
        cold_seqs = sorted({int(r["seq_no"]) for r in cold_rows})
        ingress_seqs = {int(r["seq_no"]) for r in ingress}

    cold_only = sorted(seq for seq in cold_seqs if seq not in ingress_seqs)
    false_green = bool(cold_only) and snap["is_complete"]
    return {
        "status": "guarded" if not false_green else "violation",
        "cut": "cut15_cold_mixed_read_green",
        "session_key": session_key,
        "cold_seqs": cold_seqs,
        "cold_only_seqs": cold_only,
        "ingress_count": snap["ingress_count"],
        "is_complete": snap["is_complete"],
        "light": snap["light"],
        "source": snap["source"],
    }
