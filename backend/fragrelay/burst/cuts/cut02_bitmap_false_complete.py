"""Cut 02: a bitmap that lies about completeness must not promote.

The guard is the same-source verdict in ``bitmap.snapshot``: the claimed mask
is intersected with the actual ingress rows.  A full mask with a missing
ingress row stays a draft and the formal registry must not grow.

Payload: ``{"session_key": "..."}``.
"""

from __future__ import annotations

from typing import Any

from backend.fragrelay import db
from backend.fragrelay.burst import bitmap
from backend.fragrelay.relay import promoter


def _formal_count(conn, message_uid: str) -> int:
    row = db.fetch_one(conn, "SELECT COUNT(*) AS c FROM formal_messages WHERE message_uid=?", (message_uid,))
    return int(row["c"]) if row else 0


def handle(payload: dict[str, Any]) -> dict[str, Any]:
    session_key = str(payload.get("session_key", "")).strip()
    if not session_key:
        return {"status": "error", "cut": "cut02_bitmap_false_complete", "detail": "缺少 session_key"}

    with db.transaction(immediate=True) as conn:
        sess = db.fetch_one(conn, "SELECT * FROM burst_sessions WHERE session_key=?", (session_key,))
        if not sess:
            return {"status": "error", "cut": "cut02_bitmap_false_complete", "detail": "会话不存在"}
        sid = int(sess["id"])
        snap = bitmap.session_verdict(conn, sid)
        before = _formal_count(conn, sess["message_uid"])
        # Try to promote; the verified snapshot must veto any lying mask.
        promoter.try_promote_session(conn, sid)
        after = _formal_count(conn, sess["message_uid"])

    lying = snap["mask_full"] and not snap["is_complete"]
    return {
        "status": "guarded" if lying else ("complete" if snap["is_complete"] else "incomplete"),
        "cut": "cut02_bitmap_false_complete",
        "session_key": session_key,
        "mask_full": snap["mask_full"],
        "mask_only_missing": snap.get("mask_only_missing", []),
        "is_complete": snap["is_complete"],
        "ingress_count": snap["ingress_count"],
        "missing": snap["missing"],
        "light": snap["light"],
        "formal_before": before,
        "formal_after": after,
        "formal_delta": after - before,
        "promotion_permitted": snap["promotion_permitted"],
        "source": snap["source"],
    }
