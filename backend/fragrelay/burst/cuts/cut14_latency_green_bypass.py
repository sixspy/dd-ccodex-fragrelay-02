"""Cut 14: an over-threshold air sample must not yield a green completeness.

The air sampler's budget verdict gates promotion.  An over-threshold sample
inside the last-five window blocks the formal registry even if the bitmap is
verified complete.

Payload: ``{"session_key": "...", "gateway_code": "...", "sample_ms": 156.0}``.
"""

from __future__ import annotations

from typing import Any

from backend.fragrelay import db
from backend.fragrelay.airperf import sampler
from backend.fragrelay.burst import bitmap
from backend.fragrelay.relay import promoter


def _count(conn, message_uid: str) -> int:
    row = db.fetch_one(conn, "SELECT COUNT(*) AS c FROM formal_messages WHERE message_uid=?", (message_uid,))
    return int(row["c"]) if row else 0


def handle(payload: dict[str, Any]) -> dict[str, Any]:
    session_key = str(payload.get("session_key", "")).strip()
    sample_ms = float(payload.get("sample_ms", 156.0))
    gateway_code = str(payload.get("gateway_code", "")).strip()
    if not session_key or not gateway_code:
        return {"status": "error", "cut": "cut14_latency_green_bypass", "detail": "缺少 session_key 或 gateway_code"}

    with db.transaction(immediate=True) as conn:
        sess = db.fetch_one(conn, "SELECT * FROM burst_sessions WHERE session_key=?", (session_key,))
        gw = db.fetch_one(conn, "SELECT * FROM mesh_gateways WHERE gateway_code=?", (gateway_code,))
        if not sess or not gw:
            return {"status": "error", "cut": "cut14_latency_green_bypass", "detail": "会话或网关不存在"}
        sid = int(sess["id"])
        sampler.record_sample_on_conn(
            conn, int(gw["id"]), sample_ms, session_id=sid, note="cut14 越阈探针"
        )
        snap = bitmap.session_verdict(conn, sid)
        before = _count(conn, sess["message_uid"])
        budget_ok = snap["latency_within_budget"]
        promoted = promoter.try_promote_session(conn, sid) if budget_ok else None
        after = _count(conn, sess["message_uid"])

    blocked = snap["is_complete"] and not budget_ok and after == before
    return {
        "status": "guarded" if blocked else "nothing_to_guard",
        "cut": "cut14_latency_green_bypass",
        "session_key": session_key,
        "sample_ms": sample_ms,
        "within_budget": budget_ok,
        "is_complete": snap["is_complete"],
        "light": snap["light"],
        "formal_before": before,
        "formal_after": after,
        "formal_delta": after - before,
        "promotion_permitted": bool(promoted),
        "source": snap["source"],
    }
