"""Cut 12: two gateways claiming the same session must not double-promote.

``try_promote_session`` uses ``INSERT OR IGNORE`` on the unique ``message_uid``
inside an immediate transaction, so the loser reads back the winner instead of
creating a second formal row.

Payload: ``{"session_key": "..."}``, optional ``"gateways": [a, b]``.
"""

from __future__ import annotations

import threading
from typing import Any

from backend.fragrelay import db
from backend.fragrelay.relay import promoter


def _count(conn, message_uid: str) -> int:
    row = db.fetch_one(conn, "SELECT COUNT(*) AS c FROM formal_messages WHERE message_uid=?", (message_uid,))
    return int(row["c"]) if row else 0


def handle(payload: dict[str, Any]) -> dict[str, Any]:
    session_key = str(payload.get("session_key", "")).strip()
    if not session_key:
        return {"status": "error", "cut": "cut12_dual_gateway_contention", "detail": "缺少 session_key"}

    with db.transaction() as conn:
        sess = db.fetch_one(conn, "SELECT * FROM burst_sessions WHERE session_key=?", (session_key,))
        if not sess:
            return {"status": "error", "cut": "cut12_dual_gateway_contention", "detail": "会话不存在"}
        sid = int(sess["id"])
        message_uid = sess["message_uid"]

    results: list[dict[str, Any]] = []
    barrier = threading.Barrier(3)

    def worker(worker_id: int) -> None:
        barrier.wait()
        try:
            with db.transaction(immediate=True) as conn:
                got = promoter.try_promote_session(conn, sid)
                results.append({"worker": worker_id, "formal_id": got["id"] if got else None})
        except Exception as exc:  # pragma: no cover - defensive
            results.append({"worker": worker_id, "error": repr(exc)})

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(2)]
    for t in threads:
        t.start()
    barrier.wait()
    for t in threads:
        t.join()

    with db.transaction() as conn:
        count = _count(conn, message_uid)
    double = count > 1
    return {
        "status": "guarded" if not double else "violation",
        "cut": "cut12_dual_gateway_contention",
        "session_key": session_key,
        "formal_count": count,
        "double_formal": double,
        "workers": results,
    }
