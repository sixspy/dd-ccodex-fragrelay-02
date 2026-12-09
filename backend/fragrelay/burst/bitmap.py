"""Completeness bitmap for burst fragment reassembly.

The bitmap is a *claim*, not proof.  A session is only complete when the
claimed mask **and** the actual ingress rows agree on every announced
fragment.  ``snapshot`` therefore cross-checks both sources and reports a
single ``is_complete`` verdict that every console surface consumes.

The implementation deliberately avoids per-bit Python loops on the hot path:
mask math uses ``int.bit_count`` and byte-wise intersection so a "missing-hole
storm" stays within the wall-clock budget.
"""

from __future__ import annotations

import math
import os
import sqlite3
from typing import Any

from backend.fragrelay import db

# The single source string echoed by every surface so operators can prove the
# bitmap board, the preview, and the formal registry all read the same verdict.
COMPLETENESS_SOURCE = "bitmap_mask+ingress_rows"


def _mask_bytes(total: int) -> int:
    return max(1, math.ceil(total / 8))


def _empty_mask(total: int) -> bytes:
    return bytes(_mask_bytes(total))


def _set_bit(mask: bytearray, seq_no: int) -> None:
    byte_index = seq_no // 8
    bit_index = seq_no % 8
    mask[byte_index] |= 1 << bit_index


def _mask_value(mask: bytes, total: int) -> int:
    """Return the integer value of the first ``total`` bits of ``mask``."""
    nbytes = _mask_bytes(total)
    raw = bytes(mask[:nbytes]).ljust(nbytes, b"\x00")
    return int.from_bytes(raw, "little") & ((1 << total) - 1)


def _count_bits(mask: bytes, total: int) -> int:
    return _mask_value(mask, total).bit_count()


def _mask_is_full(mask: bytes, total: int) -> bool:
    return _mask_value(mask, total) == (1 << total) - 1


def _missing_from_value(value: int, total: int) -> list[int]:
    missing = ((1 << total) - 1) & ~value
    out: list[int] = []
    while missing:
        lowest = missing & -missing
        out.append(lowest.bit_length() - 1)
        missing ^= lowest
    return out


def _and_masks(left: bytes, right: bytes, total: int) -> bytes:
    nbytes = _mask_bytes(total)
    left_b = bytes(left[:nbytes]).ljust(nbytes, b"\x00")
    right_b = bytes(right[:nbytes]).ljust(nbytes, b"\x00")
    return bytes(a & b for a, b in zip(left_b, right_b))


def ingress_presence_mask(conn: sqlite3.Connection, session_id: int, total: int) -> bytes:
    """Build a presence mask from the actual ``fragment_ingress`` rows."""
    presence = bytearray(_mask_bytes(total))
    rows = db.fetch_all(
        conn,
        "SELECT seq_no FROM fragment_ingress WHERE session_id=?",
        (session_id,),
    )
    for row in rows:
        seq_no = int(row["seq_no"])
        if 0 <= seq_no < total:
            _set_bit(presence, seq_no)
    return bytes(presence)


def ensure_bitmap(conn: sqlite3.Connection, session_id: int, total: int) -> None:
    row = db.fetch_one(conn, "SELECT id FROM completeness_bitmaps WHERE session_id=?", (session_id,))
    if row:
        return
    db.execute(
        conn,
        """
        INSERT INTO completeness_bitmaps(session_id, total_fragments, received_mask, received_count)
        VALUES (?,?,?,0)
        """,
        (session_id, total, sqlite3.Binary(_empty_mask(total))),
    )


def mark_received(conn: sqlite3.Connection, session_id: int, seq_no: int, total: int) -> None:
    """Paint the bitmap bit for ``seq_no``.

    This only updates the *claim* stored in ``completeness_bitmaps``.  It never
    promotes and it never makes the public ``snapshot`` verdict complete on its
    own: ingress rows must exist for every announced fragment as well.
    """
    ensure_bitmap(conn, session_id, total)
    row = db.fetch_one(conn, "SELECT * FROM completeness_bitmaps WHERE session_id=?", (session_id,))
    if not row:
        return
    mask = bytearray(row["received_mask"])
    if seq_no >= int(row["total_fragments"]):
        raise ValueError("序号超出总片数")
    if total != int(row["total_fragments"]):
        raise ValueError("总片数与位图不一致")
    _set_bit(mask, seq_no)
    received = _count_bits(bytes(mask), total)
    claim_full = 1 if _mask_is_full(bytes(mask), total) else 0
    db.execute(
        conn,
        """
        UPDATE completeness_bitmaps
        SET received_mask=?, received_count=?, claimed_complete=?, updated_at=datetime('now')
        WHERE session_id=?
        """,
        (sqlite3.Binary(bytes(mask)), received, claim_full, session_id),
    )


def snapshot(conn: sqlite3.Connection, session_id: int) -> dict[str, Any]:
    """Verification snapshot used by every public surface.

    ``is_complete`` is true only when:
      * the claimed mask has every bit set for ``0 .. total-1``, and
      * the actual ``fragment_ingress`` rows cover every ``0 .. total-1``.

    A full bitmap with a missing ingress row therefore reports
    ``is_complete == False`` with the hole listed in ``missing``.
    """
    row = db.fetch_one(conn, "SELECT * FROM completeness_bitmaps WHERE session_id=?", (session_id,))
    total = 0
    if row:
        total = int(row["total_fragments"])
    else:
        sess = db.fetch_one(conn, "SELECT total_fragments FROM burst_sessions WHERE id=?", (session_id,))
        total = int(sess["total_fragments"]) if sess else 0

    if not row:
        presence = ingress_presence_mask(conn, session_id, total) if total else b""
        combined = bytes(_mask_bytes(total)) if total else b""
        return {
            "session_id": session_id,
            "total_fragments": total,
            "received_count": 0,
            "mask_count": 0,
            "ingress_count": _count_bits(presence, total) if total else 0,
            "claimed_complete": False,
            "mask_full": False,
            "mask_only_missing": _missing_from_value(0, total) if total else [],
            "ingress_full": False,
            "is_complete": False,
            "mask_hex": _empty_mask(total).hex() if total else "",
            "missing": _missing_from_value(0, total) if total else [],
            "source": COMPLETENESS_SOURCE,
        }

    mask = bytes(row["received_mask"])
    mask_count = _count_bits(mask, total)
    mask_full = _mask_is_full(mask, total)
    presence = ingress_presence_mask(conn, session_id, total)
    ingress_count = _count_bits(presence, total)
    combined = _and_masks(mask, presence, total)
    verified = _mask_is_full(combined, total) if total else False
    missing = _missing_from_value(_mask_value(combined, total), total) if total else []
    mask_only_missing = _missing_from_value(_mask_value(mask, total), total) if total else []

    return {
        "session_id": session_id,
        "total_fragments": total,
        "received_count": mask_count,
        "mask_count": mask_count,
        "ingress_count": ingress_count,
        "claimed_complete": bool(row["claimed_complete"]),
        "mask_full": bool(mask_full),
        "mask_only_missing": mask_only_missing,
        "ingress_full": bool(ingress_count >= total) if total else False,
        "is_complete": bool(verified),
        "mask_hex": mask.hex(),
        "missing": missing,
        "source": COMPLETENESS_SOURCE,
    }


def missing_indices(mask: bytes, total: int) -> list[int]:
    """Mask-only missing list, kept for protocol helpers and unit tests."""
    return _missing_from_value(_mask_value(mask, total), total)


def session_verdict(conn: sqlite3.Connection, session_id: int) -> dict[str, Any]:
    """Single cross-surface verdict: bitmap proof + air-latency budget.

    Every console surface (bitmap board, preview, formal registry) and every
    guard cut derives its ``light`` from this one function, so a session cannot
    be green on one board and off on another.
    """
    from backend.fragrelay.airperf import sampler

    snap = snapshot(conn, session_id)
    latency_ok = sampler.session_within_budget(conn, session_id)
    green = bool(snap["is_complete"] and latency_ok)
    verdict = dict(snap)
    verdict.update(
        {
            "latency_within_budget": bool(latency_ok),
            "light": "green" if green else "off",
            "promotion_permitted": bool(green),
        }
    )
    return verdict


def force_claim_complete(conn: sqlite3.Connection, session_id: int) -> dict[str, Any]:
    """Record a *claim* without proof.

    Used only by diagnostic cuts.  It deliberately cannot make the verdict
    report complete: the ingress cross-check still wins and ``light`` stays off.
    """
    row = db.fetch_one(conn, "SELECT * FROM completeness_bitmaps WHERE session_id=?", (session_id,))
    if not row:
        raise ValueError("无位图")
    db.execute(
        conn,
        "UPDATE completeness_bitmaps SET claimed_complete=1, updated_at=datetime('now') WHERE session_id=?",
        (session_id,),
    )
    db.journal_event(
        conn,
        session_id,
        "completeness_claim_without_proof",
        {"source": COMPLETENESS_SOURCE},
    )
    return snapshot(conn, session_id)


def bitmap_summary_for_board(conn: sqlite3.Connection, limit: int = 30) -> list[dict[str, Any]]:
    rows = db.fetch_all(
        conn,
        """
        SELECT b.session_id, s.session_key, b.total_fragments, b.received_count, b.claimed_complete,
               s.state, g.callsign
        FROM completeness_bitmaps b
        JOIN burst_sessions s ON s.id = b.session_id
        JOIN mesh_gateways g ON g.id = s.gateway_id
        ORDER BY b.updated_at DESC LIMIT ?
        """,
        (limit,),
    )
    result = []
    for row in rows:
        verdict = session_verdict(conn, int(row["session_id"]))
        item = db.row_to_dict(row) or {}
        item["is_complete"] = verdict["is_complete"]
        item["mask_full"] = verdict["mask_full"]
        item["ingress_count"] = verdict["ingress_count"]
        item["missing"] = verdict.get("missing", [])
        item["light"] = verdict["light"]
        item["latency_within_budget"] = verdict["latency_within_budget"]
        item["source"] = verdict["source"]
        result.append(item)
    return result


# Wall-clock budget for recomputing one session's bitmap during a missing-hole
# storm.  Kept in the module so both the service and the tests measure the same
# number.  Override with ``FRAGRELAY_RECOMPUTE_BUDGET_MS`` if the shift pins a
# different figure; once pinned the value must not drift between surfaces.
RECOMPUTE_BUDGET_MS = float(os.environ.get("FRAGRELAY_RECOMPUTE_BUDGET_MS", "25"))


def recompute_from_ingress(
    conn: sqlite3.Connection,
    session_id: int,
    total: int | None = None,
) -> dict[str, Any]:
    """Rebuild the stored mask from the actual ingress rows.

    Returns the verified snapshot plus ``elapsed_ms`` so callers can assert the
    storm budget.  The rebuild is byte-wise (``bit_count`` / int masks), never a
    per-bit Python loop on the hot path.
    """
    import time

    started = time.perf_counter()
    if total is None:
        sess = db.fetch_one(conn, "SELECT total_fragments FROM burst_sessions WHERE id=?", (session_id,))
        total = int(sess["total_fragments"]) if sess else 0
    presence = ingress_presence_mask(conn, session_id, total)
    present = _count_bits(presence, total)
    ensure_bitmap(conn, session_id, total)
    db.execute(
        conn,
        """
        UPDATE completeness_bitmaps
        SET received_mask=?, received_count=?, claimed_complete=?, updated_at=datetime('now')
        WHERE session_id=?
        """,
        (
            sqlite3.Binary(presence),
            present,
            1 if _mask_is_full(presence, total) else 0,
            session_id,
        ),
    )
    snap = snapshot(conn, session_id)
    snap["elapsed_ms"] = (time.perf_counter() - started) * 1000.0
    snap["budget_ms"] = RECOMPUTE_BUDGET_MS
    snap["within_budget"] = snap["elapsed_ms"] <= RECOMPUTE_BUDGET_MS
    from backend.fragrelay.airperf import sampler

    latency_ok = sampler.session_within_budget(conn, session_id)
    green = bool(snap["is_complete"] and latency_ok)
    snap["latency_within_budget"] = bool(latency_ok)
    snap["light"] = "green" if green else "off"
    snap["promotion_permitted"] = bool(green)
    return snap
