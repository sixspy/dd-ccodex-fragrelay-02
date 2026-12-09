from backend.fragrelay import db
from backend.fragrelay.burst import bitmap


def test_mark_received_complete(fresh_db):
    with db.transaction() as conn:
        gid = db.execute(
            conn,
            "INSERT INTO mesh_gateways(gateway_code, callsign, sector, air_mac) VALUES ('T','t','s','mac')",
        )
        sid = db.execute(
            conn,
            """
            INSERT INTO burst_sessions(session_key, gateway_id, message_uid, total_fragments, version_tag)
            VALUES ('S',?,?,4,'mesh-burst-v3')
            """,
            (gid, "S"),
        )
        bitmap.ensure_bitmap(conn, sid, 4)
        for seq in range(4):
            db.execute(
                conn,
                "INSERT INTO fragment_ingress(session_id, seq_no, payload_b64, payload_len, checksum_hex, source_gateway_id) "
                "VALUES (?,?,?,?,?,?)",
                (sid, seq, "eA==", 1, "00", gid),
            )
            bitmap.mark_received(conn, sid, seq, 4)
        snap = bitmap.snapshot(conn, sid)
        assert snap["is_complete"]
        assert snap["missing"] == []
        assert snap["source"] == bitmap.COMPLETENESS_SOURCE


def test_missing_indices_partial(fresh_db):
    with db.transaction() as conn:
        sid = db.execute(
            conn,
            """
            INSERT INTO burst_sessions(session_key, gateway_id, message_uid, total_fragments, version_tag)
            VALUES ('P',1,'P',3,'mesh-burst-v3')
            """,
        )
        bitmap.ensure_bitmap(conn, sid, 3)
        bitmap.mark_received(conn, sid, 0, 3)
        bitmap.mark_received(conn, sid, 2, 3)
        snap = bitmap.snapshot(conn, sid)
        assert not snap["is_complete"]
        # Snapshot reports the verified hole list; with no ingress rows every
        # announced fragment is still a hole.
        assert snap["missing"] == [0, 1, 2]
        assert bitmap.missing_indices(bytes.fromhex(snap["mask_hex"]), 3) == [1]