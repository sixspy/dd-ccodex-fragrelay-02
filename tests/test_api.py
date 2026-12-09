import base64
import hashlib
import os

import pytest
from fastapi.testclient import TestClient

from backend.fragrelay import db
from backend.fragrelay.app import app
from backend.fragrelay.burst import bitmap
from backend.fragrelay.seed import bootstrap_database


@pytest.fixture()
def client(tmp_path, monkeypatch):
    monkeypatch.setenv("FRAGRELAY_DB", str(tmp_path / "api.sqlite"))
    db.reset_database_for_tests()
    bootstrap_database()
    return TestClient(app)


def _login(client: TestClient) -> str:
    res = client.post("/api/auth/login", json={"username": "mesh01", "password": "mesh01"})
    assert res.status_code == 200
    return res.json()["token"]


def test_health(client):
    assert client.get("/api/health").json()["status"] == "ok"


def test_login_failure(client):
    assert client.post("/api/auth/login", json={"username": "x", "password": "y"}).status_code == 401


def test_formal_list_after_seed(client):
    token = _login(client)
    res = client.get("/api/formal/messages", headers={"Authorization": f"Bearer {token}"})
    assert res.status_code == 200
    rows = res.json()
    assert any(r["message_uid"] == "MSG-SEED-001" for r in rows)


def test_cut02_guard_wired(client):
    token = _login(client)
    res = client.post("/api/cuts/cut02", json={"probe": True}, headers={"Authorization": f"Bearer {token}"})
    assert res.status_code == 200
    # Cut 02 is now wired: a probe without a session is rejected, never pending.
    assert res.json()["status"] == "error"


def test_cut02_guards_lying_bitmap(client):
    token = _login(client)
    headers = {"Authorization": f"Bearer {token}"}
    session = "MSG-API-LIE"
    texts = {0: "甲", 1: "乙", 3: "丁"}
    for seq in (0, 1, 3):
        raw = texts[seq].encode()
        payload = base64.b64encode(raw).decode()
        checksum = hashlib.sha256(str(seq).encode() + raw).hexdigest()
        body = {
            "session_key": session,
            "seq_no": seq,
            "total": 4,
            "payload_b64": payload,
            "checksum_hex": checksum,
            "gateway_code": "GW-NORTH-01",
            "version_tag": "mesh-burst-v3",
        }
        assert client.post("/api/burst/ingest", json=body, headers=headers).status_code == 200

    # Paint the full mask behind the ingress rows to simulate a lying upstream.
    with db.transaction() as conn:
        sess = db.fetch_one(conn, "SELECT id FROM burst_sessions WHERE session_key=?", (session,))
        sid = int(sess["id"])
        for seq in range(4):
            bitmap.mark_received(conn, sid, seq, 4)

    res = client.post("/api/cuts/cut02", json={"session_key": session}, headers=headers)
    body = res.json()
    assert res.status_code == 200
    assert body["status"] == "guarded"
    assert body["mask_full"] is True
    assert body["is_complete"] is False
    assert body["missing"] == [2]
    assert body["light"] == "off"
    assert body["formal_delta"] == 0
    verdict = client.get(f"/api/session/{session}/verdict", headers=headers).json()
    assert verdict["light"] == "off"


def test_console_snapshot(client):
    token = _login(client)
    res = client.get("/api/console/snapshot", headers={"Authorization": f"Bearer {token}"})
    assert res.status_code == 200
    body = res.json()
    assert "gateways" in body
    assert body["formal_messages"] >= 1


def test_index_html(client):
    res = client.get("/")
    assert res.status_code == 200
    assert "FragRelay" in res.text