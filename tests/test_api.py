"""
API tests: sign-in is required, jobs belong to their uploader, and an upload
runs the pipeline with the person's own settings and rules before storage.
The database layer is replaced with fakes, so no network is used.
"""

import time
from pathlib import Path

import jwt
import pytest
from fastapi.testclient import TestClient

SECRET = "test-secret-for-hs256-tokens-only"
SAMPLE = Path(__file__).parent.parent / "sample_data" / "sample_statement_firstbank.csv"


def token(sub: str) -> str:
    return jwt.encode({"sub": sub, "aud": "authenticated", "role": "authenticated",
                       "exp": int(time.time()) + 3600}, SECRET, algorithm="HS256")


@pytest.fixture
def client(monkeypatch, tmp_path):
    monkeypatch.setenv("SUPABASE_JWT_SECRET", SECRET)
    monkeypatch.setenv("UPLOAD_DIR", str(tmp_path))
    from api import db
    saved = {}
    monkeypatch.setattr(db, "app_user_id", lambda auth_id: {"auth-a": "user-a", "auth-b": "user-b"}.get(auth_id))
    monkeypatch.setattr(db, "user_settings", lambda uid: {"holder_name": "ADEYEMI KOLAWOLE BANJO",
                                                          "surname": "ADEYEMI", "small_transfer_limit": 5000})
    monkeypatch.setattr(db, "user_rules", lambda uid: [{"envelope": "giving", "pattern": "chidi okafor",
                                                        "tx_type": "debit", "priority": 10}])
    monkeypatch.setattr(db, "custom_groups", lambda uid: {})

    def fake_save(user_id, file_name, ext, size_kb, result):
        saved.update(user_id=user_id, result=result, file_name=file_name)
        return {"upload_id": "up-1", "inserted": result.tx_count, "duplicates": 0}

    monkeypatch.setattr(db, "save_statement", fake_save)
    from api.main import app
    c = TestClient(app)
    c.saved = saved
    return c


def test_ping_is_public(client):
    assert client.get("/api/ping").json()["status"] == "ok"


def test_upload_needs_sign_in(client):
    r = client.post("/api/statements/upload", files={"file": ("s.csv", SAMPLE.read_bytes())})
    assert r.status_code == 401


def test_bad_token_is_refused(client):
    r = client.post("/api/statements/upload", files={"file": ("s.csv", SAMPLE.read_bytes())},
                    headers={"Authorization": "Bearer not-a-token"})
    assert r.status_code == 401


def test_unsupported_file_type(client):
    r = client.post("/api/statements/upload", files={"file": ("s.docx", b"x")},
                    headers={"Authorization": f"Bearer {token('auth-a')}"})
    assert r.status_code == 400


def test_upload_uses_personal_settings_and_rules(client):
    r = client.post("/api/statements/upload", files={"file": ("s.csv", SAMPLE.read_bytes())},
                    headers={"Authorization": f"Bearer {token('auth-a')}"})
    job = r.json()["job_id"]
    status = client.get(f"/api/jobs/{job}", headers={"Authorization": f"Bearer {token('auth-a')}"}).json()
    assert status["status"] == "complete", status
    assert status["result"]["tx_count"] == 14
    df = client.saved["result"].transactions
    assert client.saved["user_id"] == "user-a"
    # personal rule from the database
    assert df[df["raw_desc"].str.contains("CHIDI OKAFOR")].iloc[0]["envelope"] == "giving"
    # holder from settings: own account and family
    assert df[df["raw_desc"].str.contains("ADEYEMI KOLA/")].iloc[0]["envelope"] == "own_transfer_out"
    # transfer threshold from settings (5,000): a 2,000 transfer is transport
    assert df[df["raw_desc"].str.contains("TUNDE BAKARE")].iloc[0]["envelope"] == "transport"


def test_jobs_are_private_to_the_uploader(client):
    r = client.post("/api/statements/upload", files={"file": ("s.csv", SAMPLE.read_bytes())},
                    headers={"Authorization": f"Bearer {token('auth-a')}"})
    job = r.json()["job_id"]
    other = client.get(f"/api/jobs/{job}", headers={"Authorization": f"Bearer {token('auth-b')}"})
    assert other.status_code == 404


def test_upload_file_is_deleted_after_processing(client, tmp_path):
    client.post("/api/statements/upload", files={"file": ("s.csv", SAMPLE.read_bytes())},
                headers={"Authorization": f"Bearer {token('auth-a')}"})
    assert not list(Path(tmp_path).glob("*.csv"))


def test_profile_required(client):
    r = client.post("/api/statements/upload", files={"file": ("s.csv", SAMPLE.read_bytes())},
                    headers={"Authorization": f"Bearer {token('auth-unknown')}"})
    assert r.status_code == 403
