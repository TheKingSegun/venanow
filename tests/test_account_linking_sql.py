"""
Tests for migration 008: a sign-up only claims data loaded under its email
once that email is proven. Needs VENANOW_TEST_PG, like test_learning_sql.py.
"""
from __future__ import annotations

import os
import uuid
from pathlib import Path

import pytest

psycopg = pytest.importorskip("psycopg")
DSN = os.environ.get("VENANOW_TEST_PG")
pytestmark = pytest.mark.skipif(not DSN, reason="set VENANOW_TEST_PG to run the database tests")

ROOT = Path(__file__).resolve().parents[1]
FIXTURE = (ROOT / "tests/sql/fixture_schema.sql").read_text()
MIGRATION = (ROOT / "models/migrations/008_safe_account_linking.sql").read_text()
DB = "venanow_link_test"
EMAIL = "segun@example.com"


@pytest.fixture()
def db():
    with psycopg.connect(DSN, autocommit=True) as admin:
        admin.execute(f"DROP DATABASE IF EXISTS {DB}")
        admin.execute(f"CREATE DATABASE {DB}")
    conn = psycopg.connect(f"{DSN} dbname={DB}", autocommit=True)
    conn.execute(FIXTURE)
    conn.execute(MIGRATION)
    # a profile loaded from statements before its owner ever signed up
    conn.execute("INSERT INTO users (id, email, full_name) VALUES (%s, %s, 'Loaded earlier')", (LOADED, EMAIL))
    yield conn
    conn.close()
    with psycopg.connect(DSN, autocommit=True) as admin:
        admin.execute(f"DROP DATABASE IF EXISTS {DB}")


LOADED = uuid.uuid4()


def sign_up(db, email, confirmed, meta=None):
    aid = uuid.uuid4()
    db.execute("INSERT INTO auth.users (id, email, email_confirmed_at, raw_user_meta_data) VALUES (%s, %s, %s, %s)",
               (aid, email, "now()" if confirmed else None, psycopg.types.json.Jsonb(meta or {})))
    return aid


def owner(db):
    return db.execute("SELECT auth_id FROM users WHERE id = %s", (LOADED,)).fetchone()[0]


def profiles(db):
    return db.execute("SELECT count(*) FROM users").fetchone()[0]


def test_unconfirmed_sign_up_does_not_get_the_data(db):
    sign_up(db, EMAIL, confirmed=False)
    assert owner(db) is None
    assert profiles(db) == 1                     # no second profile with the same email either


def test_confirming_the_email_claims_the_data(db):
    aid = sign_up(db, EMAIL, confirmed=False)
    db.execute("UPDATE auth.users SET email_confirmed_at = now() WHERE id = %s", (aid,))
    assert owner(db) == aid
    assert db.execute("SELECT count(*) FROM user_settings WHERE user_id = %s", (LOADED,)).fetchone()[0] == 1


def test_google_sign_in_claims_the_data_at_once(db):
    aid = sign_up(db, "Segun@Example.com", confirmed=True, meta={"name": "Segun A", "provider_id": "123"})
    assert owner(db) == aid                      # matched without regard to case
    assert profiles(db) == 1


def test_a_second_account_cannot_take_claimed_data(db):
    first = sign_up(db, EMAIL, confirmed=True)
    sign_up(db, EMAIL.upper(), confirmed=True)
    assert owner(db) == first


def test_new_people_get_their_own_profile_once(db):
    aid = sign_up(db, "new@example.com", confirmed=False, meta={"name": "New Person"})
    row = db.execute("SELECT id, full_name FROM users WHERE auth_id = %s", (aid,)).fetchone()
    assert row == (aid, "New Person")
    db.execute("UPDATE auth.users SET email_confirmed_at = now() WHERE id = %s", (aid,))
    assert db.execute("SELECT count(*) FROM users WHERE email = 'new@example.com'").fetchone()[0] == 1
