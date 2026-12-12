"""
Tests for migration 007 (learn categories from corrections).

They need a throwaway PostgreSQL. Set VENANOW_TEST_PG to a connection string
for a server where the test may create and drop a database called
venanow_learn_test, for example:

    VENANOW_TEST_PG="host=/tmp/pg port=5433 user=postgres" pytest tests/test_learning_sql.py

Without it the tests are skipped.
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
MIGRATION = (ROOT / "models/migrations/007_learn_from_corrections.sql").read_text()
DB = "venanow_learn_test"


@pytest.fixture()
def db():
    with psycopg.connect(DSN, autocommit=True) as admin:
        admin.execute(f"DROP DATABASE IF EXISTS {DB}")
        admin.execute(f"CREATE DATABASE {DB}")
    conn = psycopg.connect(f"{DSN} dbname={DB}", autocommit=True)
    conn.execute(FIXTURE)
    conn.execute(MIGRATION)
    yield conn
    conn.close()
    with psycopg.connect(DSN, autocommit=True) as admin:
        admin.execute(f"DROP DATABASE IF EXISTS {DB}")


def user(db, email="a@example.com"):
    uid, aid = uuid.uuid4(), uuid.uuid4()
    db.execute("INSERT INTO users (id, auth_id, email) VALUES (%s, %s, %s)", (uid, aid, email))
    return uid, aid


def line(db, uid, raw, env, src="amount", conf=0.55, tx_type="debit", day=1, amount=5000):
    tid = uuid.uuid4()
    db.execute(
        """INSERT INTO transactions (id, user_id, tx_date, description, raw_description, amount, tx_type,
                                     envelope, envelope_source, envelope_confidence)
           VALUES (%s, %s, make_date(2026, 10, %s), %s, %s, %s, %s, %s, %s, %s)""",
        (tid, uid, day, raw, raw, amount, tx_type, env, src, conf),
    )
    return tid


def get(db, tid):
    return db.execute(
        """SELECT envelope, envelope_source, envelope_confidence, learned_envelope, learned_confidence,
                  learned_reason, base_envelope FROM transactions WHERE id = %s""", (tid,)
    ).fetchone()


def as_user(db, aid):
    db.execute("SET ROLE authenticated")
    db.execute("SELECT set_config('request.jwt.claim.sub', %s, false)", (str(aid),))


def as_admin(db):
    db.execute("RESET ROLE")
    db.execute("SELECT set_config('request.jwt.claim.sub', '', false)")


ADO = "FIP:MB:OPY/ABUBAKAR ADO/ABUBAKAR ADO/NONE\nRef00{n}"
BUBA = "FIP:MB:OPY/BUBA ABUBAKAR ISMA/BUBA\nABUBAKAR ISMAIL Ref00{n}"


def ado(n):
    return ADO.format(n=n)


# ── Words ─────────────────────────────────────────────────────────────────────

def test_tokens_drop_bank_plumbing_and_keep_names(db):
    got = db.execute("SELECT narration_tokens(%s)", (BUBA.format(n=1),)).fetchone()[0]
    assert got == ["BUBA", "ABUBAKAR", "ISMA", "ISMAIL"]
    got = db.execute("SELECT narration_tokens(%s)", ("ONLINE PAYMENT-\nGlovo__t66175i1645/0/519878\nRef0003",)).fetchone()[0]
    assert got == ["GLOVO"]
    # reference codes that mix letters and digits are skipped; a name before a number is kept
    got = db.execute("SELECT narration_tokens(%s)", ("T Obinna Nwankwo 005443 2MP1GFY5 LANG",)).fetchone()[0]
    assert got == ["OBINNA", "NWANKWO"]
    got = db.execute("SELECT narration_tokens(%s)", ("FIP:MB:WEM/TRIUMPH30 INTERNAT/TRIUMPH30",)).fetchone()[0]
    assert got == ["TRIUMPH", "INTERNAT"]


def test_base_guess_is_kept_on_insert(db):
    uid, _ = user(db)
    t = line(db, uid, ado(1), "transport")
    assert get(db, t)[6] == "transport"


# ── Learning ──────────────────────────────────────────────────────────────────

def test_one_answer_only_suggests(db):
    uid, aid = user(db)
    a = line(db, uid, ado(1), "transport", day=1)
    b = line(db, uid, ado(2), "transport", day=2)
    as_user(db, aid)
    db.execute("SELECT recategorize(%s, 'family_support', 'one')", (a,))
    as_admin(db)
    env, src, conf, l_env, l_conf, reason, _ = get(db, b)
    assert (env, src) == ("transport", "amount")            # not changed on one example
    assert l_env == "family_support" and 0.3 <= float(l_conf) < 0.6
    assert reason == "1 earlier line with Abubakar Ado"


def test_two_answers_move_the_next_line(db):
    uid, aid = user(db)
    a, b, c = (line(db, uid, ado(i), "transport", day=i) for i in (1, 2, 3))
    as_user(db, aid)
    db.execute("SELECT recategorize(%s, 'family_support', 'one')", (a,))
    res = db.execute("SELECT recategorize(%s, 'family_support', 'one')", (b,)).fetchone()[0]
    as_admin(db)
    env, src, conf, *_ = get(db, c)
    assert (env, src) == ("family_support", "learned") and float(conf) == pytest.approx(0.75)
    assert res["learned"]["moved"] == 1


def test_keeping_a_guess_also_teaches(db):
    """Confirming two lines removes later look-alikes from the review queue."""
    uid, aid = user(db)
    a, b, c = (line(db, uid, ado(i), "transport", day=i) for i in (1, 2, 3))
    as_user(db, aid)
    db.execute("SELECT confirm_category(%s)", (a,))
    db.execute("SELECT confirm_category(%s)", (b,))
    as_admin(db)
    env, src, conf, *_ = get(db, c)
    assert (env, src) == ("transport", "learned") and float(conf) >= 0.6


def test_a_shared_first_name_is_not_enough(db):
    uid, aid = user(db)
    a, b = line(db, uid, ado(1), "transport", day=1), line(db, uid, ado(2), "transport", day=2)
    other = line(db, uid, BUBA.format(n=3), "transport", day=3)
    line(db, uid, BUBA.format(n=4), "transport", day=4)       # so Buba's words are not one-offs
    as_user(db, aid)
    for t in (a, b):
        db.execute("SELECT recategorize(%s, 'family_support', 'one')", (t,))
    as_admin(db)
    env, src, _, l_env, *_ = get(db, other)
    assert (env, src, l_env) == ("transport", "amount", None)


def test_conflicting_answers_do_not_move(db):
    uid, aid = user(db)
    a, b, c, d = (line(db, uid, ado(i), "transport", day=i) for i in (1, 2, 3, 4))
    as_user(db, aid)
    db.execute("SELECT recategorize(%s, 'family_support', 'one')", (a,))
    db.execute("SELECT recategorize(%s, 'family_support', 'one')", (b,))
    db.execute("SELECT recategorize(%s, 'transfers_people', 'one')", (c,))
    as_admin(db)
    env, src, conf, l_env, l_conf, *_ = get(db, d)
    assert env == "transport" and src == "amount"          # 2 of 3 agree: 0.67 x 0.75 = 0.5, too weak
    assert l_env == "family_support" and float(l_conf) < 0.6


def test_merchant_rules_need_more_evidence(db):
    uid, aid = user(db)
    glovo = "ONLINE PAYMENT-\nGlovo__t66{n}i1645/0/519878\nRef0{n}"
    ts = [line(db, uid, glovo.format(n=i), "food_delivery", "rule", 0.95, day=i) for i in range(1, 8)]
    as_user(db, aid)
    for t in ts[:2]:
        db.execute("SELECT recategorize(%s, 'groceries', 'one')", (t,))
    as_admin(db)
    env, src, conf, l_env, *_ = get(db, ts[6])
    assert (env, src) == ("food_delivery", "rule") and l_env == "groceries"   # suggestion only
    as_user(db, aid)
    for t in ts[2:5]:
        db.execute("SELECT recategorize(%s, 'groceries', 'one')", (t,))
    as_admin(db)
    env, src, conf, *_ = get(db, ts[6])
    assert (env, src) == ("groceries", "learned") and float(conf) > 0.95       # five answers win


def test_lines_return_to_the_original_guess(db):
    uid, aid = user(db)
    a, b, c = (line(db, uid, ado(i), "transport", day=i) for i in (1, 2, 3))
    as_user(db, aid)
    db.execute("SELECT recategorize(%s, 'family_support', 'one')", (a,))
    db.execute("SELECT recategorize(%s, 'family_support', 'one')", (b,))
    assert get(db, c)[0] == "family_support"
    db.execute("SELECT recategorize(%s, 'transport', 'one')", (b,))           # changed their mind
    as_admin(db)
    env, src, conf, *_ = get(db, c)
    assert (env, src, float(conf)) == ("transport", "amount", 0.55)


def test_new_uploads_learn_on_insert(db):
    uid, aid = user(db)
    a, b = line(db, uid, ado(1), "transport", day=1), line(db, uid, ado(2), "transport", day=2)
    as_user(db, aid)
    for t in (a, b):
        db.execute("SELECT recategorize(%s, 'family_support', 'one')", (t,))
    as_admin(db)
    db.execute("SET ROLE service_role")                      # the statement reader writes as the service role
    new = line(db, uid, ado(9), "transport", day=9)
    db.execute("RESET ROLE")
    env, src, _, _, _, _, base = get(db, new)
    assert (env, src, base) == ("family_support", "learned", "transport")


def test_hand_set_rule_and_checked_lines_are_left_alone(db):
    uid, aid = user(db)
    a, b = line(db, uid, ado(1), "transport", day=1), line(db, uid, ado(2), "transport", day=2)
    ruled = line(db, uid, ado(3), "giving", "user", 0.99, day=3)
    checked = line(db, uid, ado(4), "transport", day=4)
    as_user(db, aid)
    db.execute("SELECT confirm_category(%s)", (checked,))
    for t in (a, b):
        db.execute("SELECT recategorize(%s, 'family_support', 'one')", (t,))
    as_admin(db)
    assert get(db, ruled)[:2] == ("giving", "user")
    assert get(db, checked)[:2] == ("transport", "amount")


def test_money_in_and_out_learn_separately(db):
    uid, aid = user(db)
    a, b = line(db, uid, ado(1), "transport", day=1), line(db, uid, ado(2), "transport", day=2)
    inc = line(db, uid, ado(3), "other_income", "category", 0.5, tx_type="credit", day=3)
    as_user(db, aid)
    for t in (a, b):
        db.execute("SELECT recategorize(%s, 'family_support', 'one')", (t,))
    as_admin(db)
    assert get(db, inc)[:2] == ("other_income", "category")


def test_people_cannot_relearn_or_read_someone_else(db):
    ua, aa = user(db, "a@example.com")
    ub, ab = user(db, "b@example.com")
    a1, a2, a3 = (line(db, ua, ado(i), "transport", day=i) for i in (1, 2, 3))
    db.execute("UPDATE transactions SET envelope = 'family_support', envelope_source = 'manual' WHERE id IN (%s, %s)", (a1, a2))
    as_user(db, ab)
    with pytest.raises(psycopg.errors.RaiseException):
        db.execute("SELECT relearn_categories(%s)", (ua,))
    rows = db.execute("SELECT * FROM predict_envelopes(%s, %s, %s)", (ua, [a3], [a1, a2])).fetchall()
    assert rows == []                                         # row security hides A's lines from B
    as_admin(db)
    assert get(db, a3)[:2] == ("transport", "amount")


def test_people_do_not_learn_from_each_other(db):
    ua, aa = user(db, "a@example.com")
    ub, ab = user(db, "b@example.com")
    a1, a2 = line(db, ua, ado(1), "transport", day=1), line(db, ua, ado(2), "transport", day=2)
    b1 = line(db, ub, ado(3), "transport", day=3)
    line(db, ub, ado(4), "transport", day=4)
    as_user(db, aa)
    for t in (a1, a2):
        db.execute("SELECT recategorize(%s, 'family_support', 'one')", (t,))
    as_admin(db)
    db.execute("SELECT relearn_categories(%s)", (ub,))
    assert get(db, b1)[:2] == ("transport", "amount")


def test_a_shared_place_is_not_a_shared_shop(db):
    """Card payments name the shop and the city. Matching on the city alone is wrong."""
    uid, aid = user(db)
    glovo = "FBN/GLOVOAPP NIGERIA LTD/VICTORIA ISLA//NG\nRef0000{n}"
    gs = [line(db, uid, glovo.format(n=i), "one_offs", "amount", 0.5, day=i) for i in range(1, 5)]
    play = line(db, uid, "FBN/GOOGLEPLAY/VICTORIA ISLA//NG\nRef000000551583", "one_offs", "amount", 0.5, day=9)
    as_user(db, aid)
    for t in gs[:3]:
        db.execute("SELECT recategorize(%s, 'food_delivery', 'one')", (t,))
    as_admin(db)
    assert get(db, gs[3])[:2] == ("food_delivery", "learned")
    env, src, _, l_env, *_ = get(db, play)
    assert (env, src, l_env) == ("one_offs", "amount", None)
