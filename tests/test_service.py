import itertools
import json
import os
import random
from datetime import date, datetime, timezone
from pathlib import Path

import httpx
import pytest
from fastapi.testclient import TestClient

from app import db
from app.cli import load_dir, pull
from app.client import SourceClient
from app.main import create_app
from app.normalize import parse_opt_out, to_utc, validate_member
from app.ranking import GapWeights, local_day
from app.store import Store

DATA = Path(__file__).parent.parent / "data"
NOW = datetime(2026, 12, 29, 12, tzinfo=timezone.utc)
ADMIN, AGENT, OTHER = "admin-key-0123456789", "agent-key-0123456789", "other-key-0123456789"
KEYS = f"northfork:admin:{ADMIN},northfork:agent:{AGENT},other:admin:{OTHER}"


def new_store(url="sqlite://"):
    engine = db.make_engine(url)
    db.metadata.drop_all(engine)
    db.metadata.create_all(engine)
    return Store(engine, "test-secret", clock=lambda: NOW)


@pytest.fixture
def store():
    # Set TEST_DATABASE_URL to run the same suite on Postgres.
    return new_store(os.environ.get("TEST_DATABASE_URL", "sqlite://"))


@pytest.fixture
def client(store):
    load_dir(store, DATA, "northfork", "veridian")
    return TestClient(create_app(store, KEYS), raise_server_exceptions=False)


def auth(key):
    return {"Authorization": f"Bearer {key}"}


def member(mbr_id="M1", **fields):
    return {"mbr_id": mbr_id, "first_name": "Ana", "last_name": "Diaz", "birth_year": 1960,
            "sex": "F", "phone": "(503) 555-0100", "risk_score": 1.0, "open_gaps": ["EED"],
            "outreach_opt_out": "N", **fields}


def claim(mbr_id="M1", code="EED", received="2026-12-10", **fields):
    return {"mbr_id": mbr_id, "code": code, "service_date": "2026-12-01",
            "received_date": received, "note": "closes_gap", **fields}


def put(store, *records, day="2026-12-01", source="a", tenant="t", kind="member"):
    return store.ingest(tenant, source, kind, list(records), day)


def dump(store, tenant):
    with store.engine.connect() as conn:
        return {name: sorted(map(repr, conn.execute(
            table.select().where(table.c.tenant_id == tenant)).all()))
            for name, table in db.metadata.tables.items()}


# ---------- idempotency ----------
def test_replaying_every_file_changes_nothing(store):
    load_dir(store, DATA, "northfork", "veridian")
    before = dump(store, "northfork")
    results = load_dir(store, DATA, "northfork", "veridian")
    assert dump(store, "northfork") == before
    assert sum(r["applied"] for r in results) == 0
    assert store.stats("northfork")["golden_records"] == 112


def test_failed_page_leaves_nothing_behind(store, monkeypatch):
    monkeypatch.setattr(store, "_rebuild", lambda *a: 1 / 0)
    with pytest.raises(ZeroDivisionError):
        put(store, member())
    monkeypatch.undo()
    assert store.stats("t")["source_record_versions"] == 0
    put(store, member())
    assert store.stats("t")["golden_records"] == 1


# ---------- ordering ----------
def test_result_is_the_same_in_every_arrival_order():
    steps = [
        ("member", "a", member(risk_score=1.0), "2026-12-01"),
        ("member", "a", member(risk_score=2.0), "2026-12-03"),
        ("member", "b", member("X9", dob="1960-04-05", phone="503-555-0100"), "2026-12-02"),
        ("member", "a", member(dob="1960-04-05", risk_score=3.0), "2026-12-04"),
        ("claim", "a", claim(), None),
    ]
    seen = set()
    for order in itertools.permutations(steps):
        s = new_store()
        for kind, source, record, day in order:
            put(s, record, source=source, day=day, kind=kind)
        seen.add(json.dumps(s.search("t"), sort_keys=True))
    assert len(seen) == 1
    only = json.loads(seen.pop())
    assert only["total"] == 1
    assert only["items"][0]["risk_score"] == 3.0
    assert only["items"][0]["open_gaps"] == []


def test_late_old_record_does_not_overwrite_newer(store):
    put(store, member(risk_score=5.0), day="2026-12-05")
    put(store, member(risk_score=1.0), day="2026-12-01")
    assert store.lookup("t", "a", "M1")["risk_score"] == 5.0


def test_value_that_changes_and_changes_back_is_current(store):
    put(store, member(risk_score=1.0), day="2026-12-01")
    put(store, member(risk_score=2.0), day="2026-12-02")
    put(store, member(risk_score=1.0), day="2026-12-03")
    assert store.lookup("t", "a", "M1")["risk_score"] == 1.0


def test_mixed_offsets_compare_in_utc(store):
    assert to_utc("2026-12-12T23:00:00-05:00") == "2026-12-13T04:00:00Z"
    put(store, member(last_contact_at="2026-12-12T23:00:00-05:00", last_contact_outcome="reached"),
        day="2026-12-01")
    put(store, member(last_contact_at="2026-12-13T03:00:00Z", last_contact_outcome="voicemail"),
        day="2026-12-20")
    assert store.lookup("t", "a", "M1")["last_contact_outcome"] == "reached"


def test_missing_event_time_loses(store):
    put(store, member(risk_score=9.0), day=None)
    put(store, member(risk_score=1.0), day="2020-01-01")
    assert store.lookup("t", "a", "M1")["risk_score"] == 1.0


# ---------- matching ----------
def test_cross_source_link_and_both_ids_resolve(store):
    put(store, member(dob="1960-04-05"))
    put(store, member("X9", dob="1960-04-05", last_name="DÍAZ", outreach_opt_out="yes"), source="b")
    one, two = store.lookup("t", "a", "M1"), store.lookup("t", "b", "X9")
    assert one == two and one["opted_out"] and len(one["sources"]) == 2


def test_uncertain_match_goes_to_review_not_merge(store):
    put(store, member())
    put(store, member("X9"), source="b")  # Same name, phone and birth YEAR, no full DOB.
    assert store.stats("t")["golden_records"] == 2
    assert len(store.review_queue("t")) == 1


def test_two_ids_from_one_source_are_never_merged(store):
    put(store, member(dob="1960-04-05"), member("M2", dob="1960-04-05"))
    put(store, member("X9", dob="1960-04-05"), source="b")
    assert store.stats("t")["golden_records"] == 3
    assert "ambiguous_match" in store.lookup("t", "a", "M1")["quality_flags"]


def test_corrected_dob_splits_a_link(store):
    put(store, member(dob="1960-04-05"), day="2026-12-01")
    put(store, member("X9", dob="1960-04-05"), source="b")
    assert store.stats("t")["golden_records"] == 1
    put(store, member(dob="1961-04-05"), day="2026-12-02")
    assert store.stats("t")["golden_records"] == 2


def test_shared_phones_and_names_do_not_merge_real_data(client, store):
    assert store.stats("northfork")["golden_records"] == 112
    assert store.review_queue("northfork") == []


# ---------- gaps, consent, death ----------
@pytest.mark.parametrize("claims,gaps", [
    ([claim()], []),
    ([claim(note="informational")], ["EED"]),
    ([claim(status="denied")], ["EED"]),
    ([claim(), claim(received="2026-12-15", status="reversed")], ["EED"]),
    ([claim(), claim(status="reversed")], ["EED"]),
    ([claim(service_date="2025-12-01")], ["EED"]),
    ([claim(code="BCS-E")], ["EED"]),
])
def test_only_valid_claims_close_gaps(store, claims, gaps):
    put(store, *claims, kind="claim")  # Before the member, on purpose.
    put(store, member())
    assert store.lookup("t", "a", "M1")["open_gaps"] == gaps


@pytest.mark.parametrize("raw,expected", [
    ("Y", True), ("yes", True), ("TRUE", True), ("1", True), (True, True), ("STOP", True),
    ("N", False), ("no", False), ("0", False), ("", None), (None, None)])
def test_opt_out_codes(raw, expected):
    assert parse_opt_out(raw) is expected


def test_opt_out_is_sticky_and_hides_phone(store):
    put(store, member(outreach_opt_out="1"), day="2026-12-01")
    put(store, member(outreach_opt_out="N"), day="2026-12-02")
    found = store.lookup("t", "a", "M1")
    assert not found["contactable"] and found["phone"] is None
    assert store.worklist("t")["total"] == 0


def test_real_data_consent_death_and_claims(client):
    everyone = [m for offset in (0, 100) for m in client.post(
        "/v1/members/search", json={"limit": 100, "offset": offset},
        headers=auth(AGENT)).json()["items"]]
    assert len(everyone) == 112
    assert sum(m["opted_out"] for m in everyone) == 14
    dead = [m for m in everyone if m["deceased_date"]]
    assert len(dead) == 3 and all(m["open_gaps"] == [] and not m["contactable"] for m in dead)
    assert sum(len(m["gaps_closed_by_claim"]) for m in everyone) == 4


# ---------- ranking ----------
def test_worklist_order(store):
    put(store,
        member("booked", open_gaps=["EED", "BCS-E"], risk_score=9.0,
               next_appointment_at="2027-01-05T10:00:00Z"),
        member("two", open_gaps=["EED", "BCS-E"], risk_score=1.0),
        member("high", risk_score=4.0),
        member("recent", risk_score=2.0, last_contact_at="2026-12-20T00:00:00Z"),
        member("older", risk_score=2.0, last_contact_at="2026-10-20T00:00:00Z"),
        member("never", risk_score=2.0),
        member("far", risk_score=1.5, next_appointment_at="2027-03-05T10:00:00Z"),
        member("dead", risk_score=9.0, deceased_date="2026-11-01"),
        member("done", risk_score=9.0, open_gaps=[]))
    order = [m["sources"][0]["mbr_id"] for m in store.worklist("t")["items"]]
    assert order == ["two", "high", "never", "older", "recent", "far", "booked"]


# ---------- today's 20 ----------
def ids(result):
    return [m["sources"][0]["mbr_id"] for m in result["items"]]


def test_order_flips_only_inside_the_30_day_window(store):
    put(store, member("risky", risk_score=4.0),
        member("gaps", risk_score=1.5, open_gaps=["EED", "BCS-E"]))
    before = store.todays_calls("t", date(2026, 12, 1))  # Exactly 30 days left.
    after = store.todays_calls("t", date(2026, 12, 2))  # 29 days left.
    assert (before["days_to_measure_year_end"], before["gap_weight"]) == (30, 1)
    assert (after["days_to_measure_year_end"], after["gap_weight"]) == (29, 3)
    assert ids(before) == ["risky", "gaps"]
    assert ids(after) == ["gaps", "risky"]
    store.weights = GapWeights(enabled=False)  # The rollback switch.
    assert ids(store.todays_calls("t", date(2026, 12, 2))) == ["risky", "gaps"]


def test_year_ends_on_northfork_time_not_utc():
    assert local_day(datetime(2027, 1, 1, 2, tzinfo=timezone.utc)) == date(2026, 12, 31)


def test_todays_20_on_real_data(client):
    worklist = client.get("/v1/worklist?limit=100", headers=auth(AGENT)).json()
    body = client.get("/v1/worklist/today", headers=auth(AGENT)).json()
    assert len(body["items"]) == 20 and body["gap_weight"] == 3
    assert all(m["contactable"] and m["open_gaps"] and m["phone"] for m in body["items"])
    assert {m["id"] for m in body["items"]} <= {m["id"] for m in worklist["items"]}
    assert client.get("/v1/worklist?limit=100", headers=auth(AGENT)).json() == worklist
    assert client.get("/v1/worklist/today").status_code == 401
    assert client.get("/v1/worklist/today", headers=auth(OTHER)).json()["items"] == []


def test_todays_20_keeps_exclusions_and_puts_booked_last(store):
    put(store, member("ok"), member("out", outreach_opt_out="yes"),
        member("dead", deceased_date="2026-11-01"), member("done", open_gaps=[]),
        member("booked", risk_score=9.0, next_appointment_at="2027-01-05T10:00:00Z"))
    assert ids(store.todays_calls("t")) == ["ok", "booked"]


# ---------- API, tenancy, privacy ----------
def test_auth_and_roles(client):
    assert client.get("/v1/worklist").status_code == 401
    assert client.get("/v1/worklist", headers=auth("wrong")).status_code == 401
    batch = {"source": "a", "data": []}
    assert client.post("/v1/ingest/members", json=batch, headers=auth(AGENT)).status_code == 403
    assert client.post("/v1/ingest/members", json=batch, headers=auth(ADMIN)).status_code == 200


def test_tenants_are_isolated(client):
    body = {"source": "veridian", "mbr_id": "SYN-M-197581"}
    mine = client.post("/v1/members/lookup", json=body, headers=auth(AGENT)).json()
    assert mine["last_name"] == "Kimura"
    other = auth(OTHER)
    assert client.get(f"/v1/members/{mine['id']}", headers=other).status_code == 404
    assert client.get(f"/v1/members/{mine['id']}/history", headers=other).status_code == 404
    assert client.post("/v1/members/lookup", json=body, headers=other).status_code == 404
    assert client.post("/v1/members/search", json={}, headers=other).json()["total"] == 0
    assert client.get("/v1/worklist", headers=other).json()["total"] == 0


def test_no_member_data_in_logs_status_or_errors(client, capsys, store, monkeypatch):
    found = client.post("/v1/members/lookup", headers=auth(AGENT),
                        json={"source": "veridian", "mbr_id": "SYN-M-197581"}).json()
    client.get(f"/v1/members/{found['id']}", headers=auth(AGENT))
    client.get("/v1/worklist?gap=Kimura", headers=auth(AGENT))
    client.get("/nowhere/Kimura")
    bad = client.post("/v1/members/search", json={"limit": "Kimura"}, headers=auth(AGENT))
    client.post("/v1/ingest/members", headers=auth(ADMIN), json={
        "source": "a", "data": [{"mbr_id": "SYN-M-1", "last_name": "Kimura",
                                 "last_contact_at": "Kimura"}]})

    def boom(*_):
        raise RuntimeError("Kimura SYN-M-197581")
    monkeypatch.setattr(store, "get", boom)
    crash = client.get("/v1/members/x", headers=auth(AGENT))
    assert crash.status_code == 500 and bad.status_code == 422
    output = capsys.readouterr()
    everything = (output.out + output.err + client.get("/status").text + bad.text + crash.text
                  + client.get("/metrics").text)
    for secret in ("Kimura", "SYN-M-", found["id"], "555-0"):
        assert secret not in everything
    assert all(json.loads(line)["event"] for line in output.out.splitlines())


def test_health_and_ready(client, store, monkeypatch):
    assert client.get("/healthz").status_code == 200
    assert client.get("/readyz").status_code == 200
    monkeypatch.setattr(store, "ready", lambda: 1 / 0)
    assert client.get("/readyz").status_code == 503


# ---------- failures ----------
def test_bad_records_are_parked_and_retried(store, monkeypatch):
    bad = [member("B1", last_contact_at="last Tuesday"), {"first_name": "x"}, "junk"]
    for _ in range(2):
        put(store, member(), *bad)
    assert store.stats("t")["golden_records"] == 1
    assert store.stats("t")["dead_letters_pending"] == 3
    assert store.retry_dead_letters("t") == {"resolved": 0, "still_failing": 3}
    # A fixed parser is deployed: the parked record is applied on retry.
    monkeypatch.setattr("app.store.validate_member", lambda raw, day: (
        "2026-12-01T00:00:00Z" if isinstance(raw, dict) and "mbr_id" in raw
        else validate_member(raw, day)))
    monkeypatch.setattr("app.merge.to_utc", lambda v: None if v == "last Tuesday" else to_utc(v))
    assert store.retry_dead_letters("t") == {"resolved": 1, "still_failing": 2}
    assert store.stats("t")["golden_records"] == 2


def test_client_follows_pages_and_backs_off(store):
    calls, sleeps = [], []

    def handler(request):
        calls.append(request.url.path)
        if len(calls) == 2:
            return httpx.Response(429, headers={"Retry-After": "7"})
        if len(calls) == 4:
            return httpx.Response(503)
        if request.url.path.endswith("/claims/recent"):
            return httpx.Response(200, text=(DATA / "recent_claims.json").read_text())
        page = request.url.params["page"]
        return httpx.Response(200, text=(DATA / f"members_page_{page}.json").read_text())

    source = SourceClient("https://source.test/v1", "token", sleep=sleeps.append,
                          transport=httpx.MockTransport(handler))
    pull(store, source, "northfork", "veridian")
    assert store.stats("northfork")["golden_records"] == 112
    assert len(calls) == 6 and 7.0 in sleeps


def test_shuffled_real_files_give_identical_records():
    records = [r for i in (1, 2, 3)
               for r in json.loads((DATA / f"members_page_{i}.json").read_text())["data"]]
    claims = json.loads((DATA / "recent_claims.json").read_text())["data"]
    outputs = set()
    for seed in range(3):
        s = new_store()
        random.Random(seed).shuffle(records)
        if seed % 2:
            put(s, *claims, kind="claim")
        put(s, *records, day="2026-12-22")
        if not seed % 2:
            put(s, *claims, kind="claim")
        outputs.add(json.dumps([s.worklist("t", limit=100), s.search("t", limit=200)]))
    assert len(outputs) == 1
