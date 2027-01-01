"""Payment webhook: signature/replay checks, size limit, DQ rejects, publish-before-ack, generator."""

from __future__ import annotations

import json
import time
from datetime import UTC, datetime

import pytest
from fastapi.testclient import TestClient
from payments import FAULTS, build_batch
from webhook_app.main import MAX_BODY_BYTES, Deps, create_app
from webhook_app.signature import HEADER, SignatureError, sign, verify

SECRET = b"test-secret"
NOW = int(datetime(2027, 1, 1, 18, 40, tzinfo=UTC).timestamp())


class FakePublisher:
    def __init__(self):
        self.messages: list[tuple[dict, dict]] = []
        self.fail: Exception | None = None

    def publish(self, data, attributes):
        if self.fail:
            raise self.fail
        self.messages.append((json.loads(data), attributes))
        return str(len(self.messages))


class FakeRejects:
    def __init__(self):
        self.rows: list[dict] = []
        self.fail: Exception | None = None

    def write(self, row):
        if self.fail:
            raise self.fail
        self.rows.append(row)


@pytest.fixture
def env():
    pub, rej = FakePublisher(), FakeRejects()
    deps = Deps(secrets=[SECRET], publisher=pub, rejects=rej, clock=lambda: NOW)
    return TestClient(create_app(lambda: deps)), pub, rej


def event(**over):
    e = {"event_id": "evt_ABCdef12345678", "event_type": "payment.succeeded", "created_at": "2027-01-01T18:39:00Z",
         "data": {"payment_id": "pay_Xy12345678", "order_id": "O-10231", "amount_paise": 45900, "currency": "INR",
                  "method": "upi"},
         "metadata": {"demo_session_id": "s1"}}
    e.update(over)
    return e


def post(client, body, secret=SECRET, ts=NOW, header=None):
    body = body if isinstance(body, bytes) else json.dumps(body).encode()
    headers = {"content-type": "application/json"}
    if header is not False:
        headers[HEADER] = header or sign(secret, body, ts)
    return client.post("/webhooks/payments", content=body, headers=headers)


# ------------------------------------------------------------ accept path


def test_valid_event_is_published_then_acknowledged(env):
    client, pub, rej = env
    r = post(client, event())
    assert r.status_code == 200 and r.json() == {"status": "accepted", "event_id": "evt_ABCdef12345678"}
    (msg, attrs), = pub.messages
    assert msg["amount_paise"] == 45900 and msg["demo_session_id"] == "s1" and msg["order_id"] == "O-10231"
    assert json.loads(msg["payload"]) == event()  # raw body kept for replay/audit
    assert attrs == {"event_id": "evt_ABCdef12345678", "event_type": "payment.succeeded"}
    assert rej.rows == []


def test_duplicate_delivery_is_accepted_again_and_deduplicated_downstream(env):
    client, pub, _ = env
    assert post(client, event()).status_code == 200
    assert post(client, event(), ts=NOW + 30).status_code == 200  # provider retry, new signature timestamp
    assert [m["event_id"] for m, _ in pub.messages] == ["evt_ABCdef12345678"] * 2  # silver keeps one per event_id


def test_publish_failure_returns_503_so_provider_retries(env):
    client, pub, _ = env
    pub.fail = TimeoutError("pubsub down")
    r = post(client, event())
    assert r.status_code == 503 and pub.messages == []


# ------------------------------------------------------------ refuse path


@pytest.mark.parametrize("case", ["missing", "wrong_secret", "stale", "future", "tampered", "garbage"])
def test_bad_signatures_are_refused_and_nothing_is_stored(env, case):
    client, pub, rej = env
    body = json.dumps(event()).encode()
    if case == "missing":
        r = post(client, body, header=False)
    elif case == "wrong_secret":
        r = post(client, body, secret=b"nope")
    elif case == "stale":
        r = post(client, body, ts=NOW - 301)
    elif case == "future":
        r = post(client, body, ts=NOW + 301)
    elif case == "tampered":
        r = post(client, body.replace(b"45900", b"4590000"), header=sign(SECRET, body, NOW))
    else:
        r = post(client, body, header="t=abc,v1=zzz")
    assert r.status_code == 401
    assert pub.messages == [] and rej.rows == []


def test_rotated_secrets_both_accepted():
    verify([b"old", b"new"], b"{}", sign(b"old", b"{}", NOW), NOW)
    verify([b"old", b"new"], b"{}", sign(b"new", b"{}", NOW), NOW)
    with pytest.raises(SignatureError):
        verify([b"new"], b"{}", sign(b"old", b"{}", NOW), NOW)


def test_oversized_body_is_refused(env):
    client, pub, _ = env
    big = json.dumps(event(padding="x" * MAX_BODY_BYTES)).encode()
    assert post(client, big).status_code == 413 and pub.messages == []


# ------------------------------------------------------------ data quality


@pytest.mark.parametrize("mutate,code", [
    (lambda e: e["data"].pop("amount_paise"), "MISSING_FIELD"),
    (lambda e: e["data"].__setitem__("amount_paise", "45900"), "BAD_TYPE"),
    (lambda e: e["data"].__setitem__("amount_paise", 0), "OUT_OF_RANGE"),
    (lambda e: e["data"].__setitem__("currency", "USD"), "INVALID_ENUM"),
    (lambda e: e.__setitem__("event_type", "payment.exploded"), "INVALID_ENUM"),
    (lambda e: e["data"].__setitem__("order_id", "ORDER#1"), "BAD_FORMAT"),
    (lambda e: e.__setitem__("created_at", "2027-01-03T00:00:00Z"), "FUTURE_TIMESTAMP"),
    (lambda e: e.__setitem__("created_at", "2027-01-01 18:00"), "BAD_FORMAT"),
    (lambda e: e.__setitem__("event_id", "12345"), "BAD_FORMAT"),
])
def test_signed_but_invalid_events_are_recorded_as_rejects(env, mutate, code):
    client, pub, rej = env
    e = event()
    mutate(e)
    r = post(client, e)
    assert r.status_code == 200 and r.json()["status"] == "rejected"
    assert pub.messages == []
    (row,) = rej.rows
    assert row["error_code"] == code and row["pipeline"] == "webhook.payments"
    assert row["demo_session_id"] == "s1" and json.loads(row["raw_record"]) == e


def test_signed_non_json_is_rejected_not_dropped(env):
    client, _, rej = env
    r = post(client, b"not json at all")
    assert r.status_code == 200 and rej.rows[0]["error_code"] == "PARSE_ERROR"
    assert rej.rows[0]["raw_record"] == "not json at all"


def test_reject_store_failure_returns_503(env):
    client, _, rej = env
    rej.fail = RuntimeError("bq down")
    bad = event()
    bad["data"]["currency"] = "USD"
    assert post(client, bad).status_code == 503


# ------------------------------------------------------------ generator


def test_generator_batch_matches_validation():
    from webhook_app.validation import validate

    now = datetime(2027, 1, 1, 18, 40, tzinfo=UTC)
    batch = build_batch(count=5, bad=len(FAULTS), resend=2, bad_signature=1, seed=1, session_id="g1", now=now)
    labels = [label.split(":")[0] for label, _, _ in batch]
    assert labels.count("valid") == 5 and labels.count("bad") == len(FAULTS)
    assert labels.count("resend") == 2 and labels.count("bad_signature") == 1
    for label, body, _ in batch:
        errors = validate(json.loads(body), now)
        assert (errors == []) == (label in ("valid", "resend", "bad_signature")), (label, errors)
    valid_bodies = [b for lab, b, _ in batch if lab == "valid"]
    assert [b for lab, b, _ in batch if lab == "resend"] == valid_bodies[:2]


def test_signature_roundtrip_with_real_clock():
    now = int(time.time())
    verify([SECRET], b"x", sign(SECRET, b"x", now), now)
