from datetime import datetime, timezone

from fastapi.testclient import TestClient

from src.api import app
from src.consumer import parse_event
from src.embedder import build_company_text

client = TestClient(app)


# This is Unit Tests Part: Message Cleaning & Validation
def test_parse_valid_upsert_cleans_id_and_state():
    raw = (
        '{"type": "company-upserted", '
        '"registrationNumber": " syn-001497 ", '
        '"updatedAt": "2026-08-14T09:00:00+08:00", '
        '"data": {"companyName": "Test Cafe Sdn. Bhd.", '
        '"natureOfBusiness": "Coffee shop", '
        '"industry": "Food & Beverage", '
        '"state": "JOHOR"}}'
    )
    result = parse_event(raw)

    assert result["ok"] is True
    assert result["kind"] == "upsert"
    assert result["company"]["registration_number"] == "SYN-001497"
    assert result["company"]["state"] == "Johor"


def test_parse_bad_json_goes_to_quarantine():
    raw = '{"type": "company-upserted", "data": {"companyName": "Bes'
    result = parse_event(raw)

    assert result["ok"] is False
    assert result["reason"] == "bad_json"


def test_parse_null_line_goes_to_quarantine():
    result = parse_event("null")

    assert result["ok"] is False
    assert result["reason"] == "not_a_dict"


def test_parse_missing_timezone_gets_malaysia_tz():
    raw = (
        '{"type": "company-upserted", '
        '"registrationNumber": "SYN-000001", '
        '"updatedAt": "2026-08-14T09:00:00", '
        '"data": {"companyName": "Test Sdn. Bhd."}}'
    )
    result = parse_event(raw)

    assert result["ok"] is True
    updated_at = result["company"]["updated_at"]
    assert updated_at.tzinfo is not None


def test_parse_unix_millisecond_timestamp():
    raw = (
        '{"type": "company-upserted", '
        '"registrationNumber": "SYN-000842", '
        '"updatedAt": 1786671038000, '
        '"data": {"companyName": "Epoch Test PLT"}}'
    )
    result = parse_event(raw)

    assert result["ok"] is True
    expected = datetime.fromtimestamp(1786671038.0, tz=timezone.utc)
    assert result["company"]["updated_at"] == expected


def test_parse_struck_off_event():
    raw = (
        '{"type": "company-struck-off", '
        '"registrationNumber": "SYN-001748", '
        '"updatedAt": "2026-08-14T16:00:33+08:00"}'
    )
    result = parse_event(raw)

    assert result["ok"] is True
    assert result["kind"] == "struck_off"
    assert result["registration_number"] == "SYN-001748"


def test_embedder_fallback_when_description_is_missing():
    company = {
        "company_name": "Seri Golden Plastik PLT",
        "nature_of_business": None,
        "industry": "Manufacturing",
    }
    text = build_company_text(company)

    assert text == "Manufacturing - Seri Golden Plastik PLT"


# Then this API & Database Integration Tests
def test_health_endpoint():
    response = client.get("/health")

    assert response.status_code == 200
    assert response.json() == {"status": "ok"}


def test_similar_companies_excludes_self_and_is_sorted():
    response = client.get("/companies/SYN-001550/similar?limit=4")

    assert response.status_code == 200
    body = response.json()
    assert body["company"]["registrationNumber"] == "SYN-001550"

    similar = body["similar"]
    assert len(similar) == 4

    previous_score = 2.0
    for item in similar:
        assert item["registrationNumber"] != "SYN-001550"
        assert item["similarity"] <= previous_score
        previous_score = item["similarity"]


def test_lowercase_registration_number_works():
    response = client.get("/companies/syn-001550/similar?limit=2")

    assert response.status_code == 200
    assert response.json()["company"]["registrationNumber"] == "SYN-001550"


def test_unknown_company_returns_404():
    response = client.get("/companies/SYN-999999/similar")

    assert response.status_code == 404


def test_struck_off_company_is_flagged():
    response = client.get("/companies/SYN-001748/similar?limit=4")

    assert response.status_code == 200
    body = response.json()
    assert body["company"]["isStruckOff"] is True