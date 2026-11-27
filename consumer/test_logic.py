import pytest

from logic import validate_event, build_dlt_headers


def test_valid_event():
    e = {
        "event_id": "550e8400-e29b-41d4-a716-446655440000",
        "user_id": "u",
        "seq": 1,
        "type": "page_view",
        "produced_at": "2026-11-25T10:00:00+00:00",
        "payload": {
            "poison": False,
            "data": "hello"
        }
    }
    validate_event(e)

def test_missing_field():
    with pytest.raises(ValueError, match="type"):
        validate_event({"event_id": "a", "user_id": "u", "seq": 1})


def test_build_dlt_headers():
    class FakeMsg:
        def topic(self):     return "events"

        def partition(self): return 2

        def offset(self):    return 12345

    headers = dict(build_dlt_headers(RuntimeError("boom"), FakeMsg()))
    assert headers["error"] == b"boom"
    assert headers["original_topic"] == b"events"
    assert headers["original_partition"] == b"2"
    assert headers["original_offset"] == b"12345"
