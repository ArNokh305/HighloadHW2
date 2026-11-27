import pytest
from logic import validate_event


def test_valid_event():
    e = {"event_id": "a", "user_id": "u", "seq": 1,
         "type": "page_view", "produced_at": "2026-11-25T10:00:00+00:00"}
    validate_event(e)


def test_missing_field():
    with pytest.raises(ValueError, match="type"):
        validate_event({"event_id": "a", "user_id": "u", "seq": 1})