from logic import make_event, next_seq, choose_key


def test_next_seq_monotonic():
    state = {}
    assert next_seq(state, "user-1-1") == 1
    assert next_seq(state, "user-1-1") == 2
    assert next_seq(state, "user-1-1") == 3


def test_next_seq_per_user():
    state = {}
    assert next_seq(state, "user-1-1") == 1
    assert next_seq(state, "user-1-2") == 1
    assert next_seq(state, "user-1-1") == 2


def test_make_event_fields():
    e = make_event("user-1-1", 5)
    assert e["user_id"] == "user-1-1"
    assert e["seq"] == 5
    assert isinstance(e["event_id"], str) and len(e["event_id"]) == 36
    assert e["type"] in ("page_view", "add_to_cart", "purchase")
    assert "T" in e["produced_at"]


def test_make_event_poison():
    e = make_event("user-1-1", 1, poison=True)
    assert e["type"] in (
        "page_view",
        "add_to_cart",
        "purchase"
    )
    assert e["payload"]["poison"] is True


def test_choose_key_user_id():
    assert choose_key("user-1-1", "user_id") == "user-1-1"


def test_choose_key_none():
    assert choose_key("user-1-1", "none") is None
