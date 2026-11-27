import random
import uuid
from datetime import datetime, timezone

EVENT_TYPES = ["page_view", "add_to_cart", "purchase"]


def next_seq(state: dict, user_id: str) -> int:
    state[user_id] = state.get(user_id, 0) + 1
    return state[user_id]


def make_event(user_id: str, seq: int, poison: bool = False) -> dict:
    return {
        "event_id":    str(uuid.uuid4()),
        "user_id":     user_id,
        "type":        "poison" if poison else random.choice(EVENT_TYPES),
        "seq":         seq,
        "produced_at": datetime.now(timezone.utc).isoformat(),
        "payload":     {"poison": poison, "data": f"payload-{seq}"},
    }


def choose_key(user_id: str, key_mode: str) -> str | None:
    if key_mode == "user_id":
        return user_id
    return None