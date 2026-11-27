from datetime import datetime
from uuid import UUID

EVENT_TYPES = {
    "page_view",
    "add_to_cart",
    "purchase",
}


def validate_event(event: dict) -> None:
    if not isinstance(event, dict):
        raise ValueError("event must be a JSON object")
    required_fields = (
        "event_id",
        "user_id",
        "seq",
        "type",
        "produced_at",
        "payload",
    )
    for field in required_fields:
        if field not in event:
            raise ValueError(f"missing field: {field}")
    try:
        UUID(event["event_id"])
    except (ValueError, TypeError, AttributeError):
        raise ValueError("event_id must be a valid UUID")
    if not isinstance(event["user_id"], str) or not event["user_id"]:
        raise ValueError("user_id must be a non-empty string")
    if type(event["seq"]) is not int or event["seq"] <= 0:
        raise ValueError("seq must be a positive integer")
    if event["type"] not in EVENT_TYPES:
        raise ValueError("invalid event type")
    if not isinstance(event["produced_at"], str):
        raise ValueError("produced_at must be a string")
    try:
        timestamp = datetime.fromisoformat(
            event["produced_at"].replace("Z", "+00:00")
        )
    except ValueError:
        raise ValueError("produced_at must be a valid ISO datetime")
    if timestamp.tzinfo is None:
        raise ValueError("produced_at must include timezone")
    payload = event["payload"]
    if not isinstance(payload, dict):
        raise ValueError("payload must be an object")
    if type(payload.get("poison")) is not bool:
        raise ValueError("payload.poison must be boolean")
    if not isinstance(payload.get("data"), str):
        raise ValueError("payload.data must be a string")


def build_dlt_headers(error: Exception, msg) -> list[tuple[str, bytes]]:
    return [
        ("error", str(error).encode()),
        ("original_topic", msg.topic().encode()),
        ("original_partition", str(msg.partition()).encode()),
        ("original_offset", str(msg.offset()).encode()),
    ]
