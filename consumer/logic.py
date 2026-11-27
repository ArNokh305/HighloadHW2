def validate_event(event: dict) -> None:
    for field in ("event_id", "user_id", "seq", "type", "produced_at"):
        if field not in event:
            raise ValueError(f"missing field: {field}")