def validate_event(event: dict) -> None:
    for field in ("event_id", "user_id", "seq", "type", "produced_at"):
        if field not in event:
            raise ValueError(f"missing field: {field}")

def build_dlt_headers(error: Exception, msg) -> list[tuple[str, bytes]]:
    return [
        ("error",                str(error).encode()),
        ("original_topic",       msg.topic().encode()),
        ("original_partition",   str(msg.partition()).encode()),
        ("original_offset",      str(msg.offset()).encode()),
    ]