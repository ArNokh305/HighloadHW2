def find_gaps(sink_seqs: set[int], dlt_seqs: set[int]) -> list[int]:
    combined = sink_seqs | dlt_seqs
    if not combined:
        return []
    return sorted(set(range(1, max(combined) + 1)) - combined)


def count_order_violations(seqs_in_insertion_order: list[int]) -> int:
    max_seen = 0
    violations = 0
    for s in seqs_in_insertion_order:
        if s < max_seen:
            violations += 1
        else:
            max_seen = s
    return violations
