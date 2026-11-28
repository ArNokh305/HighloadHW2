def find_gaps(sink_seqs: set[int], dlt_seqs: set[int]) -> list[int]:
    combined = sink_seqs | dlt_seqs
    if not combined:
        return []
    return sorted(set(range(1, max(combined) + 1)) - combined)



def count_order_violations(seqs_in_insertion_order: list[int]) -> int:
    if not seqs_in_insertion_order:
        return 0

    values = sorted(set(seqs_in_insertion_order))
    ranks = {
        value: index + 1
        for index, value in enumerate(values)
    }

    tree = [0] * (len(values) + 1)

    def query(index):
        result = 0
        while index > 0:
            result += tree[index]
            index -= index & -index
        return result

    def update(index):
        while index < len(tree):
            tree[index] += 1
            index += index & -index

    violations = 0
    seen = 0

    for seq in seqs_in_insertion_order:
        rank = ranks[seq]
        violations += seen - query(rank)

        update(rank)
        seen += 1

    return violations
