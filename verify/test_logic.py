from logic import find_gaps, count_order_violations


def test_no_gaps():              assert find_gaps({1, 2, 3}, set()) == []


def test_gap_in_dlt_is_not_loss(): assert find_gaps({1, 3}, {2}) == []


def test_gap_is_detected():      assert find_gaps({1, 3}, set()) == [2]


def test_order_ok():             assert count_order_violations(
    [1, 2, 3]) == 0


def test_order_violations_1():   assert count_order_violations(
    [2, 1, 3]) == 1


def test_order_violations_2():   assert count_order_violations(
    [3, 1, 2]) == 2

def test_all_descending_order():
    assert count_order_violations([3, 2, 1]) == 3


def test_multiple_inversions():
    assert count_order_violations([5, 3, 4, 1, 2]) == 8


def test_equal_sequences():
    assert count_order_violations([1, 1, 2, 2]) == 0


def test_empty_sequences():
    assert count_order_violations([]) == 0