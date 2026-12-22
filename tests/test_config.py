"""Window parameters."""
from pipeline.config import window_parameters


def test_parameters_follow_the_assignment_table():
    assert [window_parameters(i) for i in (3, 4, 5)] == [(30, 10), (60, 30), (120, 60)]
