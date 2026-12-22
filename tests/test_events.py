"""The simulator is reproducible."""
from pipeline.config import Settings
from pipeline.events import build_stream


def test_same_seed_same_stream():
    assert build_stream(Settings(duration=600)) == build_stream(Settings(duration=600))
    assert build_stream(Settings(duration=600)) != build_stream(Settings(duration=600, seed=1))
