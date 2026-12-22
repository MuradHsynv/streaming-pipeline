"""Pipeline logic against the independent Pandas recomputation."""
import json
from datetime import datetime, timezone
from decimal import Decimal

import pytest

from pipeline.config import Settings
from pipeline.events import build_stream
from pipeline.validation import InvalidEvent, parse_event
from pipeline.verify import expected_windows
from pipeline.windowing import process


@pytest.mark.parametrize("student_id", [0, 1, 2])
def test_pipeline_logic_matches_pandas_and_fault_shares(tmp_path, student_id):
    """Run the real logic in small batches and compare with the independent Pandas result."""
    cfg = Settings(student_id=student_id)
    stream = build_stream(cfg)
    path = tmp_path / "replay.jsonl"
    path.write_text("".join(json.dumps(item) + "\n" for item in stream))

    seen, newest, totals, late, bad, events = set(), {}, {}, 0, 0, []
    for item in stream:
        try:
            events.append(parse_event(item["value"].encode()))
        except InvalidEvent:
            bad += 1
    for i in range(0, len(events), 500):
        result = process(events[i:i + 500], newest, seen, cfg.window, cfg.lateness)
        newest = result.max_seen
        seen |= {e.event_id for e, _ in result.accepted + result.late}
        late += len(result.late)
        for key, (count, total) in result.deltas.items():
            old = totals.get(key, (0, Decimal(0)))
            totals[key] = (old[0] + count, old[1] + total)

    expected = expected_windows(str(path), cfg.window, cfg.lateness)
    assert len(expected) == len(totals)
    for row in expected.itertuples():
        start = datetime.fromtimestamp(row.window_start, tz=timezone.utc)
        count, total = totals[(row.courier_id, start)]
        assert count == row.event_count and abs(float(total) - row.speed_total) < 1e-6
    print(f"\nlate share {late / len(stream):.3f}, malformed share {bad / len(stream):.3f}")
    newest_sent, out_of_order = {}, 0
    for e in events:  # arrived after a newer event of the same courier
        if e.courier_id in newest_sent and e.event_time < newest_sent[e.courier_id]:
            out_of_order += 1
        else:
            newest_sent[e.courier_id] = e.event_time
    print(f"out-of-order share {out_of_order / len(stream):.3f}")
    assert out_of_order / len(stream) >= 0.05
    assert late / len(stream) > 0.02      # arrived after the allowance expired
    assert bad / len(stream) >= 0.01
