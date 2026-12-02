from datetime import date

import pytest

from replay.replay_trans import to_replay_row, wait_seconds


def test_to_replay_row_drops_old_id_and_uses_today() -> None:
    old_row = [
        "695247",
        "2378",
        date(1993, 1, 1),
        "PRIJEM",
        "VKLAD",
        "700.00",
        "700.00",
        None,
        None,
        None,
    ]
    today = date(2026, 11, 30)

    new_row = to_replay_row(old_row, today)

    assert new_row == [
        "2378",
        today,
        "PRIJEM",
        "VKLAD",
        "700.00",
        "700.00",
        None,
        None,
        None,
    ]


def test_wait_seconds_sleeps_when_ahead_of_schedule() -> None:
    # 10 rows at 100/sec should finish at 0.1s; at 0.04s we are 0.06s early
    assert wait_seconds(start=0.0, count=10, rate=100, now=0.04) == pytest.approx(0.06)


def test_wait_seconds_is_zero_when_behind_schedule() -> None:
    # Already late: don't sleep, just keep inserting to catch up
    assert wait_seconds(start=0.0, count=10, rate=100, now=0.5) == 0.0
