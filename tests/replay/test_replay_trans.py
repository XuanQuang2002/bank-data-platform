from datetime import UTC, date, datetime

import pytest

from replay.replay_trans import backdated_time, to_replay_row, wait_seconds


def test_to_replay_row_drops_old_id_and_uses_created_at() -> None:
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
    created_at = datetime(2026, 11, 30, 9, 15, tzinfo=UTC)

    new_row = to_replay_row(old_row, created_at)

    assert new_row == [
        "2378",
        date(2026, 11, 30),
        "PRIJEM",
        "VKLAD",
        "700.00",
        "700.00",
        None,
        None,
        None,
        created_at,
    ]


def test_wait_seconds_sleeps_when_ahead_of_schedule() -> None:
    # 10 rows at 100/sec should finish at 0.1s; at 0.04s we are 0.06s early
    assert wait_seconds(start=0.0, count=10, rate=100, now=0.04) == pytest.approx(0.06)


def test_wait_seconds_is_zero_when_behind_schedule() -> None:
    # Already late: don't sleep, just keep inserting to catch up
    assert wait_seconds(start=0.0, count=10, rate=100, now=0.5) == 0.0


def test_backdated_time_starts_at_midnight_of_first_day() -> None:
    assert backdated_time(date(2026, 12, 17), 0, 4) == datetime(
        2026, 12, 17, tzinfo=UTC
    )


def test_backdated_time_spreads_rows_evenly_over_the_day() -> None:
    # 4 rows a day: one every 6 hours
    assert backdated_time(date(2026, 12, 17), 1, 4) == datetime(
        2026, 12, 17, 6, tzinfo=UTC
    )


def test_backdated_time_moves_to_next_day_after_rows_per_day() -> None:
    assert backdated_time(date(2026, 12, 17), 4, 4) == datetime(
        2026, 12, 18, tzinfo=UTC
    )


def test_backdated_time_last_row_is_on_the_last_day() -> None:
    # 7 days x 4 rows: row 27 is the last one, on 12-23 at 18:00
    assert backdated_time(date(2026, 12, 17), 27, 4) == datetime(
        2026, 12, 23, 18, tzinfo=UTC
    )
