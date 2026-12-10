import numpy as np

from tools.narrative_sniper_replay_20261201 import replay


def test_historical_2x_trigger_does_not_fill_at_observed_target():
    tape = np.array(
        [
            [90, 90, 31, 1000, 1, 125, 0],
            [105, 105, 60, 400, 30, 125, 0],
            [135, 135, 31, 1000, 1, 125, 0],
        ]
    )
    trade = replay(tape, 0, 30, 125, "full_2x")
    assert trade["observed_size_specific_threshold_times"][2] == 15
    assert trade["fills"][0]["at"] == 135
    assert trade["status"] == "completed" and trade["net"] < 0


def test_historical_unavailable_exit_locks_inventory():
    tape = np.array([[90, 90, 31, 1000, 1, 125, 0]])
    trade = replay(tape, 0, 30, 125, "full_2x")
    assert trade["entered"] and trade["net"] is None
    assert trade["status"] == "unknown_remaining_exit"
    assert trade["cash_return"] == -1
    assert not trade["fills"]
