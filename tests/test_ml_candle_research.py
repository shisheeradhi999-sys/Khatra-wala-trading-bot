from __future__ import annotations

from tools.ml_candle_research import _bootstrap_mean_interval, _percentile


def test_percentile_uses_linear_interpolation() -> None:
    assert _percentile([1.0, 2.0, 3.0, 4.0], 0.5) == 2.5


def test_token_bootstrap_interval_is_deterministic_and_keeps_sample_count() -> None:
    values = [-0.2, -0.1, 0.05, 0.3]
    first = _bootstrap_mean_interval(values, seed=7321, repetitions=200)

    assert first == _bootstrap_mean_interval(values, seed=7321, repetitions=200)
    assert first["samples"] == 4
    assert first["lower_95"] < first["upper_95"]


def test_bootstrap_declines_interval_for_a_single_independent_token() -> None:
    assert _bootstrap_mean_interval([0.1], seed=1) == {
        "samples": 1,
        "lower_95": None,
        "upper_95": None,
    }
