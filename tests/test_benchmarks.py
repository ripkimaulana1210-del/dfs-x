from __future__ import annotations

from benchmarks.run_benchmarks import _generate_dataset, _percentile


def test_benchmark_dataset_uses_exact_decimal_megabytes() -> None:
    dataset = _generate_dataset(100, 500_000)

    assert len(dataset) == 100
    assert sum(len(payload) for _, payload, _ in dataset) == 50_000_000


def test_percentile_interpolates_and_handles_empty_samples() -> None:
    assert _percentile([10.0, 20.0, 30.0, 40.0], 95) == 38.5
    assert _percentile([], 95) == 0.0
