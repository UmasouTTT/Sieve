"""SPA 成本自动标定辅助函数。"""

from __future__ import annotations

from dataclasses import dataclass
from time import perf_counter
from typing import TYPE_CHECKING, List, Optional, Sequence, Tuple

from index.spa.spaIndex import SPABlockIndex

if TYPE_CHECKING:
    from index.spa.spaIndex import RootSPAIndex

BlockKey = Tuple[str, int]
MIN_MEASURED_COST = 1e-12


@dataclass(frozen=True)
class SPACalibratedCosts:
    scan_cost: float
    build_cost: float
    probe_cost: float
    sampled_blocks: int
    probe_iterations: int
    scan_measurement_time: float
    build_measurement_time: float
    probe_measurement_time: float
    used_fallback: bool = False


def _mean_or_none(values: Sequence[float]) -> Optional[float]:
    if not values:
        return None
    return sum(values) / len(values)


def _resolve_cost(measured_cost: Optional[float], fallback_cost: Optional[float]) -> Tuple[float, bool]:
    if measured_cost is not None:
        return max(float(measured_cost), MIN_MEASURED_COST), False
    if fallback_cost is not None:
        return max(float(fallback_cost), MIN_MEASURED_COST), True
    return MIN_MEASURED_COST, True


def _collect_block_candidates(spa: "RootSPAIndex", column: str) -> List[BlockKey]:
    if hasattr(spa, "_ensure_metadata"):
        spa._ensure_metadata(column)
    candidates: List[BlockKey] = []
    for file, bounds_list in spa.row_group_bounds.get(column, {}).items():
        for row_group_index in range(len(bounds_list)):
            candidates.append((file, row_group_index))
    return candidates


def _build_probe_queries(block_index: SPABlockIndex, probe_iterations: int) -> List[Tuple[str, int, int]]:
    values = block_index.values
    if values:
        left = values[0]
        right = values[-1]
        middle = values[len(values) // 2]
        span = max(right - left, 1)
        base_queries = [
            ("point", left, left),
            ("point", middle, middle),
            ("range", left, left),
            ("range", middle, right),
            ("range", left, right),
            ("range", left - span, left - span),
            ("range", right + span, right + span),
        ]
    else:
        base_queries = [
            ("point", 0, 0),
            ("range", -1, -1),
            ("range", 0, 0),
        ]
    queries: List[Tuple[str, int, int]] = []
    while len(queries) < probe_iterations:
        queries.extend(base_queries)
    return queries[:probe_iterations]


def calibrate_spa_costs(
    spa: "RootSPAIndex",
    column: str,
    random_seed: int = 0,
    min_sample_blocks: int = 4,
    max_sample_blocks: int = 16,
    build_repeat_count: int = 8,
    probe_repeat_count: int = 128,
    fallback_scan_cost: Optional[float] = None,
    fallback_build_cost: Optional[float] = None,
    fallback_probe_cost: Optional[float] = None,
) -> SPACalibratedCosts:
    _ = (random_seed, min_sample_blocks, max_sample_blocks)
    sampled_blocks = _collect_block_candidates(spa, column)
    build_repeat_count = max(1, int(build_repeat_count))
    probe_repeat_count = max(1, int(probe_repeat_count))
    scan_samples: List[float] = []
    build_samples: List[float] = []
    probe_samples: List[float] = []
    scan_measurement_time = 0.0
    build_measurement_time = 0.0
    probe_measurement_time = 0.0
    for file, row_group_index in sampled_blocks:
        scan_start = perf_counter()
        values = spa._scan_row_group(file, row_group_index, column)
        scan_elapsed = perf_counter() - scan_start
        scan_measurement_time += scan_elapsed
        scan_samples.append(scan_elapsed)
        build_start = perf_counter()
        block_index = SPABlockIndex()
        for _ in range(build_repeat_count):
            block_index = SPABlockIndex.from_values(values)
        build_elapsed = perf_counter() - build_start
        build_measurement_time += build_elapsed
        build_samples.append(build_elapsed / build_repeat_count)
        probe_queries = _build_probe_queries(block_index, probe_repeat_count)
        probe_start = perf_counter()
        for probe_kind, low, high in probe_queries:
            if probe_kind == "point":
                block_index.may_match_point(low)
            else:
                block_index.may_match_range(low, high)
        probe_elapsed = perf_counter() - probe_start
        probe_measurement_time += probe_elapsed
        probe_samples.append(probe_elapsed / len(probe_queries))
    scan_cost, scan_fallback = _resolve_cost(_mean_or_none(scan_samples), fallback_scan_cost)
    build_cost, build_fallback = _resolve_cost(_mean_or_none(build_samples), fallback_build_cost)
    probe_cost, probe_fallback = _resolve_cost(_mean_or_none(probe_samples), fallback_probe_cost)
    return SPACalibratedCosts(
        scan_cost=scan_cost,
        build_cost=build_cost,
        probe_cost=probe_cost,
        sampled_blocks=len(sampled_blocks),
        probe_iterations=probe_repeat_count,
        scan_measurement_time=scan_measurement_time,
        build_measurement_time=build_measurement_time,
        probe_measurement_time=probe_measurement_time,
        used_fallback=scan_fallback or build_fallback or probe_fallback,
    )
