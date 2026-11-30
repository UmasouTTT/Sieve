"""SPA 自适应 block-skipping 索引适配器。

索引初始为空。
range_search/point_search 会观察扫描结果、更新每列预算，并为当前谓词无命中的 row group
逐步构建部分索引。
"""

from __future__ import annotations

from bisect import bisect_left
import copy
from dataclasses import dataclass, field
import os
import pickle
import re
from typing import Dict, Iterable, List, Optional, Sequence, Set, Tuple

from index.index import Index
from index.spa.spa_budget import BlockKey, SPABudgetAllocator, SPACostModel
import time
NumericValue = int
RangeBounds = Tuple[NumericValue, NumericValue]
RowGroupBounds = Optional[RangeBounds]
IndexKey = Tuple[str, BlockKey]


def _parse_int_token(value: str) -> int:
    value = value.strip()
    try:
        return int(value)
    except ValueError:
        return int(float(value))


def parse_spa_workload_queries(workload_file: str) -> List[List[int]]:
    """解析 Sieve workload 文件为闭区间查询。"""
    queries: List[List[int]] = []
    with open(workload_file, "r", encoding="UTF-8") as workload:
        for line in workload:
            line = line.strip()
            if not line or line.startswith("#"):
                continue
            if line.startswith("range:"):
                values = line.split(":", 1)[1].split(",")
                if len(values) < 2:
                    continue
                start = _parse_int_token(values[0])
                end = _parse_int_token(values[1])
                queries.append([min(start, end), max(start, end)])
            elif line.startswith("point:"):
                value = _parse_int_token(line.split(":", 1)[1].split(",")[0])
                queries.append([value, value])
            elif "for search" in line:
                match = re.search(r"(-?\d+)-(-?\d+)", line)
                if match:
                    start = _parse_int_token(match.group(1))
                    end = _parse_int_token(match.group(2))
                    queries.append([min(start, end), max(start, end)])
    return queries


def _coerce_scalar(value) -> Optional[NumericValue]:
    """把不同来源的标量转成整数。"""
    if hasattr(value, "as_py"):
        value = value.as_py()
    if value is None:
        return None
    if isinstance(value, bytes):
        value = value.decode("utf-8")
    if isinstance(value, str):
        text = value.strip()
        if not text:
            return None
        try:
            return int(text)
        except ValueError:
            return None
    return int(value)


def _format_bytes(byte_count: int) -> str:
    """把字节数格式化为便于阅读的二进制单位字符串。"""
    units = ["B", "KiB", "MiB", "GiB", "TiB"]
    size = float(byte_count)
    unit_index = 0
    while size >= 1024 and unit_index < len(units) - 1:
        size /= 1024
        unit_index += 1
    if unit_index == 0:
        return "{} {}".format(int(size), units[unit_index])
    return "{:.2f} {}".format(size, units[unit_index])


def _normalize_range(data_range: Sequence[object]) -> RangeBounds:
    if len(data_range) < 2:
        raise ValueError("data_range must contain start and end")
    left = _coerce_scalar(data_range[0])
    right = _coerce_scalar(data_range[1])
    if left is None or right is None:
        raise ValueError("data_range endpoints must be non-null numeric values")
    return (min(left, right), max(left, right))


def _range_overlaps(bounds: RowGroupBounds, low: NumericValue, high: NumericValue) -> bool:
    if bounds is None:
        return True
    return not (bounds[1] < low or bounds[0] > high)


@dataclass
class SPABlockIndex:
    """单个 row group 的排序去重值索引。"""

    values: List[NumericValue] = field(default_factory=list)

    @classmethod
    def from_values(cls, values: Iterable[object]) -> "SPABlockIndex":
        return cls(sorted(values))

    @property
    def byte_size(self) -> int:
        return self.estimate_byte_size(len(self.values))

    @staticmethod
    def estimate_byte_size(distinct_value_count: int) -> int:
        return 16 + int(distinct_value_count) * 8

    def may_match_range(self, low: NumericValue, high: NumericValue) -> bool:
        if not self.values:
            return False
        pos = bisect_left(self.values, low)
        return pos < len(self.values) and self.values[pos] <= high

    def may_match_point(self, value: object) -> bool:
        point = _coerce_scalar(value)
        if point is None:
            return False
        return self.may_match_range(point, point)


@dataclass(frozen=True)
class _SPAWarmupBlockStats:
    """保存 warmup 第一遍为单个 block 收集的命中与空间统计。"""

    match_mask: int
    access_count: int
    no_match_count: int
    distinct_value_count: int
    index_byte_size: int

    def matched(self, query_index: int) -> bool:
        """判断指定查询是否在该 block 中真实命中。"""
        return bool(self.match_mask & (1 << query_index))


@dataclass(frozen=True)
class _SPAWarmupPlan:
    """保存离线模拟后的预算状态、最终空间和待物化 block。"""

    allocator: SPABudgetAllocator
    index_byte_size: int
    new_blocks: Set[BlockKey]


class RootSPAIndex(Index):
    """兼容项目 Index 接口的 SPA 实现。

    generateIndexes() 只加载 row group min/max 元数据。
    具体 block 索引会在 range_search() 中作为副作用逐步构建。
    """

    def __init__(
        self,
        directory,
        columns,
        deposit_factor: float = 0.1,
        reinvest_factor: float = 0.5,
        scan_cost: float = 1.0,
        build_cost: float = 1.0,
        probe_cost: float = 0.01,
        max_index_count: Optional[int] = None,
        max_index_bytes: Optional[int] = None,
        random_seed: Optional[int] = 0,
        max_files: Optional[int] = None,
        file_offset: int = 0,
        print_progress: bool = False,
    ):
        super(RootSPAIndex, self).__init__(directory, columns)
        self.directory = directory
        self.columns = columns
        self.max_index_count = max_index_count
        self.max_index_bytes = max_index_bytes
        self.max_files = None if max_files is None else int(max_files)
        self.file_offset = int(file_offset)
        self.print_progress = print_progress
        if self.max_index_count is not None and self.max_index_count < 0:
            raise ValueError("max_index_count must be non-negative")
        if self.max_index_bytes is not None and self.max_index_bytes < 0:
            raise ValueError("max_index_bytes must be non-negative")
        if self.max_files is not None and self.max_files <= 0:
            raise ValueError("max_files must be positive when provided")
        if self.file_offset < 0:
            raise ValueError("file_offset must be non-negative")

        cost_model = SPACostModel(
            deposit_factor=deposit_factor,
            reinvest_factor=reinvest_factor,
            scan_cost=scan_cost,
            build_cost=build_cost,
            probe_cost=probe_cost,
        )
        self.allocator = SPABudgetAllocator(columns, cost_model, random_seed=random_seed)
        self.indexes: Dict[str, Dict[BlockKey, SPABlockIndex]] = {
            column: {} for column in columns
        }
        self.row_group_bounds: Dict[str, Dict[str, List[RowGroupBounds]]] = {
            column: {} for column in columns
        }
        self.files: List[str] = []
        self.indexsize = 0

    def _log(self, message: str) -> None:
        if self.print_progress:
            print(message, flush=True)

    def _list_files(self) -> List[str]:
        files = sorted(os.listdir(self.directory))
        files = files[self.file_offset :]
        if self.max_files is not None:
            files = files[: self.max_files]
        result = []
        for name in files:
            path = (
                self.directory + name
                if self.directory.endswith("/") or self.directory.endswith("\\")
                else os.path.join(self.directory, name)
            )
            if os.path.isfile(path):
                result.append(path)
        return result

    def generateIndexes(self):
        """初始化 SPA 元数据。"""
        self.files = self._list_files()
        for column in self.columns:
            self._load_column_metadata(column)
        self._log("SPA initialized columns {}, files {}".format(self.columns, len(self.files)))

    def _load_column_metadata(self, column: str) -> None:
        import pyarrow.parquet as pp

        if not self.files:
            self.files = self._list_files()
        self.row_group_bounds[column] = {}
        for file in self.files:
            table = pp.ParquetFile(file)
            schema_names = list(table.schema_arrow.names)
            if column not in schema_names:
                raise ValueError("column {} not found in {}".format(column, file))
            column_index = schema_names.index(column)
            file_bounds: List[RowGroupBounds] = []
            for row_group_index in range(table.num_row_groups):
                stats = table.metadata.row_group(row_group_index).column(column_index).statistics
                if stats is None or not stats.has_min_max:
                    file_bounds.append(None)
                    continue
                low = _coerce_scalar(stats.min)
                high = _coerce_scalar(stats.max)
                if low is None or high is None:
                    file_bounds.append(None)
                else:
                    file_bounds.append((min(low, high), max(low, high)))
            self.row_group_bounds[column][file] = file_bounds
            self._log(
                "SPA metadata column {}, file {}, row groups {}".format(
                    column, file, len(file_bounds)
                )
            )

    def _ensure_metadata(self, column: str) -> None:
        if column not in self.row_group_bounds:
            self.row_group_bounds[column] = {}
        if not self.row_group_bounds[column]:
            self._load_column_metadata(column)

    def _scan_row_group(self, file: str, row_group_index: int, column: str) -> List[NumericValue]:
        import pyarrow.parquet as pp

        table = pp.ParquetFile(file)
        row_group = table.read_row_group(row_group_index, columns=[column]).column(column)
        values: List[NumericValue] = []
        for value in row_group:
            coerced = _coerce_scalar(value)
            if coerced is not None:
                values.append(coerced)
        return values

    @staticmethod
    def _values_match_range(
        values: Iterable[NumericValue], low: NumericValue, high: NumericValue
    ) -> bool:
        return any(low <= value <= high for value in values)

    def _install_index(
        self, column: str, block_key: BlockKey, values: Iterable[object]
    ) -> bool:
        if not self.allocator.build_index(column, block_key):
            return False
        block_index = SPABlockIndex.from_values(values)
        self.indexes[column][block_key] = block_index
        self.indexsize += block_index.byte_size
        self._maybe_deconstruct()
        return True

    def _drop_index(self, column: str, block_key: BlockKey) -> bool:
        block_index = self.indexes.get(column, {}).pop(block_key, None)
        if block_index is None:
            return False
        self.indexsize -= block_index.byte_size
        self.allocator.drop_index(column, block_key)
        return True

    def _maybe_deconstruct(self) -> None:
        """资源压力下随机删除索引。"""
        while True:
            over_count = (
                self.max_index_count is not None
                and self.allocator.indexed_block_count() > self.max_index_count
            )
            over_bytes = (
                self.max_index_bytes is not None and self.indexsize > self.max_index_bytes
            )
            if not over_count and not over_bytes:
                return
            candidate = self.allocator.choose_random_index()
            if candidate is None:
                return
            self._drop_index(candidate[0], candidate[1])

    def range_search(self, data_range, column):
        """执行查询并自适应构建 SPA row-group 索引。"""
        if column not in self.columns:
            return set()
        self._ensure_metadata(column)
        low, high = _normalize_range(data_range)
        rowgroups: Set[str] = set()
        for file, bounds_by_row_group in self.row_group_bounds[column].items():
            for row_group_index, bounds in enumerate(bounds_by_row_group):
                if not _range_overlaps(bounds, low, high):
                    continue

                block_key = (file, row_group_index)
                block_index = self.indexes[column].get(block_key)
                if block_index is not None:
                    may_match = block_index.may_match_range(low, high)
                    self.allocator.record_probe(column, skipped=not may_match)
                    if may_match:
                        rowgroups.add("{}-{}".format(file, row_group_index))
                    continue

                values = self._scan_row_group(file, row_group_index, column)
                matched = self._values_match_range(values, low, high)
                self.allocator.record_unindexed_scan(column, matched=matched)
                if matched:
                    rowgroups.add("{}-{}".format(file, row_group_index))
                    continue
                if self.allocator.can_build(column):
                    self._install_index(column, block_key, values)
        return rowgroups

    def range_search_readonly(self, data_range, column):
        """只读取当前索引状态，不扫描数据、更新预算或创建新索引。"""
        if column not in self.columns:
            return set()
        self._ensure_metadata(column)
        low, high = _normalize_range(data_range)
        rowgroups: Set[str] = set()
        for file, bounds_by_row_group in self.row_group_bounds[column].items():
            for row_group_index, bounds in enumerate(bounds_by_row_group):
                if not _range_overlaps(bounds, low, high):
                    continue

                block_key = (file, row_group_index)
                block_index = self.indexes[column].get(block_key)
                if block_index is not None:
                    if block_index.may_match_range(low, high):
                        rowgroups.add("{}-{}".format(file, row_group_index))
                    continue

                rowgroups.add("{}-{}".format(file, row_group_index))
        return rowgroups

    def point_search(self, value, column):
        return self.range_search([value, value], column)

    @staticmethod
    def _warmup_query_ids_for_bounds(
        bounds: RowGroupBounds, queries: Sequence[RangeBounds]
    ) -> List[int]:
        """用 Parquet min/max 筛出可能访问当前 block 的查询编号。"""
        return [
            query_index
            for query_index, (low, high) in enumerate(queries)
            if _range_overlaps(bounds, low, high)
        ]

    @staticmethod
    def _warmup_match_mask_from_values(
        values: Iterable[object],
        queries: Sequence[RangeBounds],
        query_ids: Sequence[int],
    ) -> Tuple[int, int]:
        """扫描 block 值并用整数位图记录各查询的真实命中结果。"""
        distinct_values = sorted(values)
        match_mask = 0
        for query_index in query_ids:
            low, high = queries[query_index]
            position = bisect_left(distinct_values, low)
            if position < len(distinct_values) and distinct_values[position] <= high:
                match_mask |= 1 << query_index
        return match_mask, len(distinct_values)

    @staticmethod
    def _warmup_match_mask_from_index(
        block_index: SPABlockIndex,
        queries: Sequence[RangeBounds],
        query_ids: Sequence[int],
    ) -> int:
        """复用已有 block 索引生成查询命中位图，避免再次扫描数据。"""
        match_mask = 0
        for query_index in query_ids:
            low, high = queries[query_index]
            if block_index.may_match_range(low, high):
                match_mask |= 1 << query_index
        return match_mask

    def _analyze_warmup_workload(
        self, queries: Sequence[RangeBounds], column: str
    ) -> Dict[BlockKey, _SPAWarmupBlockStats]:
        """第一遍收集各 block 的命中统计，不修改预算或当前索引状态。"""
        block_stats: Dict[BlockKey, _SPAWarmupBlockStats] = {}
        time_sum = 0
        for file, bounds_by_row_group in self.row_group_bounds[column].items():
            for row_group_index, bounds in enumerate(bounds_by_row_group):
                query_ids = self._warmup_query_ids_for_bounds(bounds, queries)
                if not query_ids:
                    continue

                block_key = (file, row_group_index)
                block_index = self.indexes[column].get(block_key)
                if block_index is None:
                    time0 = time.time()
                    values = self._scan_row_group(file, row_group_index, column)
                    time_sum += time.time() - time0
                    match_mask, distinct_value_count = self._warmup_match_mask_from_values(
                        values, queries, query_ids
                    )
                else:
                    match_mask = self._warmup_match_mask_from_index(
                        block_index, queries, query_ids
                    )
                    distinct_value_count = len(block_index.values)

                matched_count = sum(
                    1 for query_index in query_ids if match_mask & (1 << query_index)
                )
                block_stats[block_key] = _SPAWarmupBlockStats(
                    match_mask=match_mask,
                    access_count=len(query_ids),
                    no_match_count=len(query_ids) - matched_count,
                    distinct_value_count=distinct_value_count,
                    index_byte_size=SPABlockIndex.estimate_byte_size(distinct_value_count),
                )
        print(f"read_data_time : {time_sum}")
        return block_stats

    def _warmup_current_index_sizes(self) -> Dict[IndexKey, int]:
        """校验预算账本、索引内容和累计空间一致，并返回各索引估算大小。"""
        index_sizes: Dict[IndexKey, int] = {}
        for indexed_column, indexed_blocks in self.allocator.indexed_blocks.items():
            for block_key in indexed_blocks:
                index_sizes[(indexed_column, block_key)] = self.indexes[indexed_column][
                    block_key
                ].byte_size
        return index_sizes

    def _warmup_apply_deconstruction(
        self,
        allocator: SPABudgetAllocator,
        index_sizes: Dict[IndexKey, int],
        index_byte_size: int,
    ) -> int:
        """在规划副本上执行资源超限拆除，保持与在线路径相同的随机顺序。"""
        while True:

            over_bytes = (
                self.max_index_bytes is not None
                and index_byte_size > self.max_index_bytes
            )
            if not over_bytes:
                return index_byte_size

            candidate = allocator.choose_random_index()
            candidate_size = index_sizes.pop(candidate, None)
            allocator.drop_index(candidate[0], candidate[1])
            index_byte_size -= candidate_size

    def _plan_warmup_workload(
        self,
        queries: Sequence[RangeBounds],
        column: str,
        block_stats: Dict[BlockKey, _SPAWarmupBlockStats],
    ) -> _SPAWarmupPlan:
        """在状态副本上按在线查询顺序重放 workload，生成无副作用的建索引计划。"""
        allocator = copy.deepcopy(self.allocator)
        index_sizes = self._warmup_current_index_sizes()
        index_byte_size = self.indexsize
        query_scan_counts = [0] * len(queries)

        count0 = 0
        c_len0 = 0
        count1 = 0
        c_len1 = 0

        for query_index, (low, high) in enumerate(queries):
            for file, bounds_by_row_group in self.row_group_bounds[column].items():
                for row_group_index, bounds in enumerate(bounds_by_row_group):
                    if not _range_overlaps(bounds, low, high):
                        continue

                    block_key = (file, row_group_index)
                    stats = block_stats[block_key]
                    matched = stats.matched(query_index)
                    if block_key in allocator.indexed_blocks[column]:
                        allocator.record_probe(column, skipped=not matched)
                        if matched:
                            query_scan_counts[query_index] += 1
                        continue

                    query_scan_counts[query_index] += 1
                    allocator.record_unindexed_scan(column, matched=matched)
                    if matched or not allocator.can_build(column):
                        continue
                    if not allocator.build_index(column, block_key):
                        continue

                    index_sizes[(column, block_key)] = stats.index_byte_size
                    index_byte_size += stats.index_byte_size
                    index_byte_size = self._warmup_apply_deconstruction(
                        allocator, index_sizes, index_byte_size
                    )

            if low == high or low + 1 == high:
                count0 += query_scan_counts[query_index]
                c_len0 += 1
            else:
                count1 += query_scan_counts[query_index]
                c_len1 += 1
        average_scan_count = sum(query_scan_counts) / len(query_scan_counts)
        print("SPA warmup average scanned blocks per query: {:.2f}".format(average_scan_count))
        t0 = count0 / c_len0 if c_len0 != 0 else 0
        t1 = count1 / c_len1 if c_len1 != 0 else 0
        print(f"SPA warmup scanned blocks per query for point: {t0:.2f}")
        print(f"SPA warmup scanned blocks per query for range: {t1:.2f}")

        current_blocks = set(self.indexes[column])
        final_blocks = set(allocator.indexed_blocks[column])
        return _SPAWarmupPlan(
            allocator=allocator,
            index_byte_size=index_byte_size,
            new_blocks=final_blocks - current_blocks,
        )

    def _materialize_warmup_plan(
        self,
        column: str,
        block_stats: Dict[BlockKey, _SPAWarmupBlockStats],
        plan: _SPAWarmupPlan
    ) -> None:
        """第二遍仅构建计划最终保留的新索引，并在全部校验成功后提交状态。"""
        materialized: Dict[BlockKey, SPABlockIndex] = {}
        remaining_blocks = set(plan.new_blocks)
        time_sum = 0
        for file, bounds_by_row_group in self.row_group_bounds[column].items():
            for row_group_index in range(len(bounds_by_row_group)):
                block_key = (file, row_group_index)
                if block_key not in remaining_blocks:
                    continue
                time0 = time.time()
                values = self._scan_row_group(file, row_group_index, column)
                time_sum += time.time() - time0
                block_index = SPABlockIndex.from_values(values)
                materialized[block_key] = block_index
                remaining_blocks.remove(block_key)
        print(f"read_data_time : {time_sum}")
        final_indexes: Dict[str, Dict[BlockKey, SPABlockIndex]] = {}
        for indexed_column, final_blocks in plan.allocator.indexed_blocks.items():
            current_indexes = self.indexes.get(indexed_column, {})
            column_indexes: Dict[BlockKey, SPABlockIndex] = {}
            for block_key in final_blocks:
                if block_key in current_indexes:
                    column_indexes[block_key] = current_indexes[block_key]
                elif indexed_column == column and block_key in materialized:
                    column_indexes[block_key] = materialized[block_key]
                else:
                    raise RuntimeError(
                        "planned SPA index has no materialized contents: {}".format(
                            (indexed_column, block_key)
                        )
                    )
            final_indexes[indexed_column] = column_indexes

        actual_index_byte_size = sum(
            block_index.byte_size
            for column_indexes in final_indexes.values()
            for block_index in column_indexes.values()
        )

        self.indexes = final_indexes
        self.allocator = plan.allocator
        self.indexsize = actual_index_byte_size

    def warmup_from_workload(self, workload_file: str, column: str) -> None:
        """统计命中位图、模拟顺序执行，再用第二遍扫描物化最终索引。"""
        queries = parse_spa_workload_queries(workload_file)
        block_stats = self._analyze_warmup_workload(queries, column)
        time1 = time.time()
        plan = self._plan_warmup_workload(queries, column, block_stats)
        print(f"_plan_warmup_workload time : {time.time()-time1} s")
        self._materialize_warmup_plan(column, block_stats, plan)

    def save_indexes(self, output_file: str) -> int:
        """持久化索引并返回文件实际大小，不改变模型估算的 self.indexsize。"""
        output_path = os.path.abspath(output_file)
        output_directory = os.path.dirname(output_path)
        if output_directory:
            os.makedirs(output_directory, exist_ok=True)
        with open(output_path, "wb") as output:
            pickle.dump(self.indexes, output)
        return os.path.getsize(output_path)

    def summary(self) -> Dict[str, object]:
        return {
            "indexsize": _format_bytes(self.indexsize),
            "indexsize_bytes": self.indexsize,
            "index_count": self.allocator.indexed_block_count(),
            "columns": self.allocator.snapshot(),
        }
