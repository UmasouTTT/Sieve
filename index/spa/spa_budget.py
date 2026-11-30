"""SPA 预算核心逻辑。

该模块实现论文 "SPA: Economical and Workload-Driven Indexing for Data Analytics"
描述的成本-收益反馈闭环。
模块刻意不依赖 Parquet、PyArrow 或 bitarray。
"""

from __future__ import annotations

from dataclasses import dataclass
import random
from typing import Dict, Iterable, Optional, Set, Tuple


BlockKey = Tuple[str, int]


@dataclass
class SPACostModel:
    """SPA proof-of-concept 使用的成本参数。"""

    deposit_factor: float = 0.1
    reinvest_factor: float = 0.5
    scan_cost: float = 1.0
    build_cost: float = 1.0
    probe_cost: float = 0.01

    def __post_init__(self) -> None:
        for name in (
            "deposit_factor",
            "reinvest_factor",
            "scan_cost",
            "build_cost",
            "probe_cost",
        ):
            value = getattr(self, name)
            if value < 0:
                raise ValueError("{} must be non-negative".format(name))

    def effective_scan_cost(self, scan_cost: Optional[float] = None) -> float:
        return self.scan_cost if scan_cost is None else float(scan_cost)

    def effective_build_cost(self, build_cost: Optional[float] = None) -> float:
        return self.build_cost if build_cost is None else float(build_cost)

    def effective_probe_cost(self, probe_cost: Optional[float] = None) -> float:
        return self.probe_cost if probe_cost is None else float(probe_cost)


@dataclass
class SPAColumnStats:
    """一个 SPA 管理列的可观测计数器。"""

    scanned_blocks: int = 0
    no_match_scans: int = 0
    probed_indexes: int = 0
    helpful_index_probes: int = 0
    unhelpful_index_probes: int = 0
    built_indexes: int = 0
    dropped_indexes: int = 0


class SPABudgetAllocator:
    """维护每列预算和索引归属。

    该分配器遵循论文中的简单版本：

    * 未建索引 block 被扫描且谓词无命中时，给该列预算增加 fd * tscan。
    * 已有索引成功跳过 block 时，给该列预算增加 fr * (tscan - tprobe)。
    * 已有索引未能跳过 block 时，从预算扣除 tprobe 作为无效 probe 惩罚。
    * 只有当列预算足够支付 tbuild 时，才允许给一个 block 构建索引。
    """

    def __init__(
        self,
        columns: Optional[Iterable[str]] = None,
        cost_model: Optional[SPACostModel] = None,
        random_seed: Optional[int] = None,
    ) -> None:
        self.cost_model = cost_model or SPACostModel()
        self.budgets: Dict[str, float] = {}
        self.indexed_blocks: Dict[str, Set[BlockKey]] = {}
        self.stats: Dict[str, SPAColumnStats] = {}
        self.random = random.Random(random_seed)
        for column in columns or []:
            self.ensure_column(column)

    def ensure_column(self, column: str) -> None:
        if column not in self.budgets:
            self.budgets[column] = 0.0
            self.indexed_blocks[column] = set()
            self.stats[column] = SPAColumnStats()

    def record_unindexed_scan(
        self,
        column: str,
        matched: bool,
        scan_cost: Optional[float] = None,
    ) -> float:
        """记录一次未建索引 block 的扫描。"""
        self.stats[column].scanned_blocks += 1
        if not matched:
            self.stats[column].no_match_scans += 1
            self.budgets[column] += (
                self.cost_model.deposit_factor
                * self.cost_model.effective_scan_cost(scan_cost)
            )
        return self.budgets[column]

    def record_probe(
        self,
        column: str,
        skipped: bool,
        scan_cost: Optional[float] = None,
        probe_cost: Optional[float] = None,
    ) -> float:
        """记录已有 SPA block 索引的探测结果。"""
        tscan = self.cost_model.effective_scan_cost(scan_cost)
        tprobe = self.cost_model.effective_probe_cost(probe_cost)
        self.stats[column].probed_indexes += 1
        if skipped:
            self.stats[column].helpful_index_probes += 1
            self.budgets[column] += self.cost_model.reinvest_factor * max(
                tscan - tprobe, 0.0
            )
        else:
            self.stats[column].unhelpful_index_probes += 1
            self.budgets[column] -= tprobe
        return self.budgets[column]

    def can_build(self, column: str, build_cost: Optional[float] = None) -> bool:
        return self.budgets[column] >= self.cost_model.effective_build_cost(build_cost)

    def build_index(
        self,
        column: str,
        block_key: BlockKey,
        build_cost: Optional[float] = None,
    ) -> bool:
        """尝试花费预算为一个 block 构建索引。"""
        if block_key in self.indexed_blocks[column]:
            return False
        tbuild = self.cost_model.effective_build_cost(build_cost)
        if self.budgets[column] < tbuild:
            return False
        self.budgets[column] -= tbuild
        self.indexed_blocks[column].add(block_key)
        self.stats[column].built_indexes += 1
        return True

    def drop_index(self, column: str, block_key: BlockKey) -> bool:
        """从分配器状态中删除一个 block 索引。"""
        self.indexed_blocks[column].remove(block_key)
        self.stats[column].dropped_indexes += 1
        return True

    def indexed_block_count(self, column: Optional[str] = None) -> int:
        if column is not None:
            self.ensure_column(column)
            return len(self.indexed_blocks[column])
        return sum(len(blocks) for blocks in self.indexed_blocks.values())


    def choose_random_index(self) -> Optional[Tuple[str, BlockKey]]:
        """随机选择一个当前已建索引。"""
        column, blocks = next(iter(self.indexed_blocks.items()))
        block_key = self.random.choice(tuple(blocks))
        return column, block_key

    def snapshot(self) -> Dict[str, Dict[str, object]]:
        """返回预算、索引数量和计数器视图。"""
        result: Dict[str, Dict[str, object]] = {}
        for column in sorted(self.budgets):
            result[column] = {
                "budget": self.budgets[column],
                "indexed_blocks": len(self.indexed_blocks[column]),
                "stats": self.stats[column].__dict__.copy(),
            }
        return result
