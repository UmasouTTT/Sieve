"""SPA 预算核心逻辑。  # 本文件实现论文中 Smooth Predicate Acceleration 的经济预算模型。

该模块实现论文 "SPA: Economical and Workload-Driven Indexing for Data Analytics"
描述的成本-收益反馈闭环。  # 这里把论文里的预算 bc 抽象成可单测的纯 Python 类。
模块刻意不依赖 Parquet、PyArrow 或 bitarray。  # 这样即使实验环境缺少重型运行时依赖，也能测试核心算法。
"""

from __future__ import annotations  # 推迟解析类型注解，避免运行时前向引用问题。

from dataclasses import dataclass  # 引入 dataclass，减少只保存字段的样板代码。
import random  # 引入随机数模块，用于论文中内存压力下的随机索引拆除策略。
from typing import Dict, Iterable, Optional, Set, Tuple  # 引入类型标注，让预算状态结构更清晰。


BlockKey = Tuple[str, int]  # 定义块标识：(文件路径, row group 编号)。


@dataclass  # 自动生成初始化函数，适合保存 SPA 成本超参数。
class SPACostModel:  # 定义 SPA 的成本模型，对应论文中的 fd、fr、tscan、tbuild、tprobe。
    """SPA proof-of-concept 使用的成本参数。  # 这些值决定预算增长、扣减和建索引门槛。"""

    deposit_factor: float = 0.1  # fd：无命中扫描后，愿意额外投入的扫描成本比例。
    reinvest_factor: float = 0.5  # fr：索引成功跳过 block 后，把节省成本的多少比例再投资。
    scan_cost: float = 1.0  # tscan：扫描一个 row group 的归一化成本。
    build_cost: float = 1.0  # tbuild：构建一个 row group 索引的归一化成本。
    probe_cost: float = 0.01  # tprobe：探测一个已有 block 索引的归一化成本。

    def __post_init__(self) -> None:  # dataclass 初始化后执行参数合法性检查。
        for name in (  # 遍历所有成本参数名，统一检查是否为非负数。
            "deposit_factor",  # 检查 fd。
            "reinvest_factor",  # 检查 fr。
            "scan_cost",  # 检查 tscan。
            "build_cost",  # 检查 tbuild。
            "probe_cost",  # 检查 tprobe。
        ):  # 参数名元组结束。
            value = getattr(self, name)  # 取出当前参数的实际值。
            if value < 0:  # SPA 成本和比例不能为负。
                raise ValueError("{} must be non-negative".format(name))  # 发现非法参数就立即报错。

    def effective_scan_cost(self, scan_cost: Optional[float] = None) -> float:  # 计算本次扫描使用的 tscan。
        return self.scan_cost if scan_cost is None else float(scan_cost)  # 未传入覆盖值时使用默认成本。

    def effective_build_cost(self, build_cost: Optional[float] = None) -> float:  # 计算本次建索引使用的 tbuild。
        return self.build_cost if build_cost is None else float(build_cost)  # 未传入覆盖值时使用默认成本。

    def effective_probe_cost(self, probe_cost: Optional[float] = None) -> float:  # 计算本次探测使用的 tprobe。
        return self.probe_cost if probe_cost is None else float(probe_cost)  # 未传入覆盖值时使用默认成本。


@dataclass  # 自动生成统计对象的初始化函数。
class SPAColumnStats:  # 保存一个列上的 SPA 运行统计信息。
    """一个 SPA 管理列的可观测计数器。  # 这些计数器用于调试和实验结果解释。"""

    scanned_blocks: int = 0  # 无 SPA 索引时实际扫描过的 block 数。
    no_match_scans: int = 0  # 扫描后发现谓词无命中的 block 数，也是可积累预算的机会。
    probed_indexes: int = 0  # 已有索引被 probe 的次数。
    helpful_index_probes: int = 0  # probe 后成功跳过 block 的次数。
    unhelpful_index_probes: int = 0  # probe 后仍需扫描 block 的次数。
    built_indexes: int = 0  # 成功构建的 block 索引数量。
    dropped_indexes: int = 0  # 因 deconstruction 被删除的 block 索引数量。


class SPABudgetAllocator:  # 实现 SPA 的每列预算账本和 block 索引归属记录。
    """维护每列预算和索引归属。  # 这是论文算法中 bc 的代码化实现。

    该分配器遵循论文中的简单版本：  # 以下规则对应论文 Section IV 的 proof-of-concept。

    * 未建索引 block 被扫描且谓词无命中时，给该列预算增加 fd * tscan。
    * 已有索引成功跳过 block 时，给该列预算增加 fr * (tscan - tprobe)。
    * 已有索引未能跳过 block 时，从预算扣除 tprobe 作为无效 probe 惩罚。
    * 只有当列预算足够支付 tbuild 时，才允许给一个 block 构建索引。
    """

    def __init__(  # 初始化 SPA 预算分配器。
        self,  # 当前分配器实例。
        columns: Optional[Iterable[str]] = None,  # 可选的初始列集合。
        cost_model: Optional[SPACostModel] = None,  # 可选成本模型；未传入则使用默认论文示例参数。
        random_seed: Optional[int] = None,  # 可选随机种子，用于让随机拆除策略可复现。
    ) -> None:  # 初始化函数不返回值。
        self.cost_model = cost_model or SPACostModel()  # 保存成本模型，没有传入时创建默认模型。
        self.budgets: Dict[str, float] = {}  # 保存每列当前预算 bc。
        self.indexed_blocks: Dict[str, Set[BlockKey]] = {}  # 保存每列已经建索引的 block 集合。
        self.stats: Dict[str, SPAColumnStats] = {}  # 保存每列的运行统计计数器。
        self.random = random.Random(random_seed)  # 创建独立随机源，避免影响全局 random 状态。
        for column in columns or []:  # 遍历调用方传入的初始列。
            self.ensure_column(column)  # 为每个初始列创建预算、索引集合和统计对象。

    def ensure_column(self, column: str) -> None:  # 确保某列已经在账本里注册。
        if column not in self.budgets:  # 如果该列还没有预算记录。
            self.budgets[column] = 0.0  # 将该列初始预算 bc 设为 0。
            self.indexed_blocks[column] = set()  # 初始化该列已建索引 block 集合。
            self.stats[column] = SPAColumnStats()  # 初始化该列统计计数器。

    def record_unindexed_scan(  # 记录一次“没有 SPA 索引，因此实际扫描 block”的事件。
        self,  # 当前分配器实例。
        column: str,  # 当前谓词所在列名。
        matched: bool,  # 扫描后谓词是否在该 block 中命中至少一条记录。
        scan_cost: Optional[float] = None,  # 可选的本次扫描成本覆盖值。
    ) -> float:  # 返回更新后的列预算。
        """记录一次未建索引 block 的扫描。  # 若扫描后无命中，则这是未来建索引可获益的证据。"""
        # self.ensure_column(column)  # 确保该列已经初始化。
        self.stats[column].scanned_blocks += 1  # 累加未建索引扫描次数。
        if not matched:  # 只有 block 无命中时，SPA 认为这里的索引可以帮助跳过扫描。
            self.stats[column].no_match_scans += 1  # 累加无命中扫描次数。
            self.budgets[column] += (  # 按论文规则向预算 bc 充值。
                self.cost_model.deposit_factor  # 使用 fd 作为充值比例。
                * self.cost_model.effective_scan_cost(scan_cost)  # 充值金额为 fd * tscan。
            )  # 预算充值表达式结束。
        return self.budgets[column]  # 返回该列当前预算，便于调用方观察。

    def record_probe(  # 记录一次已有 SPA block 索引的 probe 结果。
        self,  # 当前分配器实例。
        column: str,  # 当前谓词所在列名。
        skipped: bool,  # 索引是否成功证明 block 无命中并跳过扫描。
        scan_cost: Optional[float] = None,  # 可选的本次扫描成本覆盖值。
        probe_cost: Optional[float] = None,  # 可选的本次 probe 成本覆盖值。
    ) -> float:  # 返回更新后的列预算。
        """记录已有 SPA block 索引的探测结果。  # probe 成功则 reinvest，失败则扣罚。"""
        # self.ensure_column(column)  # 确保该列已经初始化。
        tscan = self.cost_model.effective_scan_cost(scan_cost)  # 计算本次使用的扫描成本。
        tprobe = self.cost_model.effective_probe_cost(probe_cost)  # 计算本次使用的 probe 成本。
        self.stats[column].probed_indexes += 1  # 累加已有索引 probe 次数。
        if skipped:  # 如果索引成功跳过 block。
            self.stats[column].helpful_index_probes += 1  # 累加有用 probe 次数。
            self.budgets[column] += self.cost_model.reinvest_factor * max(  # 把节省成本的一部分再投资进预算。
                tscan - tprobe, 0.0  # 节省成本为扫描成本减去 probe 成本，并防止为负。
            )  # reinvest 表达式结束。
        else:  # 如果索引没有跳过 block，仍然需要扫描。
            self.stats[column].unhelpful_index_probes += 1  # 累加无用 probe 次数。
            self.budgets[column] -= tprobe  # 按论文规则扣除 probe 惩罚，抑制非选择性索引增长。
        return self.budgets[column]  # 返回该列当前预算。

    def can_build(self, column: str, build_cost: Optional[float] = None) -> bool:  # 判断预算是否足以建索引。
        # self.ensure_column(column)  # 确保该列已经初始化。
        return self.budgets[column] >= self.cost_model.effective_build_cost(build_cost)  # 预算达到 tbuild 才允许构建。

    def build_index(  # 尝试为某列某个 block 消耗预算并登记索引。
        self,  # 当前分配器实例。
        column: str,  # 当前列名。
        block_key: BlockKey,  # 目标 block 标识。
        build_cost: Optional[float] = None,  # 可选的本次建索引成本覆盖值。
    ) -> bool:  # 返回是否成功构建。
        """尝试花费预算为一个 block 构建索引。  # 这里只更新预算账本，具体索引内容由调用方保存。"""
        # self.ensure_column(column)  # 确保该列已经初始化。
        if block_key in self.indexed_blocks[column]:  # 如果这个 block 已经登记过索引。
            return False  # 避免重复构建和重复扣预算。
        tbuild = self.cost_model.effective_build_cost(build_cost)  # 计算本次构建成本。
        if self.budgets[column] < tbuild:  # 如果当前预算不足以支付构建成本。
            return False  # 拒绝构建，保持平滑、成本有界。
        self.budgets[column] -= tbuild  # 构建成功前先从预算中扣除 tbuild。
        self.indexed_blocks[column].add(block_key)  # 记录该 block 已经由 SPA 建索引。
        self.stats[column].built_indexes += 1  # 累加成功构建索引数量。
        return True  # 告诉调用方可以真正安装索引内容。

    def drop_index(self, column: str, block_key: BlockKey) -> bool:  # 从账本中删除一个已建索引。
        """从分配器状态中删除一个 block 索引。  # 对应 SPA 的 index deconstruction。"""
        # self.ensure_column(column)  # 确保该列已经初始化。
        # if block_key not in self.indexed_blocks[column]:  # 如果该 block 本来没有登记索引。
        #     return False  # 无需删除，返回失败。
        self.indexed_blocks[column].remove(block_key)  # 从已建索引集合中移除该 block。
        self.stats[column].dropped_indexes += 1  # 累加删除索引数量。
        return True  # 返回删除成功。

    def indexed_block_count(self, column: Optional[str] = None) -> int:  # 统计已建索引 block 数。
        if column is not None:  # 如果调用方只关心某一列。
            self.ensure_column(column)  # 确保该列已经初始化。
            return len(self.indexed_blocks[column])  # 返回该列索引数量。
        return sum(len(blocks) for blocks in self.indexed_blocks.values())  # 返回所有列索引数量总和。

    # def choose_random_index(self) -> Optional[Tuple[str, BlockKey]]:  # 随机选择一个已建索引用于拆除。
    #     """随机选择一个当前已建索引。  # 复现论文 proof-of-concept 的简单 deconstruction 策略。"""
    #     candidates = [  # 构造所有可被随机拆除的索引候选。
    #         (column, block_key)  # 候选项保存列名和 block 标识。
    #         for column, blocks in self.indexed_blocks.items()  # 遍历每列的已建索引集合。
    #         for block_key in blocks  # 遍历当前列中的每个已建索引 block。
    #     ]  # 候选列表构造结束。
    #     if not candidates:  # 如果当前没有任何索引。
    #         return None  # 返回空，表示无索引可拆。
    #     return self.random.choice(candidates)  # 从候选列表中随机选择一个索引。
    
    def choose_random_index(self) -> Optional[Tuple[str, BlockKey]]:  # 随机选择一个已建索引用于拆除。
        """随机选择一个当前已建索引。  # 复现论文 proof-of-concept 的简单 deconstruction 策略。"""
        # if not self.indexed_blocks:
        #     return None
        column, blocks = next(iter(self.indexed_blocks.items()))
        # if not blocks:
        #     return None
        block_key = self.random.choice(tuple(blocks))
        return column, block_key

    def snapshot(self) -> Dict[str, Dict[str, object]]:  # 导出预算账本的可序列化快照。
        """返回预算、索引数量和计数器视图。  # 用于实验输出和调试观察。"""
        result: Dict[str, Dict[str, object]] = {}  # 初始化结果字典。
        for column in sorted(self.budgets):  # 按列名排序，保证输出稳定。
            result[column] = {  # 为当前列写入摘要信息。
                "budget": self.budgets[column],  # 当前列预算 bc。
                "indexed_blocks": len(self.indexed_blocks[column]),  # 当前列已建索引 block 数。
                "stats": self.stats[column].__dict__.copy(),  # 当前列统计计数器的普通字典副本。
            }  # 当前列摘要结束。
        return result  # 返回完整快照。
