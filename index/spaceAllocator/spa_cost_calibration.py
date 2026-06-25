"""SPA 成本自动标定辅助函数。  # 通过真实访问随机采样的 row group 来估计 tscan、tbuild 和 tprobe。"""

from __future__ import annotations  # 延迟解析类型注解，避免运行时循环导入问题。

from dataclasses import dataclass  # 导入 dataclass，用于保存标定结果。
import random  # 导入 random，用于随机采样 row group。
from time import perf_counter  # 导入高精度计时器，用于测量短时间 CPU/IO 成本。
from typing import TYPE_CHECKING, List, Optional, Sequence, Tuple  # 导入类型注解工具。

from index.spaIndex import SPABlockIndex  # 导入 SPA 的单块索引实现，用于测量建索引和 probe 成本。

if TYPE_CHECKING:  # 仅在类型检查阶段导入 RootSPAIndex，避免运行时额外依赖。
    from index.spaIndex import RootSPAIndex  # 导入 SPA 根索引类型，便于给函数参数标注类型。

BlockKey = Tuple[str, int]  # 定义 block 标识：(文件路径, row group 编号)。
MIN_MEASURED_COST = 1e-12  # 为所有测得成本设置一个极小下界，避免极端情况下出现 0。


@dataclass(frozen=True)  # 使用不可变 dataclass 保存一次完整标定的结果。
class SPACalibratedCosts:  # 定义 SPA 自动标定后的成本结果。
    scan_cost: float  # tscan：扫描单个 row group 的平均时间。
    build_cost: float  # tbuild：基于一个已读 row group 构建 block 索引的平均时间。
    probe_cost: float  # tprobe：对单个 block 索引执行一次 probe 的平均 CPU 时间。
    sampled_blocks: int  # 本次标定实际采样了多少个 row group。
    probe_iterations: int  # 每个 sampled block 上平均使用了多少次 probe 来平滑计时误差。
    used_fallback: bool = False  # 标记本次是否因为无法采样而退回到手工兜底值。


def _mean_or_none(values: Sequence[float]) -> Optional[float]:  # 计算一组样本的平均值。
    if not values:  # 如果样本为空。
        return None  # 返回 None，交给上层决定是否使用兜底值。
    return sum(values) / len(values)  # 返回普通算术平均值。


def _resolve_cost(measured_cost: Optional[float], fallback_cost: Optional[float]) -> Tuple[float, bool]:  # 把测量值或兜底值归一化为最终成本。
    if measured_cost is not None:  # 如果本次标定成功测到了成本。
        return max(float(measured_cost), MIN_MEASURED_COST), False  # 优先使用真实测量值，并保证它严格大于 0。
    if fallback_cost is not None:  # 如果没测到，但调用方提供了手工兜底值。
        return max(float(fallback_cost), MIN_MEASURED_COST), True  # 使用兜底值，并标记发生了 fallback。
    return MIN_MEASURED_COST, True  # 如果两者都没有，就返回极小正数，避免后续预算模型除零或完全失效。


def _collect_block_candidates(spa: "RootSPAIndex", column: str) -> List[BlockKey]:  # 枚举某列所有可采样的 row group。
    if hasattr(spa, "_ensure_metadata"):  # 如果索引对象提供了懒加载元数据接口。
        spa._ensure_metadata(column)  # 先确保该列的 row group min/max 元数据已经加载完毕。
    candidates: List[BlockKey] = []  # 初始化候选 block 列表。
    for file, bounds_list in spa.row_group_bounds.get(column, {}).items():  # 遍历该列下每个文件的 row group 边界列表。
        for row_group_index in range(len(bounds_list)):  # 逐个 row group 生成唯一的 block_key。
            candidates.append((file, row_group_index))  # 将当前 block_key 加入候选集合。
    return candidates  # 返回全部候选 block。


def _choose_sampled_blocks(  # 在候选 block 中随机选出一批用于标定。
    candidates: Sequence[BlockKey],  # 输入候选 block 列表。
    random_seed: int,  # 传入随机种子，保证实验可复现。
    min_sample_blocks: int,  # 至少采样多少个 block。
    max_sample_blocks: int,  # 至多采样多少个 block。
) -> List[BlockKey]:  # 返回本次真正被选中的 block 列表。
    if not candidates:  # 如果没有任何可采样 block。
        return []  # 直接返回空列表。
    rng = random.Random(random_seed)  # 创建独立随机源，避免影响全局 random 状态。
    lower = min(len(candidates), max(1, int(min_sample_blocks)))  # 计算随机采样数量的下界。
    upper = min(len(candidates), max(lower, int(max_sample_blocks)))  # 计算随机采样数量的上界，并确保不小于下界。
    sample_count = rng.randint(lower, upper)  # 在上下界之间随机选择本次采样 block 数量。
    return rng.sample(list(candidates), sample_count)  # 从候选集中无放回地抽取这些 block。


def _build_probe_queries(block_index: SPABlockIndex, probe_iterations: int) -> List[Tuple[str, float, float]]:  # 基于真实 block 索引构造 probe 查询集合。
    values = block_index.values  # 取出当前 block 索引中的有序去重值列表。
    if values:  # 如果当前 block 至少有一个可索引值。
        left = values[0]  # 取最小值作为左边界。
        right = values[-1]  # 取最大值作为右边界。
        middle = values[len(values) // 2]  # 取中位附近的值作为点查样本。
        span = max(right - left, 1.0)  # 计算一个非零跨度，用于构造越界 miss 查询。
        base_queries = [  # 构造一组既有命中也有未命中的 probe 查询。
            ("point", left, left),  # 用最小值做一次 point probe。
            ("point", middle, middle),  # 用中间值再做一次 point probe。
            ("range", left, left),  # 用最小值做一次单点范围 probe。
            ("range", middle, right),  # 用中段到右端的范围 probe 模拟常见范围查询。
            ("range", left, right),  # 用全覆盖范围 probe 模拟必命中的情况。
            ("range", left - span, left - span),  # 用左侧越界范围 probe 模拟 miss。
            ("range", right + span, right + span),  # 用右侧越界范围 probe 再模拟一次 miss。
        ]  # 基础 probe 查询模板构造结束。
    else:  # 如果当前 block 没有任何可索引值。
        base_queries = [  # 退化为几次固定的空索引 probe。
            ("point", 0.0, 0.0),  # 做一次 point probe。
            ("range", -1.0, -1.0),  # 做一次左侧 miss probe。
            ("range", 0.0, 0.0),  # 再做一次单点范围 probe。
        ]  # 空索引 probe 模板构造结束。
    queries: List[Tuple[str, float, float]] = []  # 初始化最终 probe 查询列表。
    while len(queries) < probe_iterations:  # 持续复制基础模板，直到达到目标 probe 次数。
        queries.extend(base_queries)  # 追加一轮 probe 模板。
    return queries[:probe_iterations]  # 截断到恰好 probe_iterations 次。


def calibrate_spa_costs(  # 通过真实采样 row group 自动标定 SPA 的三类成本。
    spa: "RootSPAIndex",  # 输入已经初始化元数据的 SPA 索引对象。
    column: str,  # 指定要标定的目标列。
    random_seed: int = 0,  # 使用固定随机种子保证可复现。
    min_sample_blocks: int = 4,  # 默认至少随机采样 4 个 block。
    max_sample_blocks: int = 16,  # 默认至多随机采样 16 个 block。
    build_repeat_count: int = 8,  # 每个 sampled block 上重复构建若干次索引，平滑短时间测量误差。
    probe_repeat_count: int = 128,  # 每个 sampled block 上重复 probe 多次，得到更稳定的均值。
    fallback_scan_cost: Optional[float] = None,  # 当无法采样时，允许调用方提供 tscan 兜底值。
    fallback_build_cost: Optional[float] = None,  # 当无法采样时，允许调用方提供 tbuild 兜底值。
    fallback_probe_cost: Optional[float] = None,  # 当无法采样时，允许调用方提供 tprobe 兜底值。
) -> SPACalibratedCosts:  # 返回本次自动标定得到的完整成本结果。
    sampled_blocks = _choose_sampled_blocks(  # 先从全部候选 block 里随机抽样出本次要访问的 row group。
        _collect_block_candidates(spa, column),  # 传入当前列下所有可采样的 block。
        random_seed=random_seed,  # 传入随机种子。
        min_sample_blocks=min_sample_blocks,  # 传入采样数量下界。
        max_sample_blocks=max_sample_blocks,  # 传入采样数量上界。
    )  # block 采样流程结束。
    build_repeat_count = max(1, int(build_repeat_count))  # 保证建索引重复次数至少为 1。
    probe_repeat_count = max(1, int(probe_repeat_count))  # 保证 probe 重复次数至少为 1。
    scan_samples: List[float] = []  # 保存每次真实扫描 row group 的耗时样本。
    build_samples: List[float] = []  # 保存每次构建 block 索引的平均耗时样本。
    probe_samples: List[float] = []  # 保存每次 probe 单个 block 索引的平均耗时样本。
    for file, row_group_index in sampled_blocks:  # 逐个访问被随机抽中的 row group。
        scan_start = perf_counter()  # 记录本次真实扫描开始时间。
        values = spa._scan_row_group(file, row_group_index, column)  # 真实读取当前 row group 的目标列值。
        scan_samples.append(perf_counter() - scan_start)  # 保存本次扫描耗时样本。
        build_start = perf_counter()  # 记录本次建索引测量开始时间。
        block_index = SPABlockIndex()  # 先准备一个占位 block 索引对象，保证循环外一定有值可用。
        for _ in range(build_repeat_count):  # 对同一个真实 row group 的值重复构建若干次索引。
            block_index = SPABlockIndex.from_values(values)  # 用真实扫描得到的值构建 SPA block 索引。
        build_samples.append((perf_counter() - build_start) / build_repeat_count)  # 保存“单次构建”的平均耗时。
        probe_queries = _build_probe_queries(block_index, probe_repeat_count)  # 基于刚构建好的真实 block 索引生成 probe 查询集合。
        probe_start = perf_counter()  # 记录 probe 测量开始时间。
        for probe_kind, low, high in probe_queries:  # 逐个执行 probe 查询，累积真实 CPU 时间。
            if probe_kind == "point":  # 如果当前查询是 point probe。
                block_index.may_match_point(low)  # 执行 point probe。
            else:  # 否则当前查询是 range probe。
                block_index.may_match_range(low, high)  # 执行 range probe。
        probe_samples.append((perf_counter() - probe_start) / len(probe_queries))  # 保存“单次 probe”的平均耗时。
    scan_cost, scan_fallback = _resolve_cost(_mean_or_none(scan_samples), fallback_scan_cost)  # 归一化 tscan，并在必要时使用兜底值。
    build_cost, build_fallback = _resolve_cost(_mean_or_none(build_samples), fallback_build_cost)  # 归一化 tbuild，并在必要时使用兜底值。
    probe_cost, probe_fallback = _resolve_cost(_mean_or_none(probe_samples), fallback_probe_cost)  # 归一化 tprobe，并在必要时使用兜底值。
    return SPACalibratedCosts(  # 返回一次完整的自动标定结果。
        scan_cost=scan_cost,  # 写入最终的 tscan。
        build_cost=build_cost,  # 写入最终的 tbuild。
        probe_cost=probe_cost,  # 写入最终的 tprobe。
        sampled_blocks=len(sampled_blocks),  # 记录这次真正访问了多少个 row group。
        probe_iterations=probe_repeat_count,  # 记录每个 sampled block 平均做了多少次 probe。
        used_fallback=scan_fallback or build_fallback or probe_fallback,  # 标记本次是否有任何一项成本使用了兜底值。
    )  # 标定结果构造结束。
