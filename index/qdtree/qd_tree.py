from __future__ import annotations

import bisect
from typing import List, Tuple, Optional, Sequence

import numpy as np

# 类型别名：一维场景下大幅简化
Box = Tuple[int, int]  # 半开区间 [low, high)
KDNode = List[object]  # [domain: Box, size: int, records: np.ndarray]


def _validate_inputs(
    dataset: Sequence[int],
    queryset: Sequence[Box],
    domains: Box,
    min_block_size: int,
) -> Tuple[np.ndarray, List[Box], Box]:
    """统一校验输入合法性，一维场景下精简校验逻辑。"""
    # 校验数据集：必须是一维整数数组
    data = np.asarray(dataset, dtype=int)
    if data.ndim != 1:
        raise ValueError("一维场景下 dataset 必须是一维整数序列")

    # 校验查询集
    if not queryset:
        raise ValueError("queryset 至少包含 1 个查询")
    queries: List[Box] = []
    for q in queryset:
        low, high = int(q[0]), int(q[1])
        if low > high:
            raise ValueError(f"查询区间非法: {q}, low 不能大于 high")
        queries.append((low, high))

    # 校验全局值域
    dom_low, dom_high = int(domains[0]), int(domains[1])
    if dom_low > dom_high:
        raise ValueError(f"全局值域非法: {domains}, low 不能大于 high")
    if data.size > 0 and (data.min() < dom_low or data.max() >= dom_high):
        raise ValueError("存在数据超出全局值域范围")

    # 校验最小块大小
    if min_block_size <= 0:
        raise ValueError("min_block_size 必须为正整数")

    return data, queries, (dom_low, dom_high)


def _prepare_query_index(queries: List[Box]) -> Tuple[List[int], List[int]]:
    """预处理查询端点排序数组，为二分法快速统计相交数做准备。
    
    原理：
    - 相交条件：区间 [n_low, n_high) 与 [q_low, q_high) 相交
      当且仅当 n_low < q_high 且 q_low < n_high
    - 反向推导：不相交 = 完全左偏(q_high <= n_low) + 完全右偏(q_low >= n_high)
    - 对左右端点分别排序后，可用二分在 O(logN) 内算出两类不相交查询数
    """
    q_lows = sorted(q[0] for q in queries)  # 所有查询左端点升序
    q_highs = sorted(q[1] for q in queries)  # 所有查询右端点升序
    return q_lows, q_highs


def skip_for_node(
    node_domain: Box,
    node_size: int,
    q_lows: List[int],
    q_highs: List[int],
) -> int:
    """O(logN) 计算单个节点的总跳过元组数。
    
    返回值对应论文中的 C(P_i) = 可跳过查询数 × 节点元组数
    """
    n_low, n_high = node_domain
    total_queries = len(q_lows)

    # 1. 完全在节点左侧的查询：q_high <= n_low
    left_skip_count = bisect.bisect_right(q_highs, n_low)
    # 2. 完全在节点右侧的查询：q_low >= n_high
    right_skip_count = total_queries - bisect.bisect_left(q_lows, n_high)

    # 可跳过的查询总数 = 左偏 + 右偏
    skippable_queries = left_skip_count + right_skip_count
    return skippable_queries * node_size


def generate_candidate_cuts(queries: List[Box]) -> List[int]:
    """从查询端点生成候选切分点，去重后升序排列。
    
    Qd-tree 核心原则：只使用查询中真实出现的边界作为切分点，
    保证每次切分都能带来实际的跳过收益。
    """
    cuts = set()
    for low, high in queries:
        cuts.add(low)
        cuts.add(high)
    return sorted(cuts)


def split_domain(domain: Box, split_value: int) -> Tuple[Box, Box]:
    """将一维半开区间按切分值拆分为左右两个子区间。"""
    low, high = domain
    return (low, split_value), (split_value, high)


def split_dataset(data: np.ndarray, split_value: int) -> Tuple[np.ndarray, np.ndarray]:
    """按切分值拆分数据集，严格匹配半开区间约定：左 < 切分点 <= 右。"""
    mask = data < split_value
    return data[mask], data[~mask]


def try_split(
    node: KDNode,
    split_value: int,
    q_lows: List[int],
    q_highs: List[int],
    min_block_size: int,
) -> Tuple[bool, int]:
    """评估单个候选切分：返回 (是否合法, 分裂后总跳过收益)。
    
    合法条件：
    1. 切分点严格在节点值域内部
    2. 分裂后两个子块都满足最小块大小约束
    """
    domain, size, data = node  # type: ignore
    low, high = domain  # type: ignore

    # 切分点必须严格在节点区间内
    if not (low < split_value < high):
        return False, 0

    left_data, right_data = split_dataset(data, split_value)
    left_size = len(left_data)
    right_size = len(right_data)

    # 子块大小约束
    if left_size < min_block_size or right_size < min_block_size:
        return False, 0

    # 计算分裂后两个子节点的总跳过收益
    left_domain, right_domain = split_domain(domain, split_value)
    total_skip = (
        skip_for_node(left_domain, left_size, q_lows, q_highs)
        + skip_for_node(right_domain, right_size, q_lows, q_highs)
    )
    return True, total_skip


def apply_split(nodes: List[KDNode], node_idx: int, split_value: int) -> None:
    """原地应用切分：原位置替换为左子节点，末尾追加右子节点。"""
    domain, _, data = nodes[node_idx]  # type: ignore
    left_domain, right_domain = split_domain(domain, split_value)  # type: ignore
    left_data, right_data = split_dataset(data, split_value)  # type: ignore

    # 原位置替换为左子节点
    nodes[node_idx] = [left_domain, len(left_data), left_data]
    # 追加右子节点
    nodes.append([right_domain, len(right_data), right_data])


def _node_to_list(node: KDNode) -> List[object]:
    """将节点转为纯 Python list 格式，便于测试与序列化。"""
    domain, size, data = node  # type: ignore
    return [list(domain), int(size), data.tolist()]  # type: ignore


def Qd_tree_greedy(
    dataset: Sequence[int],
    queryset: Sequence[Box],
    domains: Box,
    min_block_size: int,
    *,
    return_numpy: bool = False,
) -> List[KDNode]:
    """一维整数场景下的 Qd-tree 贪心构建主函数。

    算法流程：
    1. 从覆盖全值域的根节点开始，包含全部数据
    2. 每轮遍历所有叶子节点，对每个节点评估所有候选切分
    3. 选择使跳过收益增益最大的合法切分执行分裂
    4. 重复直到没有任何节点能通过分裂提升总收益
    """
    # 1. 输入校验与标准化
    data, queries, domain_box = _validate_inputs(dataset, queryset, domains, min_block_size)
    # 2. 预处理查询索引（二分加速）
    q_lows, q_highs = _prepare_query_index(queries)
    # 3. 生成候选切分点
    candidate_cuts = generate_candidate_cuts(queries)

    # 4. 初始化：根节点包含全部数据
    kdnodes: List[KDNode] = [[domain_box, len(data), data]]

    iteration = 0
    total_splits = 0
    changed = True

    while changed:
        iteration += 1
        round_split_count = 0
        changed = False
        print(
            f"Qd-tree greedy iteration {iteration}, current leaf count: {len(kdnodes)}",
            flush=True,
        )

        # 遍历当前所有叶子节点
        for node_id in range(len(kdnodes)):
            domain, node_size, node_data = kdnodes[node_id]  # type: ignore

            # 节点不足以拆成两个满足最小大小的子块，直接跳过
            if node_size < 2 * min_block_size:  # 修复原代码 <= 的边界错误
                continue

            # 计算当前节点的基线收益
            current_skip = skip_for_node(domain, node_size, q_lows, q_highs)  # type: ignore
            best_gain = 0
            best_cut: Optional[int] = None

            # 遍历所有候选切分，找增益最大的
            for cut_val in candidate_cuts:
                valid, split_skip = try_split(
                    kdnodes[node_id], cut_val, q_lows, q_highs, min_block_size
                )
                gain = split_skip - current_skip
                if valid and gain > best_gain:
                    best_gain = gain
                    best_cut = cut_val

            if best_cut is None:
                continue

            # 执行最优切分
            apply_split(kdnodes, node_id, best_cut)
            round_split_count += 1
            total_splits += 1
            changed = True

        print(
            f"Iteration {iteration} finished: split {round_split_count} times, "
            f"leaf count: {len(kdnodes)}, has_improvement: {changed}",
            flush=True,
        )

    print(
        f"Qd-tree greedy finished: {iteration} iterations, {total_splits} splits, "
        f"final leaf count: {len(kdnodes)}",
        flush=True,
    )

    # 返回格式转换
    if return_numpy:
        return kdnodes
    return [_node_to_list(node) for node in kdnodes]


def Qd_tree_refine(
    nodes: Sequence[KDNode],  # 接收已有 Qd-tree 叶子节点，refine 只在这些叶子内部继续切分。
    queryset: Sequence[Box],  # 接收新的 workload 查询集合，通常是测试/预测 workload。
    min_block_size: int,  # 接收最小叶子记录数约束，保证切分后的左右子叶子都足够大。
    *,  # 强制后续参数必须用关键字传入，避免布尔参数误传。
    return_numpy: bool = False,  # 控制是否保留 NumPy 数组形式返回，默认转为普通 list。
) -> List[KDNode]:  # 返回 refine 后的叶子节点列表。
    if min_block_size <= 0:  # 检查最小块大小是否合法。
        raise ValueError("min_block_size 必须为正整数")  # 非正数无法作为叶子大小约束，直接报错。
    queries: List[Box] = []  # 初始化标准化后的查询列表。
    for q in queryset:  # 遍历新的 workload 查询。
        low, high = int(q[0]), int(q[1])  # 将查询左右端点统一转换为整数。
        if low > high:  # 检查半开区间下界是否超过上界。
            raise ValueError(f"查询区间非法: {q}, low 不能大于 high")  # 查询区间非法时给出明确错误。
        queries.append((low, high))  # 保存标准化后的查询区间。
    if not queries:  # 如果新 workload 没有任何查询。
        return [_node_to_list(node) for node in nodes]  # 没有切分依据，直接返回原叶子的 list 形式。

    q_lows, q_highs = _prepare_query_index(queries)  # 预处理查询端点，用二分加速跳过收益计算。
    candidate_cuts = generate_candidate_cuts(queries)  # 从新 workload 的查询边界生成候选切分点。
    kdnodes: List[KDNode] = []  # 初始化内部可变叶子列表。
    for node in nodes:  # 遍历输入的已有叶子节点。
        domain, _, data = node  # 解包叶子的值域和记录集合，忽略旧 size 并重新计算。
        low, high = domain  # type: ignore  # 解包当前叶子的半开区间边界。
        node_data = np.asarray(data, dtype=int)  # 将叶子记录转成整数 NumPy 数组，便于后续切分。
        kdnodes.append([(int(low), int(high)), len(node_data), node_data])  # 保存标准化后的内部节点。

    iteration = 0  # 初始化 refine 迭代轮数。
    total_splits = 0  # 初始化累计切分次数。
    changed = True  # 初始化循环标志，第一轮必须进入循环尝试切分。
    while changed:  # 只要上一轮发生切分，就继续尝试进一步 refine。
        iteration += 1  # 进入新一轮 refine 迭代。
        round_split_count = 0  # 初始化当前轮切分次数。
        changed = False  # 先假设当前轮不会发生切分。
        print(  # 输出当前 refine 轮次和叶子数量。
            f"Qd-tree refine iteration {iteration}, current leaf count: {len(kdnodes)}",  # 组装 refine 进度日志。
            flush=True,  # 立即刷新日志，便于长时间实验观察进度。
        )  # 结束当前轮开始日志输出。

        for node_id in range(len(kdnodes)):  # 遍历当前轮开始时已有的叶子节点。
            domain, node_size, node_data = kdnodes[node_id]  # type: ignore  # 解包当前叶子的值域、记录数和记录数组。
            if node_size < 2 * min_block_size:  # 如果当前叶子不足以拆成两个满足约束的子叶子。
                continue  # 跳过当前叶子，不尝试切分。

            current_skip = skip_for_node(domain, node_size, q_lows, q_highs)  # type: ignore  # 计算当前叶子在新 workload 下的基线跳过收益。
            best_gain = 0  # 初始化当前叶子的最佳收益增量。
            best_cut: Optional[int] = None  # 初始化当前叶子的最佳切分点。
            for cut_val in candidate_cuts:  # 遍历所有来自新 workload 边界的候选切分点。
                valid, split_skip = try_split(  # 评估当前候选切分是否合法及切分后的总跳过收益。
                    kdnodes[node_id], cut_val, q_lows, q_highs, min_block_size  # 传入当前叶子、候选切分点、查询索引和最小块约束。
                )  # 完成候选切分评估。
                gain = split_skip - current_skip  # 计算相对于不切分当前叶子的收益增量。
                if valid and gain > best_gain:  # 如果候选合法且收益增量更高。
                    best_gain = gain  # 更新最佳收益增量。
                    best_cut = cut_val  # 更新最佳切分点。

            if best_cut is None:  # 如果当前叶子没有找到任何正收益合法切分。
                continue  # 保持当前叶子不变，处理下一个叶子。

            apply_split(kdnodes, node_id, best_cut)  # 将最佳切分应用到当前叶子，生成左右子叶子。
            round_split_count += 1  # 当前轮切分次数加一。
            total_splits += 1  # 全局累计切分次数加一。
            changed = True  # 标记当前轮发生了切分，后续还需要继续迭代。

        print(  # 输出当前 refine 轮次结束状态。
            f"Qd-tree refine iteration {iteration} finished: split {round_split_count} times, "  # 输出当前轮切分次数。
            f"leaf count: {len(kdnodes)}, has_improvement: {changed}",  # 输出当前叶子数和是否仍有改进。
            flush=True,  # 立即刷新日志，方便实时查看 refine 进度。
        )  # 结束当前轮结束日志输出。

    print(  # 输出 refine 全流程结束状态。
        f"Qd-tree refine finished: {iteration} iterations, {total_splits} splits, "  # 输出总迭代轮数和总切分次数。
        f"final leaf count: {len(kdnodes)}",  # 输出最终叶子数量。
        flush=True,  # 立即刷新最终日志。
    )  # 结束 refine 完成日志输出。
    if return_numpy:  # 如果调用方需要保留 NumPy 数组形式。
        return kdnodes  # 直接返回内部节点列表。
    return [_node_to_list(node) for node in kdnodes]  # 默认转换为普通 Python list 形式返回。
