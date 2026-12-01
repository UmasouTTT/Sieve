from __future__ import annotations

import bisect
from typing import List, Tuple, Optional, Sequence

import numpy as np

Box = Tuple[int, int]
KDNode = List[object]


def _validate_inputs(
    dataset: Sequence[int],
    queryset: Sequence[Box],
    domains: Box,
    min_block_size: int,
) -> Tuple[np.ndarray, List[Box], Box]:
    """统一校验输入合法性，一维场景下精简校验逻辑。"""
    data = np.asarray(dataset, dtype=int)
    if data.ndim != 1:
        raise ValueError("一维场景下 dataset 必须是一维整数序列")

    if not queryset:
        raise ValueError("queryset 至少包含 1 个查询")
    queries: List[Box] = []
    for q in queryset:
        low, high = int(q[0]), int(q[1])
        if low > high:
            raise ValueError(f"查询区间非法: {q}, low 不能大于 high")
        queries.append((low, high))

    dom_low, dom_high = int(domains[0]), int(domains[1])
    if dom_low > dom_high:
        raise ValueError(f"全局值域非法: {domains}, low 不能大于 high")
    if data.size > 0 and (data.min() < dom_low or data.max() >= dom_high):
        raise ValueError("存在数据超出全局值域范围")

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
    q_lows = sorted(q[0] for q in queries)
    q_highs = sorted(q[1] for q in queries)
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

    left_skip_count = bisect.bisect_right(q_highs, n_low)
    right_skip_count = total_queries - bisect.bisect_left(q_lows, n_high)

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
    domain, size, data = node
    low, high = domain

    if not (low < split_value < high):
        return False, 0

    left_data, right_data = split_dataset(data, split_value)
    left_size = len(left_data)
    right_size = len(right_data)

    if left_size < min_block_size or right_size < min_block_size:
        return False, 0

    left_domain, right_domain = split_domain(domain, split_value)
    total_skip = (
        skip_for_node(left_domain, left_size, q_lows, q_highs)
        + skip_for_node(right_domain, right_size, q_lows, q_highs)
    )
    return True, total_skip


def apply_split(nodes: List[KDNode], node_idx: int, split_value: int) -> None:
    """原地应用切分：原位置替换为左子节点，末尾追加右子节点。"""
    domain, _, data = nodes[node_idx]
    left_domain, right_domain = split_domain(domain, split_value)
    left_data, right_data = split_dataset(data, split_value)

    nodes[node_idx] = [left_domain, len(left_data), left_data]
    nodes.append([right_domain, len(right_data), right_data])


def _node_to_list(node: KDNode) -> List[object]:
    """将节点转为纯 Python list 格式，便于测试与序列化。"""
    domain, size, data = node
    return [list(domain), int(size), data.tolist()]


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
    data, queries, domain_box = _validate_inputs(dataset, queryset, domains, min_block_size)
    q_lows, q_highs = _prepare_query_index(queries)
    candidate_cuts = generate_candidate_cuts(queries)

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

        for node_id in range(len(kdnodes)):
            domain, node_size, node_data = kdnodes[node_id]

            if node_size <= 2 * min_block_size:
                continue

            current_skip = 0
            best_cut: Optional[int] = None

            for cut_val in candidate_cuts:
                valid, split_skip = try_split(
                    kdnodes[node_id], cut_val, q_lows, q_highs, min_block_size
                )
                if valid and split_skip > current_skip:
                    current_skip = split_skip
                    best_cut = cut_val

            if best_cut is None:
                continue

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

    if return_numpy:
        return kdnodes
    return [_node_to_list(node) for node in kdnodes]
