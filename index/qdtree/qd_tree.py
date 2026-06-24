"""面向 workload-aware data skipping 的精简 Qd-tree 分区实现。

这个实现保留原 Qd-tree 的区间约定：每个 box 在各个维度上都使用半开区间
[low, high)。

这里仅保留“精确记录数”的贪心构建器，因为 Sieve 实验只需要一个紧凑的
baseline，不需要完整 notebook 环境。每个叶子会直接携带 Qd-tree 重分区后
落入该叶子的具体数据记录，供上层查询时返回。
"""

from __future__ import annotations  # 启用延迟解析类型注解，减少运行时类型依赖。

from typing import Iterator, List, Optional, Sequence, Tuple  # 导入类型注解，描述 box、节点和候选切分点。

import numpy as np  # 导入 NumPy，用于数组校验、数据切分和 domain 复制。
from rtree import index  # 导入 R-tree 索引，用于快速统计候选节点重叠的查询数量。


Box = Sequence[Sequence[float]]  # 定义 box 类型：每一维都是 [low, high]。
KDNode = List[object]  # 定义 Qd-tree 叶子节点类型：[domain, size, records]。
CandidateCut = Tuple[int, float]  # 定义候选切分点类型：(维度编号, 切分值)。


def _as_box(box: Box, name: str = "box") -> np.ndarray:  # 校验并转换 box 或 domain。
    """校验查询 box 或 domain box，并统一转成 float ndarray。"""
    arr = np.asarray(box, dtype=float)  # 把输入转换成 float 类型 NumPy 数组。
    if arr.ndim != 2 or arr.shape[1] != 2:  # 校验必须是二维数组，且每维包含 low/high 两列。
        raise ValueError(f"{name} must have shape (num_dimensions, 2)")  # 形状不合法时抛出明确错误。
    if np.any(arr[:, 0] > arr[:, 1]):  # 校验每一维下界不能大于上界。
        raise ValueError(f"{name} lower bounds must be <= upper bounds")  # 边界顺序错误时抛出异常。
    return arr  # 返回统一后的 NumPy box。


def _as_dataset(dataset: Sequence[Sequence[float]]) -> np.ndarray:  # 校验并转换数据集。
    """校验记录集合是否为二维数值数组。"""
    arr = np.asarray(dataset, dtype=float)  # 把输入记录集合转换为 float 数组。
    if arr.ndim != 2:  # 数据集必须是二维矩阵，形如记录数乘维度数。
        raise ValueError("dataset must have shape (num_records, num_dimensions)")  # 维度不合法时抛出异常。
    return arr  # 返回统一后的二维数据集。


def _as_queryset(queryset: Sequence[Box]) -> List[np.ndarray]:  # 校验并转换 workload 查询列表。
    """校验非空 workload，并要求所有查询维度一致。"""
    queries = [_as_box(query, "query") for query in queryset]  # 将每个查询 box 都转换为 NumPy 表示。
    if not queries:  # workload 至少需要一个查询，否则无法训练 workload-aware 分区。
        raise ValueError("queryset must contain at least one query")  # 空 workload 直接报错。
    dims = queries[0].shape[0]  # 读取第一个查询的维度数作为基准。
    if any(query.shape[0] != dims for query in queries):  # 检查所有查询是否维度一致。
        raise ValueError("all queries must have the same dimensionality")  # 维度不一致时抛出异常。
    return queries  # 返回统一后的查询列表。


def _validate_inputs(dataset: Sequence[Sequence[float]], queryset: Sequence[Box], domains: Box, min_block_size: int) -> Tuple[np.ndarray, List[np.ndarray], np.ndarray]:  # 统一校验公开构建参数。
    """在执行贪心构建前统一校验所有公开输入。"""
    data = _as_dataset(dataset)  # 校验并转换数据集。
    queries = _as_queryset(queryset)  # 校验并转换查询 workload。
    domain_box = _as_box(domains, "domains")  # 校验并转换全局 domain。

    if domain_box.shape[0] != data.shape[1]:  # 检查 domain 维度是否等于数据维度。
        raise ValueError("dataset and domains dimensionality do not match")  # 维度不匹配时抛出异常。
    if queries[0].shape[0] != data.shape[1]:  # 检查查询维度是否等于数据维度。
        raise ValueError("dataset and queryset dimensionality do not match")  # 维度不匹配时抛出异常。
    if min_block_size <= 0:  # 叶子最小记录数必须为正。
        raise ValueError("min_block_size must be positive")  # 非正预算直接报错。

    return data, queries, domain_box  # 返回校验后的数据、查询和 domain。


def _node_to_list(kdnode: KDNode) -> KDNode:  # 将节点转换为普通 Python list。
    """把 NumPy 表示的节点转成普通 list，便于调用方和测试稳定比较。"""
    records = np.asarray(kdnode[2], dtype=float).tolist() if len(kdnode) > 2 else []  # 将叶子内具体数据记录转为普通列表。
    return [np.asarray(kdnode[0], dtype=float).tolist(), int(kdnode[1]), records]  # domain 转 list，size 转 int，records 转普通 list。


def _box_to_border_array(box: np.ndarray) -> Tuple[float, ...]:  # 将已校验 ndarray box 转为 rtree border。
    """把已校验的 NumPy box 转成 rtree 需要的非交错边界格式。"""
    if box.shape[0] == 1:  # libspatialindex 不接受一维 R-tree，因此仅在 R-tree 层临时升到二维。
        return (float(box[0, 0]), 0.0, float(box[0, 1]), 1.0)  # 第二维固定为 [0, 1]，不改变一维重叠语义。
    return tuple(box[:, 0].tolist() + box[:, 1].tolist())  # 拼成 low0, low1, ..., high0, high1, ...。


def box_to_border(box: Box) -> Tuple[float, ...]:  # 将 box 转为 rtree 接收的 border 格式。
    """把 [[low, high], ...] 转成 rtree 需要的非交错边界格式。"""
    return _box_to_border_array(_as_box(box))  # 校验输入后拼成 low0, low1, ..., high0, high1, ...。


def iter_rtree_records(boxes: Sequence[np.ndarray]) -> Iterator[Tuple[int, Tuple[float, ...], object]]:  # 生成 R-tree 批量导入记录。
    """按 rtree.index.Index 接收的记录格式逐条产出 box。"""
    for box_id, box in enumerate(boxes):  # 为每个 box 分配稳定的整数 id。
        yield box_id, _box_to_border_array(box), None  # 产出 rtree 所需的 (id, border, obj) 三元组。


def build_rtree(boxes: Sequence[np.ndarray]) -> index.Index:  # 为查询 box 构建 R-tree。
    """为 workload 查询 box 构建 R-tree，用于快速统计重叠查询数。"""
    prop = index.Property()  # 创建 R-tree 配置对象。
    prop.dimension = max(2, boxes[0].shape[0])  # libspatialindex 要求维度大于 1，一维查询在边界转换层临时升到二维。
    prop.leaf_capacity = 100  # 设置叶节点容量，沿用实验中的默认配置。
    prop.index_capacity = 100  # 设置内部节点容量，保持与叶节点容量一致。
    prop.fill_factor = 0.5  # 设置填充因子，避免 R-tree 构建参数缺失。
    prop.overwrite = True  # 允许覆盖同名临时索引，避免重复运行冲突。
    return index.Index(iter_rtree_records(boxes), properties=prop)  # 批量导入查询 box 并返回 R-tree。


def generate_candidate_cut_pos(queryset: Sequence[np.ndarray]) -> List[CandidateCut]:  # 生成 Qd-tree 候选切分点。
    """把 workload 查询边界都作为候选切分位置。

    Qd-tree 是 workload-aware 的：它只考虑可能改变“多少查询会重叠某个叶子”
    的切分点。因此查询下界和上界天然就是候选切分值。
    """
    candidates: List[CandidateCut] = []  # 初始化候选切分点列表。
    seen = set()  # 记录已经加入的候选点，避免重复评估。
    for query in queryset:  # 遍历校验后的每个查询 box。
        for dim in range(query.shape[0]):  # 遍历查询的每一维。
            for value in (query[dim, 0], query[dim, 1]):  # 查询下界和上界都可能成为切分点。
                candidate = (dim, float(value))  # 组装候选切分点。
                if candidate not in seen:  # 如果该候选点还没出现过。
                    seen.add(candidate)  # 标记该候选点已经出现。
                    candidates.append(candidate)  # 把候选点加入结果列表。
    return candidates  # 返回去重后的候选切分点。


def split_domain(domain: np.ndarray, split_dim: int, split_value: float) -> Tuple[np.ndarray, np.ndarray]:  # 切分节点值域。
    """把一个节点 domain 切成左右两个半开子 domain。"""
    left = np.copy(domain)  # 复制当前 domain 作为左子节点值域。
    right = np.copy(left)  # 再复制一份作为右子节点值域。
    left[split_dim, 1] = split_value  # 左子节点在切分维度上的右边界变为切分值。
    right[split_dim, 0] = split_value  # 右子节点在切分维度上的左边界变为切分值。
    return left, right  # 返回左右两个半开子 domain。


def split_dataset(dataset: np.ndarray, split_dim: int, split_value: float) -> Tuple[np.ndarray, np.ndarray]:  # 按切分点划分记录集合。
    """按与 domain 相同的切分点划分记录集合。"""
    left_mask = dataset[:, split_dim] < split_value  # 小于切分值的记录进入左子节点。
    return dataset[left_mask], dataset[~left_mask]  # 返回左右子节点对应的数据集。


def skip_for_node(query_count: int, node_domain: np.ndarray, node_size: int, query_index: index.Index) -> int:  # 计算某个节点的跳过收益。
    """计算某个候选子节点带来的 skipped-record 收益。"""
    overlapped_query_count = len(list(query_index.intersection(_box_to_border_array(node_domain))))  # 统计有多少查询与该节点相交。
    return (query_count - overlapped_query_count) * node_size  # 未相交查询数乘节点记录数，即 skipped-record 收益。


def try_split(kdnode: KDNode, candidate_cut: CandidateCut, node_dataset: np.ndarray, query_count: int, query_index: index.Index, min_block_size: int) -> Tuple[bool, int]:  # 评估一个候选切分。
    """返回候选切分是否合法，以及该切分带来的总跳过收益。"""
    split_dim, split_value = candidate_cut  # 拆出候选切分维度和切分值。
    node_domain = kdnode[0]  # 当前节点 domain 已在内部保持为 NumPy 数组。
    if not (node_domain[split_dim, 0] < split_value < node_domain[split_dim, 1]):  # 切分点必须严格位于当前节点内部。
        return False, 0  # 不在节点内部的切分无效。

    left_data, right_data = split_dataset(node_dataset, split_dim, split_value)  # 按候选切分点划分节点内记录。
    left_size = len(left_data)  # 记录左子节点大小，后续收益计算复用。
    right_size = len(right_data)  # 记录右子节点大小，后续收益计算复用。
    if left_size < min_block_size or right_size < min_block_size:  # 左右子节点都必须满足最小记录数预算。
        return False, 0  # 任一子节点过小则切分无效。

    left_domain, right_domain = split_domain(node_domain, split_dim, split_value)  # 生成左右子节点的值域。
    return True, skip_for_node(query_count, left_domain, left_size, query_index) + skip_for_node(query_count, right_domain, right_size, query_index)  # 返回合法标记和左右子节点总收益。


def apply_split(node_index: int, kdnodes: List[KDNode], datasets: dict[int, np.ndarray], split_dim: int, split_value: float) -> None:  # 把选中的切分应用到叶子列表。
    """在选中切分点后，原地更新叶子列表和每个叶子的记录集合。"""
    left_domain, right_domain = split_domain(kdnodes[node_index][0], split_dim, split_value)  # 计算左右子节点 domain。
    left_data, right_data = split_dataset(datasets[node_index], split_dim, split_value)  # 计算左右子节点记录集合。

    kdnodes[node_index] = [left_domain, len(left_data), left_data]  # 用携带具体数据的左子节点覆盖原叶子位置。
    datasets[node_index] = left_data  # 同步更新原位置对应的数据集。

    kdnodes.append([right_domain, len(right_data), right_data])  # 将携带具体数据的右子节点追加到叶子列表末尾。
    datasets[len(kdnodes) - 1] = right_data  # 保存右子节点对应的数据集。


def Qd_tree_greedy(dataset: Sequence[Sequence[float]], queryset: Sequence[Box], domains: Box, min_block_size: int, *, return_numpy_domains: bool = False) -> List[KDNode]:  # 执行 Qd-tree 贪心构建。
    """按子节点精确记录数构建 Qd-tree 分区。

    算法流程：
    1. 从一个覆盖完整 domain 的叶子开始。
    2. 对每个叶子评估所有 workload 边界候选切分。
    3. 只保留左右子节点都至少包含 min_block_size 条记录的切分。
    4. 应用 skipped-record 收益最高的合法切分。
    5. 每个叶子节点保存 [domain, size, records]，records 是该叶子中的具体数据。
    6. 重复以上过程，直到没有叶子能继续提升目标函数。
    """
    data, queries, domain_box = _validate_inputs(dataset, queryset, domains, min_block_size)  # 校验并转换所有公开输入。
    query_index = build_rtree(queries)  # 为 workload 查询构建 R-tree，加速重叠统计。
    candidate_cuts = generate_candidate_cut_pos(queries)  # 从查询边界生成候选切分点。

    kdnodes: List[KDNode] = [[np.copy(domain_box), len(data), data]]  # 初始化叶子列表，起点是覆盖全域并携带全部数据的根叶子。
    datasets: dict[int, np.ndarray] = {0: data}  # 保存每个叶子对应的记录集合。

    iteration = 0  # 记录贪心切分进行到第几轮。
    total_splits = 0  # 记录累计执行了多少次切分。
    changed = True  # 初始化循环标记，表示上一轮是否发生了切分。
    while changed:  # 只要上一轮有切分，就继续尝试进一步优化。
        iteration += 1  # 进入新一轮贪心切分。
        round_split_count = 0  # 记录本轮实际发生的切分次数。
        print("Qd-tree greedy iteration {}, current leaf count {}".format(iteration, len(kdnodes)), flush=True)  # 输出当前轮次和叶子数。
        changed = False  # 每轮开始时先假设不会继续切分。

        for node_id in range(len(kdnodes)):  # 遍历当前所有叶子节点。
            if int(kdnodes[node_id][1]) <= 2 * min_block_size:  # 如果节点太小，无法切成两个满足预算的子节点。
                continue  # 跳过当前节点。

            best_skip = 0  # 记录当前节点找到的最佳 skipped-record 收益。
            best_cut: Optional[CandidateCut] = None  # 记录当前节点最佳候选切分点。

            for candidate in candidate_cuts:  # 遍历所有 workload 边界候选切分点。
                valid, skip = try_split(kdnodes[node_id], candidate, datasets[node_id], len(queries), query_index, min_block_size)  # 评估当前候选切分是否合法及收益。
                if valid and skip > best_skip:  # 如果候选合法且收益更高。
                    best_skip = skip  # 更新最佳收益。
                    best_cut = candidate  # 更新最佳切分点。

            if best_cut is None:  # 如果当前节点没有任何合法且有收益的切分。
                continue  # 保持该叶子不变。

            apply_split(node_id, kdnodes, datasets, best_cut[0], best_cut[1])  # 应用最佳切分，更新叶子和数据集。
            round_split_count += 1  # 记录本轮新增了一次切分。
            total_splits += 1  # 累计总切分次数。
            changed = True  # 标记本轮发生过切分，外层循环还需要继续。

        print("Qd-tree greedy iteration {} done, split count {}, leaf count {}, improved {}".format(iteration, round_split_count, len(kdnodes), changed), flush=True)  # 输出本轮是否还有改进以及当前叶子数。

    print("Qd-tree greedy finished after {} iterations, total splits {}, final leaf count {}".format(iteration, total_splits, len(kdnodes)), flush=True)  # 输出贪心切分整体结束信息。
    return kdnodes if return_numpy_domains else [_node_to_list(node) for node in kdnodes]  # 根据调用方需求返回 NumPy domain 或普通 list。
