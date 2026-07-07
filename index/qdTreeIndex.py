"""Sieve 实验框架使用的 Qd-tree 数据记录访问适配器（纯 int 数据集专属优化版）。

所有数据值域、查询边界、记录值全程使用整数运算，完全规避浮点精度误差，
半开区间 [low, high) 在整数场景下语义绝对严谨。
"""

from __future__ import annotations

from bisect import bisect_right
import os
from typing import Dict, Iterable, List, Sequence, Tuple

from index.index import Index


RangeQuery = List[int]          # workload 一维闭区间查询
Record = Tuple[int, ...]        # 单条记录：全整数元组
Leaf = Tuple[int, int, List[Record]]  # 叶子：左边界(int)、右边界(int)、记录列表
DEFAULT_ROW_GROUP_SIZE = 50000


def _parse_int_token(value: str) -> int:
    """解析 workload 中的整数 token，兼容整数型浮点写法（如 1.0）。"""
    value = value.strip()
    try:
        return int(value)
    except ValueError:
        exit()


def parse_workload_queries(workload_file: str) -> List[RangeQuery]:
    """读取 Sieve workload 日志，返回一维闭区间查询列表。

    支持格式：
    - range:start,end -> [min(start, end), max(start, end)]
    - point:value     -> [value, value]
    """
    queries: List[RangeQuery] = []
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
    return queries


class RootQdTreeIndex(Index):
    """兼容 Index 接口的 Qd-tree 封装（纯 int 优化版）。

    对外接口与原版本完全一致：generateIndexes()、range_search()、point_search()。
    内部全程使用整数运算，半开区间 [low, high) 语义严谨。
    """

    def __init__(
        self,
        directory,
        columns,
        workload_file,
        min_block_size=DEFAULT_ROW_GROUP_SIZE,
        interval_extension=1,
        max_files=None,
        file_offset=0,
    ):
        super(RootQdTreeIndex, self).__init__(directory, columns)
        self.directory = directory
        self.columns = columns
        self.workload_file = workload_file
        self.min_block_size = min_block_size
        # 整数场景下闭区间转半开区间固定 +1，默认值改为整数 1
        self.interval_extension = int(interval_extension)
        self.max_files = None if max_files is None else int(max_files)
        self.file_offset = int(file_offset)

        if self.file_offset < 0:
            raise ValueError("file_offset must be non-negative")
        if self.max_files is not None and self.max_files <= 0:
            raise ValueError("max_files must be positive when provided")
        if self.interval_extension <= 0:
            raise ValueError("interval_extension must be positive")

        self.indexs: Dict[str, List[Leaf]] = {col: [] for col in columns}
        self.leaf_highs: Dict[str, List[int]] = {col: [] for col in columns}
        self.column_record_counts: Dict[str, int] = {col: 0 for col in columns}
        self.indexsize = 0

    def _list_files(self) -> List[str]:
        """按排序后顺序返回 Parquet 文件路径。"""
        files = sorted(os.listdir(self.directory))
        files = files[self.file_offset:]
        if self.max_files is not None:
            files = files[: self.max_files]
        if self.directory.endswith("/") or self.directory.endswith("\\"):
            return [self.directory + f for f in files]
        return [os.path.join(self.directory, f) for f in files]

    def _read_column_values(self, column: str) -> "np.ndarray":
        """读取单列数据，返回一维整数数组。

        全程整数类型，无浮点转换，匹配一维 Qd-tree 输入格式。
        """
        import numpy as np
        import pyarrow.parquet as pp

        values: List[int] = []
        files = self._list_files()
        print(
            f"Qd-tree read column {column}, file count {len(files)}, "
            f"max_files {self.max_files}, file_offset {self.file_offset}",
            flush=True,
        )
        for file_idx, file in enumerate(files, 1):
            table = pp.ParquetFile(file)
            before = len(values)
            print(
                f"Qd-tree reading file {file_idx}/{len(files)}: {file}, "
                f"row groups {table.num_row_groups}",
                flush=True,
            )
            for rg_idx in range(table.num_row_groups):
                col_array = table.read_row_group(rg_idx, columns=[column]).column(column)
                np_values = col_array.to_numpy()
                values.extend(int(v) for v in np_values if v is not None)
            print(
                f"Qd-tree finished file {file_idx}/{len(files)}, "
                f"added records {len(values) - before}, total records {len(values)}",
                flush=True,
            )
        if not values:
            return np.empty(0, dtype=np.int64)
        return np.asarray(values, dtype=np.int64)

    def _to_qdtree_queries(self, queries: Iterable[RangeQuery]) -> List[Tuple[int, int]]:
        """Sieve 闭区间 → Qd-tree 半开区间 [lo, hi + interval_extension)。

        整数场景下标准转换：闭区间 [a, b] 对应半开区间 [a, b+1)。
        """
        res = []
        for q in queries:
            lo = int(q[0])
            hi = int(q[1]) + self.interval_extension
            res.append((lo, hi))
        return res

    @staticmethod
    def _node_domain(node: Sequence[object]) -> Tuple[int, int]:
        """从 Qd-tree 叶子节点提取一维半开值域（整数）。

        适配简化版一维 Qd-tree：node[0] 直接是区间二元组。
        """
        domain = node[0]
        return int(domain[0]), int(domain[1])

    def _node_records(self, node: Sequence[object]) -> List[Record]:
        """提取叶子内的记录列表，保持整数类型。

        适配简化版一维 Qd-tree：node[2] 是一维整数列表。
        """
        return [(int(v),) for v in node[2]]

    def _build_column(self, column: str, workload_queries: List[RangeQuery]) -> None:
        """为单列构建 Qd-tree 索引。"""
        from index.qdtree.qd_tree import Qd_tree_greedy

        dataset = self._read_column_values(column)
        self.column_record_counts[column] = len(dataset)
        print(f"Qd-tree column {column} loaded records {len(dataset)}", flush=True)

        if len(dataset) == 0:
            self.indexs[column] = []
            self.leaf_highs[column] = []
            print(f"Qd-tree column {column} has no records, skip build", flush=True)
            return

        # 全局值域：纯整数半开区间
        min_val = int(dataset.min())
        max_val = int(dataset.max()) + self.interval_extension
        domains = (min_val, max_val)
        print(
            f"Qd-tree column {column} domain [{min_val}, {max_val}), "
            f"workload queries {len(workload_queries)}",
            flush=True,
        )

        if workload_queries:
            queryset = self._to_qdtree_queries(workload_queries)
            min_block = self.min_block_size
            print(f"Qd-tree building column {column}, min_block_size {min_block}", flush=True)
            kdnodes = Qd_tree_greedy(dataset, queryset, domains, min_block)
            print(
                f"Qd-tree greedy build finished for column {column}, "
                f"raw leaf count {len(kdnodes)}",
                flush=True,
            )
        else:
            print(f"Qd-tree column {column} has no workload queries, build single leaf", flush=True)
            kdnodes = [[domains, len(dataset), dataset.tolist()]]

        # 按左边界排序，保证查询时可提前终止
        leaves = []
        for node in sorted(kdnodes, key=lambda n: self._node_domain(n)[0]):
            low, high = self._node_domain(node)
            leaves.append((low, high, self._node_records(node)))

        self.indexs[column] = leaves
        self.leaf_highs[column] = [leaf[1] for leaf in leaves]
        # 索引大小估算：每个叶子 16 字节边界信息 + 每条记录 8 字节
        self.indexsize += len(leaves) * 16 + sum(len(leaf[2]) * 8 for leaf in leaves)
        print(
            f"Qd-tree column {column} finalized leaf count {len(leaves)}, "
            f"estimated size {self.indexsize}B",
            flush=True,
        )
        for leaf_index, (low, high, records) in enumerate(leaves, 1):
            print(
                f"Qd-tree leaf {leaf_index}/{len(leaves)} column {column}: "
                f"min {low}, max {high - self.interval_extension}, records {len(records)}",
                flush=True,
            )

    def generateIndexes(self) -> None:
        """构建所有目标列的 Qd-tree 索引。"""
        print(
            f"Qd-tree generateIndexes start, workload file {self.workload_file}, "
            f"columns {self.columns}",
            flush=True,
        )
        workload_queries = parse_workload_queries(self.workload_file)
        print(f"Qd-tree parsed workload queries {len(workload_queries)}", flush=True)
        for col in self.columns:
            self._build_column(col, workload_queries)
        print(f"Qd-tree size is {self.indexsize}B", flush=True)

    def refine_with_workload(self, workload_file: str) -> None:  # 使用新的 workload 对已有 Qd-tree 叶子继续切分。
        from index.qdtree.qd_tree import Qd_tree_refine  # 懒加载 refine 构建器，避免导入适配器时提前加载 Qd-tree 实现。

        workload_queries = parse_workload_queries(workload_file)  # 解析测试/预测 workload 中的闭区间查询。
        queryset = self._to_qdtree_queries(workload_queries)  # 将闭区间查询转换为 Qd-tree 使用的整数半开区间。
        print(f"Qd-tree refine start, workload file {workload_file}, queries {len(workload_queries)}", flush=True)  # 输出 refine 起始信息。
        if not queryset:  # 如果新 workload 中没有任何查询。
            print("Qd-tree refine skipped because workload has no queries", flush=True)  # 输出跳过 refine 的原因。
            return  # 没有查询边界就无法继续切分，直接返回。

        for column in self.columns:  # 遍历当前 RootQdTreeIndex 管理的所有列。
            old_leaves = self.indexs.get(column, [])  # 取出该列当前已有的 Qd-tree 叶子。
            if not old_leaves:  # 如果该列还没有任何叶子。
                print(f"Qd-tree column {column} has no leaves, skip refine", flush=True)  # 输出该列跳过 refine 的原因。
                continue  # 跳过当前列，继续处理下一列。
            old_size = len(old_leaves) * 16 + sum(len(leaf[2]) * 8 for leaf in old_leaves)  # 计算 refine 前该列估算索引大小。
            nodes = [[(low, high), len(records), [record[0] for record in records]] for low, high, records in old_leaves]  # 将适配器叶子转换为 Qd_tree_refine 需要的节点格式。
            print(f"Qd-tree refining column {column}, old leaf count {len(old_leaves)}, min_block_size {self.min_block_size}", flush=True)  # 输出当前列 refine 参数。
            refined_nodes = Qd_tree_refine(nodes, queryset, self.min_block_size)  # 使用新 workload 在已有叶子内部继续贪心切分。
            leaves = []  # 初始化 refine 后适配器使用的叶子列表。
            for node in sorted(refined_nodes, key=lambda n: self._node_domain(n)[0]):  # 按叶子左边界排序，保证查询时可以二分和提前终止。
                low, high = self._node_domain(node)  # 读取 refine 后叶子的半开区间边界。
                leaves.append((low, high, self._node_records(node)))  # 保存叶子边界和叶子内全部记录。
            self.indexs[column] = leaves  # 用 refine 后的叶子替换该列旧叶子。
            self.leaf_highs[column] = [leaf[1] for leaf in leaves]  # 更新该列叶子右边界数组，供查询二分使用。
            new_size = len(leaves) * 16 + sum(len(leaf[2]) * 8 for leaf in leaves)  # 计算 refine 后该列估算索引大小。
            self.indexsize += new_size - old_size  # 用新旧差值更新全局估算索引大小。
            print(f"Qd-tree column {column} refined leaf count {len(leaves)}, estimated size {self.indexsize}B", flush=True)  # 输出当前列 refine 后叶子数和索引大小。
            for leaf_index, (low, high, records) in enumerate(leaves, 1):  # 遍历 refine 后的叶子，按顺序输出明细。
                print(  # 输出单个 refine 后叶子的闭区间视角范围和记录数。
                    f"Qd-tree refined leaf {leaf_index}/{len(leaves)} column {column}: "  # 输出叶子序号和列名。
                    f"min {low}, max {high - self.interval_extension}, records {len(records)}",  # 输出叶子最小值、闭区间最大值和记录数。
                    flush=True,  # 立即刷新叶子日志，便于长任务实时查看。
                )  # 结束当前叶子明细日志输出。

    def range_search(self, data_range, column):
        """返回所有与闭区间查询相交的叶子中的全部数据记录。

        全程整数比较，半开区间相交判断严谨无误差。
        """
        if column not in self.indexs:
            return []

        q_low = int(min(data_range[0], data_range[1]))
        q_high = int(max(data_range[0], data_range[1])) + self.interval_extension

        leaves = self.indexs[column]
        leaf_highs = self.leaf_highs[column]
        result = []

        # 二分跳过所有完全在查询左侧的叶子
        start = bisect_right(leaf_highs, q_low)
        for i in range(start, len(leaves)):
            leaf_low, leaf_high, records = leaves[i]
            if leaf_low >= q_high:
                break  # 后续叶子按左边界排序，全部在右侧，提前终止
            if leaf_high > q_low:
                result.extend(records)

        return result

    def range_search_leaf_infos(self, data_range, column):
        if column not in self.indexs:
            return []

        q_low = int(min(data_range[0], data_range[1]))
        q_high = int(max(data_range[0], data_range[1])) + self.interval_extension

        leaves = self.indexs[column]
        leaf_highs = self.leaf_highs[column]
        result = []

        start = bisect_right(leaf_highs, q_low)
        for i in range(start, len(leaves)):
            leaf_low, leaf_high, records = leaves[i]
            if leaf_low >= q_high:
                break
            if leaf_high > q_low:
                result.append((leaf_low, leaf_high - self.interval_extension, len(records)))

        return result

    def point_search(self, value, column):
        """点查询复用范围查询路径。"""
        return self.range_search([value, value], column)
