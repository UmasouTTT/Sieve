"""Sieve 实验框架使用的 Qd-tree 数据记录访问适配器。

这个模块负责把两个层次的抽象接起来：

* Qd-tree 按 workload 查询边界在数据值域上划分记录。
* 实验脚本按每次查询需要访问的数据记录数量来比较过滤效果。

因此 RootQdTreeIndex 会先在单列值上构建原始 Qd-tree。Qd-tree 是数据重分区
算法，叶子节点会直接携带重分区后落入该叶子的具体数据记录。一次查询返回所有
相交叶子节点中的全部记录，而不是只返回谓词精确命中的记录，也不再映射到
Parquet row id。

解析 workload 和轻量工具函数尽量少引入依赖。NumPy、PyArrow 和 vendored
Qd-tree 实现只在真正构建索引时才懒加载，这样 workload 解析单测可以在缺少
运行时依赖的环境中执行。
"""

from __future__ import annotations  # 启用延迟解析类型注解，避免运行时导入 NumPy 类型。

from bisect import bisect_right  # 导入二分工具，用于按叶子边界快速定位。
import os  # 导入路径和目录工具，用于枚举 Parquet 文件。
from typing import Dict, Iterable, List, Sequence, Tuple  # 导入类型注解，描述索引内部结构。

from index.index import Index  # 导入项目统一的索引基类，保持接口兼容。


RangeQuery = List[int]  # 定义 workload 中一维闭区间查询的类型别名。
Record = Tuple[float, ...]  # 定义 Qd-tree 叶子中一条具体数据记录的格式。
Leaf = Tuple[float, float, List[Record]]  # 定义 Qd-tree 叶子格式：左边界、右边界、叶子内全部记录。
DEFAULT_ROW_GROUP_SIZE = 50000  # 定义默认叶子最小记录数预算，沿用实验默认 row-group 规模。


def _parse_int_token(value: str) -> int:  # 解析 workload 中的整数 token。
    """解析 workload 里的数字 token，同时兼容 1.0 这类整数型浮点写法。"""
    value = value.strip()  # 去掉 token 两侧空白，避免换行或空格影响转换。
    try:  # 优先按普通整数解析。
        return int(value)  # 如果 token 已经是整数字符串，直接返回整数。
    except ValueError:  # 如果不是标准整数字符串，则尝试浮点形式。
        return int(float(value))  # 兼容 "1.0" 这类 workload 中可能出现的写法。


def parse_workload_queries(workload_file: str) -> List[RangeQuery]:  # 从 workload 文件中提取查询区间。
    """读取 Sieve workload 日志，返回一维闭区间查询列表。

    支持的查询行如下：
    * "range:start,end" -> [min(start, end), max(start, end)]
    * "point:value" -> [value, value]

    类似 "selectivity 1e-05 start" 的分段标记只用于实验输出分组，不描述查询
    几何范围，因此会被跳过。
    """
    queries: List[RangeQuery] = []  # 初始化查询列表，用来保存解析出的闭区间。
    with open(workload_file, "r", encoding="UTF-8") as workload:  # 以 UTF-8 读取 workload 日志。
        for line in workload:  # 逐行扫描 workload 文件。
            line = line.strip()  # 去掉行首尾空白，方便判断行类型。
            if not line or line.startswith("#"):  # 跳过空行和注释行。
                continue  # 当前行不是查询，继续处理下一行。
            if line.startswith("range:"):  # 处理范围查询行。
                values = line.split(":", 1)[1].split(",")  # 取冒号后的两个端点 token。
                if len(values) < 2:  # 如果端点数量不足，则认为该行格式不完整。
                    continue  # 跳过格式不完整的 range 行。
                start = _parse_int_token(values[0])  # 解析范围左端点。
                end = _parse_int_token(values[1])  # 解析范围右端点。
                queries.append([min(start, end), max(start, end)])  # 归一化成从小到大的闭区间。
            elif line.startswith("point:"):  # 处理点查询行。
                value = _parse_int_token(line.split(":", 1)[1].split(",")[0])  # 解析 point 后的单个值。
                queries.append([value, value])  # 点查询转换为左右端点相同的闭区间。
    return queries  # 返回所有解析出的查询区间。


class RootQdTreeIndex(Index):  # 定义兼容项目 Index 接口的 Qd-tree 根索引。
    """供实验对比脚本使用、兼容 Index 接口的 Qd-tree 封装。

    公开方法刻意保持与现有 Sieve 索引一致：generateIndexes()、
    range_search(data_range, column) 和 point_search()。

    每一列的索引保存为若干 (low, high, records) 叶子，其中 [low, high) 是
    Qd-tree 内部半开区间，records 是该叶子中重分区后的具体数据记录集合。
    """

    def __init__(self, directory, columns, workload_file, min_block_size=None, interval_extension=1.0, max_files=None, file_offset=0):  # 初始化 Qd-tree 适配器。
        super(RootQdTreeIndex, self).__init__(directory, columns)  # 调用基类初始化，保存目录和列信息。
        self.directory = directory  # 保存 Parquet 数据目录。
        self.columns = columns  # 保存需要构建 Qd-tree 的列名列表。
        self.workload_file = workload_file  # 保存用于训练 Qd-tree 分区的 workload 文件路径。
        self.min_block_size = min_block_size  # 保存叶子最小记录数预算，None 时使用默认策略。
        self.interval_extension = float(interval_extension)  # 保存闭区间转半开区间时追加到右端点的外部可配置扩展量。
        self.max_files = None if max_files is None else int(max_files)  # 保存最多读取的文件数，None 表示读取全部文件。
        self.file_offset = int(file_offset)  # 保存文件起始偏移，用于跳过前若干个文件。
        if self.file_offset < 0:  # 文件偏移不能为负。
            raise ValueError("file_offset must be non-negative")  # 非法偏移直接报错。
        if self.max_files is not None and self.max_files <= 0:  # 文件数限制若存在则必须为正。
            raise ValueError("max_files must be positive when provided")  # 非正文件数没有意义，直接报错。
        if self.interval_extension <= 0:  # 闭区间转半开区间需要正扩展量。
            raise ValueError("interval_extension must be positive")  # 非正扩展量会破坏半开区间语义，直接报错。
        self.indexs: Dict[str, List[Leaf]] = {column: [] for column in columns}  # 为每列准备叶子列表。
        self.leaf_highs: Dict[str, List[float]] = {column: [] for column in columns}  # 为每列准备叶子右边界列表。
        self.column_record_counts: Dict[str, int] = {column: 0 for column in columns}  # 记录每个列进入 Qd-tree 的非空数据总量，供访问比例统计使用。
        self.indexsize = 0  # 初始化估算索引大小，单位按历史实验输出使用字节。

    def _list_files(self) -> List[str]:  # 枚举数据目录中的 Parquet 文件路径。
        """按确定顺序返回 Parquet 文件路径，同时保留原脚本的路径拼接风格。"""
        files = sorted(os.listdir(self.directory))  # 目录文件名排序，保证构建结果稳定。
        files = files[self.file_offset:]  # 根据起始偏移跳过前若干个文件。
        if self.max_files is not None:  # 如果调用方限制了文件数。
            files = files[: self.max_files]  # 只保留前 max_files 个文件，便于小样本实验。
        if self.directory.endswith("/") or self.directory.endswith("\\"):  # 判断目录字符串是否已有路径分隔符。
            return [self.directory + file for file in files]  # 目录已带分隔符时沿用原脚本拼接方式。
        return [os.path.join(self.directory, file) for file in files]  # 目录未带分隔符时用 os.path.join 拼接。

    def _read_column_values(self, column: str) -> "np.ndarray":  # 读取单列数据并转换为 Qd-tree 输入数组。
        """读取单列数据，并返回 Qd-tree 需要的二维记录数组。

        dataset 返回为 (n_records, 1) 形状，这是 Qd_tree_greedy 需要的一维输入
        格式。Qd-tree 会在重分区过程中把具体数据记录保存在叶子节点里，因此
        这里不再维护 Parquet row id 或 value -> rows 映射。
        """
        import numpy as np  # 懒加载 NumPy，只有真正构建索引时才需要。
        import pyarrow.parquet as pp  # 懒加载 PyArrow，用于读取 Parquet row group。

        values: List[int] = []  # 保存所有非空记录值，作为 Qd-tree 构建数据集。
        files = self._list_files()  # 获取当前实验实际会读取的 Parquet 文件列表。
        print("Qd-tree read column {}, file count {}, max_files {}, file_offset {}".format(column, len(files), self.max_files, self.file_offset), flush=True)  # 输出当前读取范围。
        for file_index, file in enumerate(files, 1):  # 逐个处理数据目录中的 Parquet 文件。
            table = pp.ParquetFile(file)  # 打开当前 Parquet 文件。
            before_file_records = len(values)  # 记录读取当前文件前的累计记录数。
            print("Qd-tree reading file {}/{}: {}, row groups {}".format(file_index, len(files), file, table.num_row_groups), flush=True)  # 输出当前文件读取进度。
            for row_group_index in range(table.num_row_groups):  # 逐个读取 row group 以避免一次性加载全文件。
                row_group_array = table.read_row_group(row_group_index, columns=[column]).column(column)  # 只读取目标列，直接拿到列数组。
                py_values = row_group_array.to_numpy()  # 批量转成 NumPy 数组，兼容旧版 PyArrow 的无参数接口。
                values.extend(int(value) for value in py_values if value is not None)  # 过滤空值并批量追加整数值。
            print("Qd-tree finished file {}/{}, added records {}, total records {}".format(file_index, len(files), len(values) - before_file_records, len(values)), flush=True)  # 输出当前文件完成后的累计记录数。
        if not values:  # 如果整列没有可索引的非空值。
            return np.empty((0, 1), dtype=float)  # 返回空二维数组。
        return np.asarray(values, dtype=float).reshape(-1, 1)  # 返回 Qd-tree 所需的二维数据集。

    def _resolve_min_block_size(self, record_count: int) -> int:  # 根据记录数选择有效叶子大小预算。
        """选择叶子最小记录数预算，同时让小型合成测试仍然可以触发切分。

        真实实验会传入 args.row_group_size，通常是 50000。对于很小的单测数据，
        这个值会超过整份数据，因此这里用记录数的一半作为上限兜底。这样真实
        实验仍按传入预算控制叶子大小，单测也能覆盖 Qd-tree 切分路径。
        """
        max_effective_size = max(1, record_count // 2)  # 用记录数一半作为有效预算上限，避免小数据无法切分。
        if self.min_block_size is not None:  # 如果调用方显式传入预算。
            return max(1, min(int(self.min_block_size), max_effective_size))  # 将显式预算裁剪到 [1, 上限]。
        return max(1, min(DEFAULT_ROW_GROUP_SIZE, max_effective_size))  # 未传预算时使用默认值并同样裁剪。

    def _to_qdtree_queries(self, queries: Iterable[RangeQuery]) -> List[List[List[float]]]:  # 转换 workload 查询为 Qd-tree box。
        """把 Sieve 的闭区间查询转换为 Qd-tree 使用的半开 box。"""
        return [[[float(query[0]), float(query[1]) + self.interval_extension]] for query in queries]  # 将闭区间 [lo, hi] 转成 [lo, hi+interval_extension)。

    @staticmethod  # 声明该方法不依赖实例状态。
    def _node_domain(node: Sequence[object]) -> Tuple[float, float]:  # 提取一维 Qd-tree 叶子的值域边界。
        """从 Qd-tree 叶子节点中取出一维 [low, high) 值域。"""
        domain = node[0][0]  # Qd-tree 节点的 domain 是按维度嵌套的，这里取第一维。
        return float(domain[0]), float(domain[1])  # 返回浮点形式的半开区间左右边界。

    def _node_records(self, node: Sequence[object]) -> List[Record]:  # 从 Qd-tree 节点中取出具体数据记录列表。
        """把节点携带的 records 转成 tuple 列表，保留重复记录。"""
        records: List[Record] = []  # 初始化当前叶子的数据记录列表。
        for record in node[2]:  # 遍历 Qd-tree 叶子中保存的具体记录。
            records.append(tuple(float(value) for value in record))  # 把每条记录转成 tuple，并保留重复值记录。
        return records  # 返回当前叶子内的具体数据记录列表。

    def _build_column(self, column: str, workload_queries: List[RangeQuery]) -> None:  # 为单列构建 Qd-tree 索引。
        """为单列构建 Qd-tree 叶子，并保留每个叶子的具体数据记录。"""
        from index.qdtree.qd_tree import Qd_tree_greedy  # 懒加载 Qd-tree 构建器，避免导入适配器时要求 rtree。

        dataset = self._read_column_values(column)  # 读取目标列数据，作为 Qd-tree 重分区输入。
        self.column_record_counts[column] = len(dataset)  # 记录该列可被 Qd-tree 分区的总数据量，后续用平均访问行数除以它得到访问比例。
        print("Qd-tree column {} loaded records {}".format(column, len(dataset)), flush=True)  # 输出当前列读取完成后的记录数。
        if len(dataset) == 0:  # 如果该列没有可用记录。
            self.indexs[column] = []  # 当前列索引置为空。
            self.leaf_highs[column] = []  # 当前列叶子右边界置为空。
            print("Qd-tree column {} has no records, skip build".format(column), flush=True)  # 输出空列跳过构建的信息。
            return  # 空列无需继续构建。

        min_value = float(dataset[:, 0].min())  # 计算 Qd-tree 全局 domain 的左边界。
        max_value = float(dataset[:, 0].max()) + self.interval_extension  # 计算半开 domain 的右边界，最大值按外部扩展量右扩。
        domains = [[min_value, max_value]]  # 组装一维 Qd-tree domain。
        print("Qd-tree column {} domain [{}, {}), workload queries {}".format(column, min_value, max_value, len(workload_queries)), flush=True)  # 输出当前列值域和 workload 数量。
        if workload_queries:  # 如果 workload 中存在查询。
            queryset = self._to_qdtree_queries(workload_queries)  # 把闭区间 workload 转成半开查询 box。
            min_block_size = self._resolve_min_block_size(len(dataset))  # 计算当前数据规模下有效的叶子大小预算。
            print("Qd-tree building column {}, min_block_size {}".format(column, min_block_size), flush=True)  # 输出 Qd-tree 构建参数。
            kdnodes = Qd_tree_greedy(dataset, queryset, domains, min_block_size)  # 调用 Qd-tree 贪心算法生成携带具体数据的叶子。
            print("Qd-tree greedy build finished for column {}, raw leaf count {}".format(column, len(kdnodes)), flush=True)  # 输出贪心构建完成后的原始叶子数。
        else:  # 如果 workload 没有查询。
            print("Qd-tree column {} has no workload queries, build single leaf".format(column), flush=True)  # 输出无 workload 时的退化构建路径。
            kdnodes = [[domains, len(dataset), dataset.tolist()]]  # 退化为一个覆盖完整 domain 且携带全部数据的叶子。

        leaves = []  # 初始化适配后的叶子列表。
        for node in sorted(kdnodes, key=lambda cur_node: self._node_domain(cur_node)[0]):  # 按叶子左边界排序，保证查询扫描可提前停止。
            low, high = self._node_domain(node)  # 取出当前叶子的半开值域。
            leaves.append((low, high, self._node_records(node)))  # 保存叶子值域和 Qd-tree 返回的具体数据记录。
        self.indexs[column] = leaves  # 保存当前列的 Qd-tree 叶子列表。
        self.leaf_highs[column] = [leaf[1] for leaf in leaves]  # 保存当前列叶子右边界，供查询二分使用。
        self.indexsize += len(leaves) * 16 + sum(len(leaf[2]) * 8 for leaf in leaves)  # 粗略估算索引空间开销。
        print("Qd-tree column {} finalized leaf count {}, estimated size {}B".format(column, len(leaves), self.indexsize), flush=True)  # 输出当前列叶子数和累计索引大小。

    def generateIndexes(self):  # 构建所有目标列的 Qd-tree 索引。
        print("Qd-tree generateIndexes start, workload file {}, columns {}".format(self.workload_file, self.columns), flush=True)  # 输出索引构建开始信息。
        workload_queries = parse_workload_queries(self.workload_file)  # 解析 workload 查询，供所有列复用。
        print("Qd-tree parsed workload queries {}".format(len(workload_queries)), flush=True)  # 输出解析出的 workload 查询数。
        for column in self.columns:  # 遍历需要构建索引的列。
            self._build_column(column, workload_queries)  # 为当前列构建 Qd-tree 叶子和记录集合。
        print("Qd-tree size is {}B".format(self.indexsize), flush=True)  # 输出估算的 Qd-tree 索引空间。

    def range_search(self, data_range, column):  # 查询与闭区间相交的 Qd-tree 叶子。
        """返回所有与闭区间查询相交的 Qd-tree 叶子中的全部数据记录。"""
        if column not in self.indexs:  # 如果请求列没有构建索引。
            return []  # 返回空列表，表示没有需要访问的记录。
        query_low = float(min(data_range[0], data_range[1]))  # 归一化查询左端点。
        query_high = float(max(data_range[0], data_range[1])) + self.interval_extension  # 将闭区间右端点按外部扩展量转成半开区间右端点。
        leaves = self.indexs[column]  # 取出当前列的 Qd-tree 叶子。
        leaf_highs = self.leaf_highs[column]  # 取出当前列叶子右边界列表。
        result = []  # 初始化需要访问的数据记录列表。

        start = bisect_right(leaf_highs, query_low)  # 跳过所有在查询左端点之前结束的叶子。
        for leaf_index in range(start, len(leaves)):  # 从第一个可能相交的叶子开始顺序扫描。
            leaf_low, leaf_high, records = leaves[leaf_index]  # 解包当前叶子的值域和全部数据记录。
            if leaf_low >= query_high:  # 如果当前叶子已经在查询右侧。
                break  # 后续叶子按左边界排序，也不可能相交，可以提前结束。
            if leaf_high > query_low:  # 如果当前叶子与查询半开区间存在交集。
                result.extend(records)  # 加入该叶子节点中的全部数据记录，并保留重复记录。
        return result  # 返回所有相交叶子中的全部数据记录。

    def point_search(self, value, column):  # 执行点查询。
        """点查询复用闭区间查询路径，即 [value, value]。"""
        return self.range_search([value, value], column)  # 将点查询转换成单点闭区间查询。
