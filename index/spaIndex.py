"""SPA 自适应 block-skipping 索引适配器。  # 让 SPA 可以接入 Sieve 项目的统一 Index 接口。

索引初始为空。  # SPA 不预先构建完整索引，而是在 workload 驱动下逐步投资。
range_search/point_search 会观察扫描结果、更新每列预算，并为当前谓词无命中的 row group
逐步构建部分索引。  # 这对应论文中 smooth、workload-driven、cost-bounded 的核心行为。
"""

from __future__ import annotations  # 延迟解析类型注解，减少运行时导入压力。

from bisect import bisect_left  # 引入二分查找，用于在排序值列表中快速判断范围是否可能命中。
import copy  # 复制预算账本和随机状态，用于离线 warmup 的无副作用规划。
from dataclasses import dataclass, field  # 引入 dataclass 和 field，用于定义轻量 block 索引。
import os  # 引入路径工具，用于枚举数据目录中的 Parquet 文件。
import pickle  # 将最终索引写入文件，以文件实际字节数作为对外索引大小。
import re  # 引入正则模块，用于兼容历史日志里的 "for search a-b" 查询格式。
from typing import Dict, Iterable, List, Optional, Sequence, Set, Tuple  # 引入类型标注，提高接口可读性。

from index.index import Index  # 引入项目统一索引基类，保持与其他索引实现一致。
from index.spaceAllocator.spa_budget import BlockKey, SPABudgetAllocator, SPACostModel  # 引入 SPA 预算账本和成本模型。


NumericValue = int  # 统一把可索引列值转换为整数，方便比较和二分。
RangeBounds = Tuple[NumericValue, NumericValue]  # 查询或 row group 边界的二元组类型。
RowGroupBounds = Optional[RangeBounds]  # row group min/max 可能缺失，因此允许 None。
IndexKey = Tuple[str, BlockKey]  # 全局索引标识：(列名, block 标识)。


def _parse_int_token(value: str) -> int:  # 解析 workload 中的整数 token。
    value = value.strip()  # 去掉首尾空白，避免换行和空格影响转换。
    try:  # 优先尝试按标准整数解析。
        return int(value)  # 能直接转 int 时返回整数。
    except ValueError:  # 如果 token 是 "1.0" 这类浮点写法。
        return int(float(value))  # 先转 float 再转 int，兼容历史 workload。


def parse_spa_workload_queries(workload_file: str) -> List[List[int]]:  # 从 workload 文件提取闭区间查询。
    """解析 Sieve workload 文件为闭区间查询。  # 支持 range、point 和部分旧日志格式。"""
    queries: List[List[int]] = []  # 初始化查询列表，每个元素是 [start, end]。
    with open(workload_file, "r", encoding="UTF-8") as workload:  # 按 UTF-8 打开 workload 文件。
        for line in workload:  # 逐行读取 workload。
            line = line.strip()  # 去掉首尾空白，方便判断行类型。
            if not line or line.startswith("#"):  # 跳过空行和注释行。
                continue  # 当前行不产生查询，继续下一行。
            if line.startswith("range:"):  # 处理标准范围查询格式。
                values = line.split(":", 1)[1].split(",")  # 取冒号后的两个端点 token。
                if len(values) < 2:  # 如果端点数量不足。
                    continue  # 跳过格式不完整的 range 行。
                start = _parse_int_token(values[0])  # 解析左端点。
                end = _parse_int_token(values[1])  # 解析右端点。
                queries.append([min(start, end), max(start, end)])  # 归一化为从小到大的闭区间。
            elif line.startswith("point:"):  # 处理点查询格式。
                value = _parse_int_token(line.split(":", 1)[1].split(",")[0])  # 解析 point 后的单值。
                queries.append([value, value])  # 点查询转成左右端点相同的闭区间。
            elif "for search" in line:  # 兼容部分旧实验日志里的查询描述。
                match = re.search(r"(-?\d+)-(-?\d+)", line)  # 从日志行中提取 a-b 形式的两个整数。
                if match:  # 如果正则成功匹配到两个端点。
                    start = _parse_int_token(match.group(1))  # 解析第一个端点。
                    end = _parse_int_token(match.group(2))  # 解析第二个端点。
                    queries.append([min(start, end), max(start, end)])  # 归一化并加入查询列表。
    return queries  # 返回解析到的所有闭区间查询。


def _coerce_scalar(value) -> Optional[NumericValue]:  # 将 PyArrow/Python 标量转换为可比较数值。
    """把不同来源的标量转成整数。  # None 或无法解析的字符串会返回 None。"""
    if hasattr(value, "as_py"):  # PyArrow scalar 通常有 as_py 方法。
        value = value.as_py()  # 转成普通 Python 值，方便后续统一处理。
    if value is None:  # 空值不能参与索引比较。
        return None  # 返回 None 让调用方过滤。
    if isinstance(value, bytes):  # 如果 Parquet 值是 bytes。
        value = value.decode("utf-8")  # 按 UTF-8 解码成字符串。
    if isinstance(value, str):  # 如果值是字符串。
        text = value.strip()  # 去掉字符串首尾空白。
        if not text:  # 空字符串没有可索引含义。
            return None  # 返回 None 让调用方过滤。
        try:  # 优先尝试把字符串解析成数字。
            return int(text)  # 数字字符串直接转整数。
        except ValueError:  # 如果不是数字字符串。
            return None  # 当前实现不索引无法解析成整数的字符串。
    return int(value)  # 其他数值类型统一转成 int。


def _format_bytes(byte_count: int) -> str:
    units = ["B", "KiB", "MiB", "GiB", "TiB"]
    size = float(byte_count)
    unit_index = 0
    while size >= 1024 and unit_index < len(units) - 1:
        size /= 1024
        unit_index += 1
    if unit_index == 0:
        return "{} {}".format(int(size), units[unit_index])
    return "{:.2f} {}".format(size, units[unit_index])


def _normalize_range(data_range: Sequence[object]) -> RangeBounds:  # 归一化查询范围端点。
    if len(data_range) < 2:  # 查询范围必须至少包含两个端点。
        raise ValueError("data_range must contain start and end")  # 端点不足时直接报错。
    left = _coerce_scalar(data_range[0])  # 转换左端点。
    right = _coerce_scalar(data_range[1])  # 转换右端点。
    if left is None or right is None:  # 任一端点无法转换则不能执行查询。
        raise ValueError("data_range endpoints must be non-null numeric values")  # 抛出明确错误。
    return (min(left, right), max(left, right))  # 返回从小到大的闭区间。


def _range_overlaps(bounds: RowGroupBounds, low: NumericValue, high: NumericValue) -> bool:  # 判断查询是否与 row group min/max 相交。
    if bounds is None:  # 如果缺少 row group min/max 元数据。
        return True  # 保守处理为可能相交，避免漏查。
    return not (bounds[1] < low or bounds[0] > high)  # 闭区间不在查询左侧或右侧时即相交。


@dataclass  # 自动生成初始化函数。
class SPABlockIndex:  # 表示一个已被 SPA 投资构建的 row group 级索引。
    """单个 row group 的排序去重值索引。  # 当前复现版本用它判断范围谓词是否可能命中。"""

    values: List[NumericValue] = field(default_factory=list)  # 保存该 row group 中目标列的排序去重值。

    @classmethod  # 声明这是类方法，返回当前类的实例。
    def from_values(cls, values: Iterable[object]) -> "SPABlockIndex":  # 从原始列值构建 block 索引。
        normalized = sorted(  # 对去重后的可比较值排序，供二分查找使用。
            {  # 使用集合去重，减少索引空间。
                coerced  # 集合中的元素是已转换成 int 的值。
                for coerced in (_coerce_scalar(value) for value in values)  # 逐个转换原始值。
                if coerced is not None  # 过滤空值和无法比较的值。
            }  # 去重集合结束。
        )  # 排序结束。
        return cls(normalized)  # 返回包含排序值的新 block 索引。

    @property  # 将 byte_size 暴露为只读属性。
    def byte_size(self) -> int:  # 估算当前 block 索引占用字节数。
        return self.estimate_byte_size(len(self.values))  # 使用与 warmup 规划一致的空间估算公式。

    @staticmethod
    def estimate_byte_size(distinct_value_count: int) -> int:
        return 16 + int(distinct_value_count) * 8

    def may_match_range(self, low: NumericValue, high: NumericValue) -> bool:  # 判断范围查询是否可能命中该 block。
        if not self.values:  # 如果 block 没有可索引值。
            return False  # 没有值就不可能命中。
        pos = bisect_left(self.values, low)  # 找到第一个 >= low 的值位置。
        return pos < len(self.values) and self.values[pos] <= high  # 如果该值存在且 <= high，则范围可能命中。

    def may_match_point(self, value: object) -> bool:  # 判断点查询是否可能命中该 block。
        point = _coerce_scalar(value)  # 将点查询值转换成可比较数值。
        if point is None:  # 如果点值无法转换。
            return False  # 保守返回不命中。
        return self.may_match_range(point, point)  # 点查询复用单点范围查询判断。


@dataclass(frozen=True)
class _SPAWarmupBlockStats:
    match_mask: int
    access_count: int
    no_match_count: int
    distinct_value_count: int
    index_byte_size: int

    def matched(self, query_index: int) -> bool:
        return bool(self.match_mask & (1 << query_index))


@dataclass(frozen=True)
class _SPAWarmupPlan:
    allocator: SPABudgetAllocator
    index_byte_size: int
    new_blocks: Set[BlockKey]


class RootSPAIndex(Index):  # SPA 的根索引类，兼容项目 Index 接口。
    """兼容项目 Index 接口的 SPA 实现。  # 提供 generateIndexes、range_search 和 point_search。

    generateIndexes() 只加载 row group min/max 元数据。  # SPA 的 block 索引不会预先全量构建。
    具体 block 索引会在 range_search() 中作为副作用逐步构建。  # 这正是 SPA 的 smooth 自适应过程。
    """

    def __init__(  # 初始化 SPA 根索引。
        self,  # 当前索引实例。
        directory,  # Parquet 数据目录。
        columns,  # 需要管理的列名列表。
        deposit_factor: float = 0.1,  # fd：无命中扫描后的预算充值比例。
        reinvest_factor: float = 0.5,  # fr：成功跳过扫描后的收益再投资比例。
        scan_cost: float = 1.0,  # tscan：扫描一个 row group 的归一化成本。
        build_cost: float = 1.0,  # tbuild：构建一个 row group 索引的归一化成本。
        probe_cost: float = 0.01,  # tprobe：探测一个 row group 索引的归一化成本。
        max_index_count: Optional[int] = None,  # 可选最大索引数量，用于触发 deconstruction。
        max_index_bytes: Optional[int] = None,  # 可选最大索引字节数，用于模拟空间压力。
        random_seed: Optional[int] = 0,  # 随机拆除索引时使用的种子。
        max_files: Optional[int] = None,  # 可选最大读取文件数，便于小样本实验。
        file_offset: int = 0,  # 可选文件起始偏移，便于分片实验。
        print_progress: bool = False,  # 是否输出初始化和构建进度。
    ):  # 初始化参数结束。
        super(RootSPAIndex, self).__init__(directory, columns)  # 调用基类初始化目录和列信息。
        self.directory = directory  # 保存数据目录。
        self.columns = columns  # 保存 SPA 管理的列。
        self.max_index_count = max_index_count  # 保存索引数量上限。
        self.max_index_bytes = max_index_bytes  # 保存索引空间上限。
        self.max_files = None if max_files is None else int(max_files)  # 标准化最大文件数参数。
        self.file_offset = int(file_offset)  # 标准化文件偏移参数。
        self.print_progress = print_progress  # 保存是否打印进度的配置。
        if self.max_index_count is not None and self.max_index_count < 0:  # 数量上限不能为负。
            raise ValueError("max_index_count must be non-negative")  # 非法数量上限直接报错。
        if self.max_index_bytes is not None and self.max_index_bytes < 0:  # 字节上限不能为负。
            raise ValueError("max_index_bytes must be non-negative")  # 非法空间上限直接报错。
        if self.max_files is not None and self.max_files <= 0:  # 如果限制文件数，则必须为正数。
            raise ValueError("max_files must be positive when provided")  # 非法文件数直接报错。
        if self.file_offset < 0:  # 文件偏移不能为负。
            raise ValueError("file_offset must be non-negative")  # 非法偏移直接报错。

        cost_model = SPACostModel(  # 构造 SPA 成本模型。
            deposit_factor=deposit_factor,  # 设置 fd。
            reinvest_factor=reinvest_factor,  # 设置 fr。
            scan_cost=scan_cost,  # 设置 tscan。
            build_cost=build_cost,  # 设置 tbuild。
            probe_cost=probe_cost,  # 设置 tprobe。
        )  # 成本模型构造结束。
        self.allocator = SPABudgetAllocator(columns, cost_model, random_seed=random_seed)  # 创建每列预算账本。
        self.indexes: Dict[str, Dict[BlockKey, SPABlockIndex]] = {  # 保存真正的 block 索引内容。
            column: {} for column in columns  # 每列对应一个 block_key -> SPABlockIndex 映射。
        }  # 索引内容字典结束。
        self.row_group_bounds: Dict[str, Dict[str, List[RowGroupBounds]]] = {  # 保存 Parquet row group min/max 元数据。
            column: {} for column in columns  # 每列对应 file -> row group bounds 列表。
        }  # row group 元数据字典结束。
        self.files: List[str] = []  # 保存实际参与实验的 Parquet 文件路径列表。
        self._resource_index_bytes = 0  # 仅用于构建期间执行 max_index_bytes 资源约束。
        self.indexsize: Optional[int] = None  # 保存最近一次落盘索引文件的实际字节数。
        self.index_file: Optional[str] = None  # 保存 indexsize 对应的索引文件路径。

    def _log(self, message: str) -> None:  # 内部进度输出函数。
        if self.print_progress:  # 只有打开进度开关才打印。
            print(message, flush=True)  # 立即输出并刷新，方便长实验观察进度。

    def _invalidate_persisted_size(self) -> None:
        self.indexsize = None
        self.index_file = None

    def _list_files(self) -> List[str]:  # 枚举数据目录中的文件。
        files = sorted(os.listdir(self.directory))  # 排序目录项，保证实验结果可复现。
        files = files[self.file_offset :]  # 按 file_offset 跳过前面的文件。
        if self.max_files is not None:  # 如果设置了最大文件数。
            files = files[: self.max_files]  # 只保留前 max_files 个文件。
        result = []  # 初始化完整路径列表。
        for name in files:  # 遍历筛选后的文件名。
            path = (  # 拼接文件完整路径。
                self.directory + name  # 如果 directory 已经带分隔符，沿用项目旧脚本的拼接风格。
                if self.directory.endswith("/") or self.directory.endswith("\\")  # 判断目录是否已有路径分隔符。
                else os.path.join(self.directory, name)  # 否则使用 os.path.join 安全拼接。
            )  # 路径表达式结束。
            if os.path.isfile(path):  # 只保留普通文件，跳过子目录。
                result.append(path)  # 加入候选 Parquet 文件列表。
        return result  # 返回完整路径列表。

    def generateIndexes(self):  # 初始化 SPA 索引。
        """初始化 SPA 元数据。  # 注意：此处不预建 block 索引。"""
        self.files = self._list_files()  # 枚举参与实验的数据文件。
        for column in self.columns:  # 遍历每个目标列。
            self._load_column_metadata(column)  # 加载该列的 row group min/max 元数据。
        self._log("SPA initialized columns {}, files {}".format(self.columns, len(self.files)))  # 输出初始化摘要。

    def _load_column_metadata(self, column: str) -> None:  # 加载某列的 Parquet row group 元数据。
        import pyarrow.parquet as pp  # 懒加载 PyArrow，避免导入模块时就要求安装重依赖。

        if not self.files:  # 如果尚未枚举文件。
            self.files = self._list_files()  # 立即枚举文件。
        self.row_group_bounds[column] = {}  # 重置该列的 min/max 元数据。
        for file in self.files:  # 遍历每个 Parquet 文件。
            table = pp.ParquetFile(file)  # 打开 Parquet 文件。
            schema_names = list(table.schema_arrow.names)  # 读取 schema 中的列名列表。
            if column not in schema_names:  # 如果目标列不存在。
                raise ValueError("column {} not found in {}".format(column, file))  # 直接报错，避免静默漏查。
            column_index = schema_names.index(column)  # 找到目标列在 row group 元数据中的列序号。
            file_bounds: List[RowGroupBounds] = []  # 初始化当前文件每个 row group 的 min/max 列表。
            for row_group_index in range(table.num_row_groups):  # 遍历当前文件所有 row group。
                stats = table.metadata.row_group(row_group_index).column(column_index).statistics  # 读取该 row group 的列统计信息。
                if stats is None or not stats.has_min_max:  # 如果缺少 min/max 统计。
                    file_bounds.append(None)  # 保存 None，后续查询时保守认为可能相交。
                    continue  # 继续处理下一个 row group。
                low = _coerce_scalar(stats.min)  # 将 min 统计值转成可比较数值。
                high = _coerce_scalar(stats.max)  # 将 max 统计值转成可比较数值。
                if low is None or high is None:  # 如果 min/max 无法转换。
                    file_bounds.append(None)  # 保存 None，后续保守处理。
                else:  # 如果 min/max 都可比较。
                    file_bounds.append((min(low, high), max(low, high)))  # 保存归一化后的闭区间边界。
            self.row_group_bounds[column][file] = file_bounds  # 保存当前文件的 row group 边界列表。
            self._log(  # 输出当前文件元数据加载进度。
                "SPA metadata column {}, file {}, row groups {}".format(  # 组装进度字符串。
                    column, file, len(file_bounds)  # 填入列名、文件路径和 row group 数。
                )  # format 调用结束。
            )  # _log 调用结束。

    def _ensure_metadata(self, column: str) -> None:  # 确保查询前已有该列元数据。
        if column not in self.row_group_bounds:  # 如果 row_group_bounds 里没有该列。
            self.row_group_bounds[column] = {}  # 先创建空映射。
        if not self.row_group_bounds[column]:  # 如果该列元数据还没加载。
            self._load_column_metadata(column)  # 立即加载该列元数据。

    def _scan_row_group(self, file: str, row_group_index: int, column: str) -> List[NumericValue]:  # 读取一个 row group 的目标列值。
        import pyarrow.parquet as pp  # 懒加载 PyArrow，只在真实扫描 Parquet 时需要。

        table = pp.ParquetFile(file)  # 打开目标 Parquet 文件。
        row_group = table.read_row_group(row_group_index, columns=[column]).column(column)  # 只读取目标 row group 的目标列。
        values: List[NumericValue] = []  # 初始化可比较值列表。
        for value in row_group:  # 遍历当前 row group 的列值。
            coerced = _coerce_scalar(value)  # 将列值转换成可比较数值。
            if coerced is not None:  # 过滤空值和不可比较值。
                values.append(coerced)  # 保存可索引值。
        return values  # 返回当前 row group 的目标列值列表。

    @staticmethod  # 该函数不依赖实例状态。
    def _values_match_range(  # 判断一组值是否与查询范围有精确命中。
        values: Iterable[NumericValue], low: NumericValue, high: NumericValue  # 输入值集合和闭区间边界。
    ) -> bool:  # 返回是否命中。
        return any(low <= value <= high for value in values)  # 只要任一值落入闭区间，就认为 block 需要扫描。

    def _install_index(  # 在预算允许后真正安装一个 block 索引。
        self, column: str, block_key: BlockKey, values: Iterable[object]  # 输入列名、block 标识和该 block 的原始值。
    ) -> bool:  # 返回是否安装成功。
        if not self.allocator.build_index(column, block_key):  # 先让预算账本尝试扣除 tbuild 并登记索引。
            return False  # 如果预算不足或索引已存在，则不安装。
        block_index = SPABlockIndex.from_values(values)  # 从当前 row group 的列值构建排序去重索引。
        self.indexes[column][block_key] = block_index  # 保存索引内容。
        self._resource_index_bytes += block_index.byte_size  # 累加内部资源记账空间。
        self._invalidate_persisted_size()  # 索引内容变化后，旧落盘文件大小不再有效。
        self._maybe_deconstruct()  # 检查是否超过数量或空间限制，必要时随机拆除索引。
        return True  # 返回安装成功。

    def _drop_index(self, column: str, block_key: BlockKey) -> bool:  # 删除一个已安装的 block 索引。
        block_index = self.indexes.get(column, {}).pop(block_key, None)  # 从索引内容映射中移除目标索引。
        if block_index is None:  # 如果索引内容不存在。
            return False  # 返回删除失败。
        self._resource_index_bytes -= block_index.byte_size  # 扣减内部资源记账空间。
        self._invalidate_persisted_size()  # 索引内容变化后，旧落盘文件大小不再有效。
        self.allocator.drop_index(column, block_key)  # 同步更新预算账本里的已建索引集合。
        return True  # 返回删除成功。

    def _maybe_deconstruct(self) -> None:  # 根据资源限制执行随机拆除。
        """资源压力下随机删除索引。  # 对应论文 proof-of-concept 的简单 deconstruction 策略。"""
        while True:  # 持续检查，直到满足数量和空间限制。
            over_count = (  # 判断索引数量是否超过上限。
                self.max_index_count is not None  # 只有设置了数量上限才检查。
                and self.allocator.indexed_block_count() > self.max_index_count  # 当前索引数量超过上限则为 True。
            )  # 数量超限判断结束。
            over_bytes = (  # 判断索引空间是否超过上限。
                self.max_index_bytes is not None and self._resource_index_bytes > self.max_index_bytes  # 设置上限且内部资源记账超限。
            )  # 空间超限判断结束。
            if not over_count and not over_bytes:  # 如果两个限制都满足。
                return  # 无需拆除，退出循环。
            candidate = self.allocator.choose_random_index()  # 随机选择一个已建索引作为拆除候选。
            if candidate is None:  # 如果当前没有索引可拆。
                return  # 直接退出。
            self._drop_index(candidate[0], candidate[1])  # 删除随机选中的索引。

    def range_search(self, data_range, column):  # 执行范围查询，并按 SPA 规则自适应建索引。
        """执行查询并自适应构建 SPA row-group 索引。  # 返回需要访问的 row group 集合。"""
        if column not in self.columns:  # 如果查询列不属于当前索引管理范围。
            return set()  # 返回空集合。
        self._ensure_metadata(column)  # 确保该列的 row group min/max 元数据已加载。
        low, high = _normalize_range(data_range)  # 将查询范围归一化为闭区间。
        rowgroups: Set[str] = set()  # 初始化结果 row group 集合，格式沿用项目的 "file-rgid"。
        for file, bounds_by_row_group in self.row_group_bounds[column].items():  # 遍历每个文件及其 row group 边界。
            for row_group_index, bounds in enumerate(bounds_by_row_group):  # 遍历当前文件的每个 row group。
                if not _range_overlaps(bounds, low, high):  # 先用 Parquet min/max 做廉价跳过。
                    continue  # min/max 不相交时直接跳过该 row group。

                block_key = (file, row_group_index)  # 构造 SPA block 标识。
                block_index = self.indexes[column].get(block_key)  # 查询当前 block 是否已有 SPA 索引。
                if block_index is not None:  # 如果已有 SPA 索引。ff
                    may_match = block_index.may_match_range(low, high)  # 用 block 索引判断谓词是否可能命中。
                    self.allocator.record_probe(column, skipped=not may_match)  # 按 probe 结果更新预算：跳过则 reinvest，未跳过则扣罚。
                    if may_match:  # 如果索引判断可能命中。
                        rowgroups.add("{}-{}".format(file, row_group_index))  # 加入需要访问的 row group。
                    continue  # 已有索引路径处理完毕，继续下一个 row group。

                values = self._scan_row_group(file, row_group_index, column)  # 没有 SPA 索引时读取并扫描该 row group。
                matched = self._values_match_range(values, low, high)  # 精确判断当前谓词是否在该 block 内命中。
                self.allocator.record_unindexed_scan(column, matched=matched)  # 按扫描结果更新预算：无命中才充值。
                if matched:  # 如果扫描发现有命中。
                    rowgroups.add("{}-{}".format(file, row_group_index))  # 该 row group 必须被访问。
                    continue  # 命中 block 不会在当前查询后构建“跳过型”索引。
                if self.allocator.can_build(column):  # 如果无命中且当前列预算足以支付 tbuild。
                    self._install_index(column, block_key, values)  # 为该 row group 构建 SPA 部分索引。
        return rowgroups  # 返回本次查询需要访问的 row group 集合。

    def range_search_readonly(self, data_range, column):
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

    def point_search(self, value, column):  # 执行点查询。
        return self.range_search([value, value], column)  # 点查询复用左右端点相同的范围查询。

    @staticmethod
    def _warmup_query_ids_for_bounds(
        bounds: RowGroupBounds, queries: Sequence[RangeBounds]
    ) -> List[int]:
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
        # 该排序列表只用于当前块的命中统计，函数返回前即释放，不会创建或暂存 SPABlockIndex。
        distinct_values = sorted(
            {
                coerced
                for coerced in (_coerce_scalar(value) for value in values)
                if coerced is not None
            }
        )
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
        match_mask = 0
        for query_index in query_ids:
            low, high = queries[query_index]
            if block_index.may_match_range(low, high):
                match_mask |= 1 << query_index
        return match_mask

    def _analyze_warmup_workload(
        self, queries: Sequence[RangeBounds], column: str
    ) -> Dict[BlockKey, _SPAWarmupBlockStats]:
        block_stats: Dict[BlockKey, _SPAWarmupBlockStats] = {}
        for file, bounds_by_row_group in self.row_group_bounds[column].items():
            for row_group_index, bounds in enumerate(bounds_by_row_group):
                query_ids = self._warmup_query_ids_for_bounds(bounds, queries)
                if not query_ids:
                    continue

                block_key = (file, row_group_index)
                block_index = self.indexes[column].get(block_key)
                if block_index is None:
                    values = self._scan_row_group(file, row_group_index, column)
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
        return block_stats

    def _warmup_current_index_sizes(self) -> Dict[IndexKey, int]:
        index_sizes: Dict[IndexKey, int] = {}
        for indexed_column, indexed_blocks in self.allocator.indexed_blocks.items():
            actual_blocks = set(self.indexes.get(indexed_column, {}))
            if actual_blocks != set(indexed_blocks):
                raise RuntimeError(
                    "SPA allocator and index contents disagree for column {}".format(
                        indexed_column
                    )
                )
            for block_key in indexed_blocks:
                index_sizes[(indexed_column, block_key)] = self.indexes[indexed_column][
                    block_key
                ].byte_size
        if sum(index_sizes.values()) != self._resource_index_bytes:
            raise RuntimeError("SPA resource byte accounting does not match installed indexes")
        return index_sizes

    def _warmup_apply_deconstruction(
        self,
        allocator: SPABudgetAllocator,
        index_sizes: Dict[IndexKey, int],
        index_byte_size: int,
    ) -> int:
        while True:
            over_count = (
                self.max_index_count is not None
                and allocator.indexed_block_count() > self.max_index_count
            )
            over_bytes = (
                self.max_index_bytes is not None
                and index_byte_size > self.max_index_bytes
            )
            if not over_count and not over_bytes:
                return index_byte_size

            candidate = allocator.choose_random_index()
            if candidate is None:
                return index_byte_size
            candidate_size = index_sizes.pop(candidate, None)
            if candidate_size is None:
                raise RuntimeError("missing planned SPA index size for {}".format(candidate))
            allocator.drop_index(candidate[0], candidate[1])
            index_byte_size -= candidate_size

    def _plan_warmup_workload(
        self,
        queries: Sequence[RangeBounds],
        column: str,
        block_stats: Dict[BlockKey, _SPAWarmupBlockStats],
    ) -> _SPAWarmupPlan:
        allocator = copy.deepcopy(self.allocator)
        index_sizes = self._warmup_current_index_sizes()
        index_byte_size = self._resource_index_bytes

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
                        continue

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

        if sum(index_sizes.values()) != index_byte_size:
            raise RuntimeError("planned SPA indexsize does not match planned indexes")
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
        plan: _SPAWarmupPlan,
    ) -> None:
        materialized: Dict[BlockKey, SPABlockIndex] = {}
        remaining_blocks = set(plan.new_blocks)
        for file, bounds_by_row_group in self.row_group_bounds[column].items():
            for row_group_index in range(len(bounds_by_row_group)):
                block_key = (file, row_group_index)
                if block_key not in remaining_blocks:
                    continue
                values = self._scan_row_group(file, row_group_index, column)
                block_index = SPABlockIndex.from_values(values)
                expected_size = block_stats[block_key].index_byte_size
                if block_index.byte_size != expected_size:
                    raise RuntimeError(
                        "SPA row group changed between warmup passes: {}".format(block_key)
                    )
                materialized[block_key] = block_index
                remaining_blocks.remove(block_key)
        if remaining_blocks:
            raise RuntimeError(
                "planned SPA blocks are missing from metadata: {}".format(
                    sorted(remaining_blocks)
                )
            )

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
        if actual_index_byte_size != plan.index_byte_size:
            raise RuntimeError("materialized SPA indexsize does not match warmup plan")

        self.indexes = final_indexes
        self.allocator = plan.allocator
        self._resource_index_bytes = actual_index_byte_size
        self._invalidate_persisted_size()

    def warmup_from_workload(self, workload_file: str, column: str) -> None:  # 用 workload 文件预热 SPA。
        """用两遍批量流程统计 workload、规划预算并物化最终索引。"""
        if column not in self.columns:
            return
        queries = [
            _normalize_range(query) for query in parse_spa_workload_queries(workload_file)
        ]
        if not queries:
            return

        self._ensure_metadata(column)
        block_stats = self._analyze_warmup_workload(queries, column)
        plan = self._plan_warmup_workload(queries, column, block_stats)
        self._materialize_warmup_plan(column, block_stats, plan)

    def save_indexes(self, output_file: str) -> int:
        output_path = os.path.abspath(output_file)
        output_directory = os.path.dirname(output_path)
        if output_directory:
            os.makedirs(output_directory, exist_ok=True)
        with open(output_path, "wb") as output:
            pickle.dump(self.indexes, output)
        self.index_file = output_path
        self.indexsize = os.path.getsize(output_path)
        return self.indexsize

    def summary(self) -> Dict[str, object]:  # 导出 SPA 当前状态摘要。
        return {  # 返回可打印和可序列化的字典。
            "indexsize": None if self.indexsize is None else _format_bytes(self.indexsize),
            "indexsize_bytes": self.indexsize,
            "index_file": self.index_file,
            "index_count": self.allocator.indexed_block_count(),  # 当前已建 SPA block 索引总数。
            "columns": self.allocator.snapshot(),  # 每列预算、索引数量和统计计数器。
        }  # 摘要字典结束。
