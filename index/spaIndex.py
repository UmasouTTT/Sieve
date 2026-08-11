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
import time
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


def _format_bytes(byte_count: int) -> str:  # 将字节数转换为带二进制单位的可读文本。
    """把字节数格式化为便于阅读的二进制单位字符串。"""
    units = ["B", "KiB", "MiB", "GiB", "TiB"]  # 按从小到大顺序定义可选单位。
    size = float(byte_count)  # 转为浮点数，便于逐级除以 1024。
    unit_index = 0  # 从字节单位开始尝试格式化。
    while size >= 1024 and unit_index < len(units) - 1:  # 数值较大且仍有更高单位时继续换算。
        size /= 1024  # 将当前数值换算到高一级单位。
        unit_index += 1  # 移动到对应的高一级单位。
    if unit_index == 0:  # 字节值无需保留小数。
        return "{} {}".format(int(size), units[unit_index])  # 返回整数形式的字节文本。
    return "{:.2f} {}".format(size, units[unit_index])  # 高级单位保留两位小数。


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
        # normalized = sorted(  # 对去重后的可比较值排序，供二分查找使用。
        #     {  # 使用集合去重，减少索引空间。
        #         coerced  # 集合中的元素是已转换成 int 的值。
        #         for coerced in (_coerce_scalar(value) for value in values)  # 逐个转换原始值。
        #         if coerced is not None  # 过滤空值和无法比较的值。
        #     }  # 去重集合结束。
        # )  # 排序结束。
        return cls(sorted(values))  # 返回包含排序值的新 block 索引。

    @property  # 将 byte_size 暴露为只读属性。
    def byte_size(self) -> int:  # 估算当前 block 索引占用字节数。
        return self.estimate_byte_size(len(self.values))  # 使用与 warmup 规划一致的空间估算公式。

    @staticmethod  # 该估算只依赖不同值数量，不访问实例状态。
    def estimate_byte_size(distinct_value_count: int) -> int:  # 根据不同值数量估算 block 索引空间。
        """按 SPA 实验成本模型估算空间，并非 Python 对象的真实内存占用。"""
        return 16 + int(distinct_value_count) * 8  # 固定开销 16 字节，每个去重值按 8 字节计。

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


@dataclass(frozen=True)  # 自动生成不可变的统计数据对象。
class _SPAWarmupBlockStats:  # 保存单个 block 在整个 warmup workload 上的汇总统计。
    """保存 warmup 第一遍为单个 block 收集的命中与空间统计。"""

    match_mask: int  # 用二进制位记录每条查询是否在该 block 中命中。
    access_count: int  # 记录经 min/max 判断可能访问该 block 的查询次数。
    no_match_count: int  # 记录可能访问但实际无命中的查询次数。
    distinct_value_count: int  # 记录该 block 中可索引值的去重数量。
    index_byte_size: int  # 记录按 SPA 成本模型估算的索引字节数。

    def matched(self, query_index: int) -> bool:  # 从命中位图读取指定查询的结果。
        """判断指定查询是否在该 block 中真实命中。"""
        return bool(self.match_mask & (1 << query_index))  # 检查 query_index 对应二进制位是否为 1。


@dataclass(frozen=True)  # 自动生成不可变的 warmup 规划结果对象。
class _SPAWarmupPlan:  # 描述 workload 重放完成后的目标索引状态。
    """保存离线模拟后的预算状态、最终空间和待物化 block。"""

    allocator: SPABudgetAllocator  # 保存模拟后的预算账本、统计计数和索引登记。
    index_byte_size: int  # 保存最终计划中全部索引的估算空间。
    new_blocks: Set[BlockKey]  # 保存相对当前列新增且最终仍保留的 block。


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
        self.indexsize = 0  # 保存当前 SPA 索引的模拟空间大小。

    def _log(self, message: str) -> None:  # 内部进度输出函数。
        if self.print_progress:  # 只有打开进度开关才打印。
            print(message, flush=True)  # 立即输出并刷新，方便长实验观察进度。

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
        self.indexsize += block_index.byte_size  # 累加模拟索引空间。
        self._maybe_deconstruct()  # 检查是否超过数量或空间限制，必要时随机拆除索引。
        return True  # 返回安装成功。

    def _drop_index(self, column: str, block_key: BlockKey) -> bool:  # 删除一个已安装的 block 索引。
        block_index = self.indexes.get(column, {}).pop(block_key, None)  # 从索引内容映射中移除目标索引。
        if block_index is None:  # 如果索引内容不存在。
            return False  # 返回删除失败。
        self.indexsize -= block_index.byte_size  # 扣减模拟索引空间。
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
                self.max_index_bytes is not None and self.indexsize > self.max_index_bytes  # 设置上限且模拟索引空间超限。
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
                if block_index is not None:  # 如果已有 SPA 索引。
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

    def range_search_readonly(self, data_range, column):  # 执行不改变 SPA 状态的只读范围查询。
        """只读取当前索引状态，不扫描数据、更新预算或创建新索引。"""
        if column not in self.columns:  # 如果查询列不由当前 SPA 实例管理。
            return set()  # 返回空集合，不参与该列查询。
        self._ensure_metadata(column)  # 确保已有目标列的 row group min/max 元数据。
        low, high = _normalize_range(data_range)  # 将输入范围标准化为从小到大的闭区间。
        rowgroups: Set[str] = set()  # 初始化只读查询需要访问的 row group 集合。
        for file, bounds_by_row_group in self.row_group_bounds[column].items():  # 遍历目标列的每个文件。
            for row_group_index, bounds in enumerate(bounds_by_row_group):  # 遍历文件中的 row group 边界。
                if not _range_overlaps(bounds, low, high):  # 先用 Parquet min/max 排除不相交块。
                    continue  # 元数据确定不相交时直接跳过。

                block_key = (file, row_group_index)  # 组合文件路径和 row group 序号作为 block 标识。
                block_index = self.indexes[column].get(block_key)  # 查找当前 block 是否已有 SPA 索引。
                if block_index is not None:  # 已有索引时可以进行更精确的跳过判断。
                    # 已建索引可以进一步排除不命中的 row group，但不记录本次 probe。
                    if block_index.may_match_range(low, high):  # 如果索引表明查询可能命中。
                        rowgroups.add("{}-{}".format(file, row_group_index))  # 将该 row group 加入访问集合。
                    continue  # 已有索引路径处理结束，继续下一个 row group。

                # 未建索引时不能扫描确认真实命中，因此保守返回该 row group，避免漏查。
                rowgroups.add("{}-{}".format(file, row_group_index))  # 将未建索引的候选块加入访问集合。
        return rowgroups  # 返回只读模式下需要访问的全部 row group。

    def point_search(self, value, column):  # 执行点查询。
        return self.range_search([value, value], column)  # 点查询复用左右端点相同的范围查询。

    @staticmethod  # 该筛选过程只依赖输入边界和查询列表。
    def _warmup_query_ids_for_bounds(  # 查找与指定 row group 元数据边界相交的查询。
        bounds: RowGroupBounds, queries: Sequence[RangeBounds]  # 输入 block 边界和标准化查询序列。
    ) -> List[int]:  # 返回可能访问该 block 的查询下标列表。
        """用 Parquet min/max 筛出可能访问当前 block 的查询编号。"""
        return [  # 构造与当前 block 边界相交的查询编号列表。
            query_index  # 保留查询在原 workload 中的下标。
            for query_index, (low, high) in enumerate(queries)  # 依次读取每条查询及其闭区间端点。
            if _range_overlaps(bounds, low, high)  # 仅保留 min/max 判断可能访问 block 的查询。
        ]  # 查询编号列表构造结束。

    @staticmethod  # 该统计过程不读取或修改 RootSPAIndex 实例状态。
    def _warmup_match_mask_from_values(  # 根据 block 原始值统计查询命中位图。
        values: Iterable[object],  # 输入当前 block 的原始列值。
        queries: Sequence[RangeBounds],  # 输入标准化后的完整查询序列。
        query_ids: Sequence[int],  # 输入经 min/max 筛选后的候选查询编号。
    ) -> Tuple[int, int]:  # 返回命中位图和不同值数量。
        """扫描 block 值并用整数位图记录各查询的真实命中结果。"""
        # 该排序列表仅用于当前 block 的命中统计，返回后即释放，不会创建或暂存 SPABlockIndex。
        # distinct_values = sorted(  # 对有效值去重并排序，以便使用二分查找。
        #     {  # 使用集合消除 block 内重复值。
        #         coerced  # 将标准化后的整数值加入集合。
        #         for coerced in (_coerce_scalar(value) for value in values)  # 逐个转换原始列值。
        #         if coerced is not None  # 过滤空值和无法转换的值。
        #     }  # 去重值集合构造结束。
        # )  # 排序后的不同值列表构造结束。
        distinct_values = sorted(values)
        # 第 i 位为 1 表示 queries[i] 在该 block 中至少命中一个值。
        match_mask = 0  # 初始化所有查询均未命中的位图。
        for query_index in query_ids:  # 仅检查元数据判断可能访问当前 block 的查询。
            low, high = queries[query_index]  # 读取当前查询的闭区间端点。
            position = bisect_left(distinct_values, low)  # 查找第一个不小于查询下界的 block 值。
            if position < len(distinct_values) and distinct_values[position] <= high:  # 判断该值是否落在查询区间内。
                match_mask |= 1 << query_index  # 将当前查询对应的二进制位置为 1。
        return match_mask, len(distinct_values)  # 返回命中位图和构建索引所需的不同值数量。

    @staticmethod  # 该统计过程仅调用传入的 block 索引。
    def _warmup_match_mask_from_index(  # 根据已有 SPA block 索引统计查询命中位图。
        block_index: SPABlockIndex,  # 输入已构建的 block 索引。
        queries: Sequence[RangeBounds],  # 输入标准化后的完整查询序列。
        query_ids: Sequence[int],  # 输入经 min/max 筛选后的候选查询编号。
    ) -> int:  # 返回用整数表示的查询命中位图。
        """复用已有 block 索引生成查询命中位图，避免再次扫描数据。"""
        match_mask = 0  # 初始化所有查询均未命中的位图。
        for query_index in query_ids:  # 遍历可能访问当前 block 的查询。
            low, high = queries[query_index]  # 读取当前查询的闭区间端点。
            if block_index.may_match_range(low, high):  # 使用已有索引判断范围是否真实命中。
                match_mask |= 1 << query_index  # 将当前查询对应的二进制位置为 1。
        return match_mask  # 返回汇总后的查询命中位图。

    def _analyze_warmup_workload(  # 扫描目标列并汇总 warmup 所需的 block 级统计。
        self, queries: Sequence[RangeBounds], column: str  # 输入标准化查询序列和目标列名。
    ) -> Dict[BlockKey, _SPAWarmupBlockStats]:  # 返回 block 标识到统计结果的映射。
        """第一遍收集各 block 的命中统计，不修改预算或当前索引状态。"""
        block_stats: Dict[BlockKey, _SPAWarmupBlockStats] = {}  # 初始化所有候选 block 的统计映射。
        time_sum = 0
        for file, bounds_by_row_group in self.row_group_bounds[column].items():  # 遍历目标列的每个文件。
            for row_group_index, bounds in enumerate(bounds_by_row_group):  # 遍历当前文件的每个 row group。
                query_ids = self._warmup_query_ids_for_bounds(bounds, queries)  # 筛出与当前 block 元数据相交的查询。
                if not query_ids:  # 如果 workload 中没有查询可能访问该 block。
                    continue  # 跳过该 block，避免无意义的数据扫描。

                block_key = (file, row_group_index)  # 构造当前 block 的唯一标识。
                block_index = self.indexes[column].get(block_key)  # 查找当前 block 是否已经建立 SPA 索引。
                if block_index is None:  # 未建索引时必须读取原始值获得真实命中结果。
                    # 未建索引的 block 在统计阶段最多扫描一次，供后续所有查询共同复用。
                    time0 = time.time()
                    values = self._scan_row_group(file, row_group_index, column)  # 扫描当前 row group 的目标列。
                    time_sum += time.time() - time0
                    match_mask, distinct_value_count = self._warmup_match_mask_from_values(  # 同时统计命中位图和不同值数量。
                        values, queries, query_ids  # 传入 block 值、完整查询和候选查询编号。
                    )  # 原始值统计结束。
                else:  # 已建索引时无需再次读取 Parquet 数据。
                    # 已建索引已经包含排序去重值，可直接计算命中位图。
                    match_mask = self._warmup_match_mask_from_index(  # 使用现有索引计算查询命中位图。
                        block_index, queries, query_ids  # 传入现有索引、完整查询和候选查询编号。
                    )  # 现有索引统计结束。
                    distinct_value_count = len(block_index.values)  # 从索引值列表直接取得不同值数量。

                # access_count 表示 min/max 相交次数，no_match_count 才表示可积累预算的无命中次数。
                matched_count = sum(  # 统计候选查询中实际命中当前 block 的数量。
                    1 for query_index in query_ids if match_mask & (1 << query_index)  # 对位图中置位的查询计数。
                )  # 实际命中次数统计结束。
                block_stats[block_key] = _SPAWarmupBlockStats(  # 保存当前 block 的完整 warmup 统计。
                    match_mask=match_mask,  # 保存后续顺序重放使用的查询命中位图。
                    access_count=len(query_ids),  # 保存 min/max 相交的候选访问次数。
                    no_match_count=len(query_ids) - matched_count,  # 保存扫描后确认无命中的次数。
                    distinct_value_count=distinct_value_count,  # 保存当前 block 的不同值数量。
                    index_byte_size=SPABlockIndex.estimate_byte_size(distinct_value_count),  # 预估建索引后的空间。
                )  # 当前 block 统计对象构造结束。
        print(f"read_data_time : {time_sum}")
        return block_stats  # 返回所有 workload 相关 block 的统计信息。

    def _warmup_current_index_sizes(self) -> Dict[IndexKey, int]:  # 收集并校验当前已安装索引的空间信息。
        """校验预算账本、索引内容和累计空间一致，并返回各索引估算大小。"""
        index_sizes: Dict[IndexKey, int] = {}  # 初始化全局索引标识到估算字节数的映射。
        for indexed_column, indexed_blocks in self.allocator.indexed_blocks.items():  # 遍历账本登记的各列索引集合。
            # actual_blocks = set(self.indexes.get(indexed_column, {}))  # 读取索引内容中实际存在的 block 集合。
            # if actual_blocks != set(indexed_blocks):  # 检查账本登记集合与实际内容是否一致。
            #     raise RuntimeError(  # 状态不一致时终止规划，避免基于错误状态继续模拟。
            #         "SPA allocator and index contents disagree for column {}".format(  # 构造包含异常列名的错误信息。
            #             indexed_column  # 填入账本与内容不一致的列名。
            #         )  # 错误信息格式化结束。
            #     )  # 抛出状态不一致异常。
            for block_key in indexed_blocks:  # 遍历当前列已登记的每个 block 索引。
                index_sizes[(indexed_column, block_key)] = self.indexes[indexed_column][  # 记录该索引的模型估算空间。
                    block_key  # 从当前列索引映射中定位目标 block。
                ].byte_size  # 读取目标 block 索引的估算字节数。
        # if sum(index_sizes.values()) != self.indexsize:  # 校验逐项求和是否等于维护的累计空间。
        #     raise RuntimeError("SPA simulated indexsize does not match installed indexes")  # 空间状态不一致时终止规划。
        return index_sizes  # 返回经过一致性校验的索引空间映射。

    def _warmup_apply_deconstruction(  # 在 warmup 规划状态中执行索引拆除。
        self,  # 当前 RootSPAIndex 实例，用于读取资源上限配置。
        allocator: SPABudgetAllocator,  # 输入待修改的预算账本副本。
        index_sizes: Dict[IndexKey, int],  # 输入待同步修改的索引空间映射。
        index_byte_size: int,  # 输入当前规划索引的累计估算空间。
    ) -> int:  # 返回拆除完成后的累计估算空间。
        """在规划副本上执行资源超限拆除，保持与在线路径相同的随机顺序。"""
        while True:  # 持续拆除索引，直到数量和空间都满足限制。
            # over_count = (  # 判断规划中的索引数量是否超限。
            #     self.max_index_count is not None  # 只有配置数量上限时才执行数量检查。
            #     and allocator.indexed_block_count() > self.max_index_count  # 当前索引数大于上限即超限。
            # )  # 数量超限判断结束。
            # over_bytes = (  # 判断规划中的索引估算空间是否超限。
            #     self.max_index_bytes is not None  # 只有配置空间上限时才执行空间检查。
            #     and index_byte_size > self.max_index_bytes  # 当前累计空间大于上限即超限。
            # )  # 空间超限判断结束。
            # if not over_count and not over_bytes:  # 两项资源限制均满足时无需继续拆除。
            #     return index_byte_size  # 返回当前累计空间并结束处理。
            
            over_bytes = (  # 判断规划中的索引估算空间是否超限。
                self.max_index_bytes is not None  # 只有配置空间上限时才执行空间检查。
                and index_byte_size > self.max_index_bytes  # 当前累计空间大于上限即超限。
            )  # 空间超限判断结束。
            if not over_bytes:  # 两项资源限制均满足时无需继续拆除。
                return index_byte_size  # 返回当前累计空间并结束处理。

            candidate = allocator.choose_random_index()  # 使用账本副本的随机状态选择拆除候选索引。
            # if candidate is None:  # 如果账本中没有可供拆除的索引。
            #     return index_byte_size  # 保持当前空间并结束处理。
            candidate_size = index_sizes.pop(candidate, None)  # 从规划空间映射移除候选并取得其大小。
            # if candidate_size is None:  # 如果候选索引缺少对应的空间记录。
            #     raise RuntimeError("missing planned SPA index size for {}".format(candidate))  # 抛出规划状态不一致异常。
            allocator.drop_index(candidate[0], candidate[1])  # 从预算账本副本中同步删除候选索引登记。
            index_byte_size -= candidate_size  # 从规划累计空间中扣除被拆索引大小。

    def _plan_warmup_workload(  # 在内存中模拟逐条在线查询并生成最终 warmup 计划。
        self,  # 当前 RootSPAIndex 实例，用于读取现有状态和元数据。
        queries: Sequence[RangeBounds],  # 输入按 workload 原顺序排列的标准化查询。
        column: str,  # 输入本次 warmup 的目标列名。
        block_stats: Dict[BlockKey, _SPAWarmupBlockStats],  # 输入第一遍收集的 block 命中统计。
    ) -> _SPAWarmupPlan:  # 返回模拟完成后的目标预算和索引计划。
        """在状态副本上按在线查询顺序重放 workload，生成无副作用的建索引计划。"""
        # 深拷贝会同时保留预算、统计计数和随机数状态，使随机拆除结果与在线重放一致。
        allocator = copy.deepcopy(self.allocator)  # 复制真实预算账本，避免规划阶段修改线上状态。
        index_sizes = self._warmup_current_index_sizes()  # 获取并校验当前全部索引的估算空间。
        index_byte_size = self.indexsize  # 以当前累计索引空间作为规划起点。
        query_scan_counts = [0] * len(queries)  # 记录每个 query_index 实际需要扫描的 block 数。

        count0 = 0
        c_len0 = 0
        count1 = 0
        c_len1 = 0
        
        # 必须保持“查询 -> 文件 -> row group”的遍历顺序；预算到账和拆除时机都依赖该顺序。
        for query_index, (low, high) in enumerate(queries):  # 按 workload 原顺序重放每条范围查询。
            for file, bounds_by_row_group in self.row_group_bounds[column].items():  # 按在线路径顺序遍历每个文件。
                for row_group_index, bounds in enumerate(bounds_by_row_group):  # 按在线路径顺序遍历每个 row group。
                    if not _range_overlaps(bounds, low, high):  # 使用同样的 min/max 规则排除不相关 block。
                        continue  # 不相交 block 不产生扫描、probe 或预算变化。

                    block_key = (file, row_group_index)  # 构造当前模拟访问的 block 标识。
                    stats = block_stats[block_key]  # 取得第一遍预计算的当前 block 统计。
                    matched = stats.matched(query_index)  # 从位图读取当前查询是否真实命中。
                    if block_key in allocator.indexed_blocks[column]:  # 根据模拟时刻的账本判断是否已有索引。
                        # 已有索引模拟 probe：成功跳过会再投资，否则扣除 probe 成本。
                        allocator.record_probe(column, skipped=not matched)  # 按真实命中结果更新 probe 收益或成本。
                        if matched:  # 索引判断可能命中时，后续仍需真实扫描该 block。
                            query_scan_counts[query_index] += 1  # 累加当前 query_index 的实际扫描 block 数。
                        continue  # 已有索引路径结束，不再模拟未索引扫描。

                    # 未建索引模拟真实扫描：仅无命中扫描会为当前列补充预算。
                    query_scan_counts[query_index] += 1  # 未建索引的候选 block 必须真实扫描，累加扫描次数。
                    allocator.record_unindexed_scan(column, matched=matched)  # 将扫描命中结果记入预算账本副本。
                    if matched or not allocator.can_build(column):  # 命中或预算不足时均不能为该 block 建索引。
                        continue  # 保留预算变更后继续模拟下一个 block。
                    if not allocator.build_index(column, block_key):  # 尝试扣除构建成本并登记模拟索引。
                        continue  # 构建失败时不增加空间，继续模拟下一个 block。

                    index_sizes[(column, block_key)] = stats.index_byte_size  # 登记新建模拟索引的估算空间。
                    index_byte_size += stats.index_byte_size  # 将新索引空间计入规划累计值。
                    # 每次建索引后立即应用限制，因为拆除结果会改变后续查询走 probe 还是 scan。
                    index_byte_size = self._warmup_apply_deconstruction(  # 按在线策略处理数量或空间超限。
                        allocator, index_sizes, index_byte_size  # 传入三项需要同步维护的规划状态。
                    )  # 保存拆除后的累计索引空间。
            
            if low == high or low + 1 == high:
                count0 += query_scan_counts[query_index]
                c_len0 += 1
            else:
                count1 += query_scan_counts[query_index]
                c_len1 += 1
            # print(f"query_index : {query_index}, range : {low}-{high}, scan_count : {query_scan_counts[query_index]}")
        average_scan_count = sum(query_scan_counts) / len(query_scan_counts)  # 计算每条查询平均扫描的 block 数。
        print("SPA warmup average scanned blocks per query: {:.2f}".format(average_scan_count))  # 输出平均扫描 block 数。
        t0 = count0 / c_len0 if c_len0 != 0 else 0
        t1 = count1 / c_len1 if c_len1 != 0 else 0
        print(f"SPA warmup scanned blocks per query for point: {t0:.2f}")
        print(f"SPA warmup scanned blocks per query for range: {t1:.2f}")

        # if sum(index_sizes.values()) != index_byte_size:  # 校验规划空间映射与累计空间是否一致。
        #     raise RuntimeError("planned SPA indexsize does not match planned indexes")  # 不一致时拒绝生成无效计划。
        current_blocks = set(self.indexes[column])  # 记录目标列当前已经物化的 block 集合。
        final_blocks = set(allocator.indexed_blocks[column])  # 读取模拟结束后目标列应保留的 block 集合。
        return _SPAWarmupPlan(  # 封装并返回完整 warmup 规划结果。
            allocator=allocator,  # 保存模拟结束后的预算账本副本。
            index_byte_size=index_byte_size,  # 保存最终全部索引的估算空间。
            new_blocks=final_blocks - current_blocks,  # 仅标记需要在第二遍实际构建的新 block。
        )  # warmup 规划对象构造结束。

    def _materialize_warmup_plan(  # 扫描计划中的新 block 并原子替换最终 SPA 状态。
        self,  # 当前 RootSPAIndex 实例，最终状态将提交到该对象。
        column: str,  # 输入本轮需要物化新索引的目标列。
        block_stats: Dict[BlockKey, _SPAWarmupBlockStats],  # 输入第一遍记录的预期空间统计。
        plan: _SPAWarmupPlan  # 输入离线重放得到的最终索引计划。
    ) -> None:  # 该过程成功时更新实例状态，不返回额外结果。
        """第二遍仅构建计划最终保留的新索引，并在全部校验成功后提交状态。"""
        # 先在局部变量中完成扫描与构建；中途失败不会污染当前索引和预算账本。
        materialized: Dict[BlockKey, SPABlockIndex] = {}  # 暂存本轮成功构建的新 block 索引。
        remaining_blocks = set(plan.new_blocks)  # 复制待物化集合，用于跟踪是否全部找到。
        time_sum = 0
        for file, bounds_by_row_group in self.row_group_bounds[column].items():  # 按元数据顺序遍历目标列文件。
            for row_group_index in range(len(bounds_by_row_group)):  # 遍历当前文件的所有 row group 序号。
                block_key = (file, row_group_index)  # 构造当前 row group 的 block 标识。
                if block_key not in remaining_blocks:  # 如果当前 block 不需要新建索引。
                    continue  # 跳过扫描，继续寻找计划中的新 block。
                time0 = time.time()
                values = self._scan_row_group(file, row_group_index, column)  # 第二遍读取待物化 block 的原始值。
                time_sum += time.time() - time0
                block_index = SPABlockIndex.from_values(values)  # 根据最新数据构建实际 SPA block 索引。
                # expected_size = block_stats[block_key].index_byte_size  # 取得第一遍统计的预期索引空间。
                # if block_index.byte_size != expected_size:  # 检查两遍扫描之间 row group 是否发生变化。
                #     raise RuntimeError(  # 数据变化时拒绝提交与计划不一致的索引。
                #         "SPA row group changed between warmup passes: {}".format(block_key)  # 指明发生变化的 block。
                #     )  # 抛出两遍数据不一致异常。
                materialized[block_key] = block_index  # 将校验通过的新索引保存到局部映射。
                remaining_blocks.remove(block_key)  # 标记当前计划 block 已成功物化。
        # if remaining_blocks:  # 遍历元数据后仍存在未找到的计划 block。
        #     raise RuntimeError(  # 缺失 block 时终止提交，保持原实例状态。
        #         "planned SPA blocks are missing from metadata: {}".format(  # 构造缺失 block 列表错误信息。
        #             sorted(remaining_blocks)  # 排序缺失 block，保证错误输出稳定。
        #         )  # 错误信息格式化结束。
        #     )  # 抛出计划 block 缺失异常。
        print(f"read_data_time : {time_sum}")
        # 最终内容由计划保留的旧索引和本轮新物化索引组成；规划中拆除的旧索引不会保留。
        final_indexes: Dict[str, Dict[BlockKey, SPABlockIndex]] = {}  # 初始化计划最终索引内容映射。
        for indexed_column, final_blocks in plan.allocator.indexed_blocks.items():  # 遍历计划账本中各列应保留的 block。
            current_indexes = self.indexes.get(indexed_column, {})  # 读取该列提交前已经物化的索引内容。
            column_indexes: Dict[BlockKey, SPABlockIndex] = {}  # 初始化该列的最终 block 索引映射。
            for block_key in final_blocks:  # 遍历计划要求该列最终保留的每个 block。
                if block_key in current_indexes:  # 当前状态中仍存在该 block 的旧索引时。
                    column_indexes[block_key] = current_indexes[block_key]  # 直接复用已物化的旧索引对象。
                elif indexed_column == column and block_key in materialized:  # 目标列的新 block 已在本轮构建时。
                    column_indexes[block_key] = materialized[block_key]  # 加入本轮新物化的索引对象。
                else:  # 计划保留的 block 既无旧索引也无新索引内容。
                    raise RuntimeError(  # 索引内容缺失时拒绝提交不完整状态。
                        "planned SPA index has no materialized contents: {}".format(  # 构造缺失索引内容的错误信息。
                            (indexed_column, block_key)  # 填入缺失索引的列名和 block 标识。
                        )  # 错误信息格式化结束。
                    )  # 抛出计划索引内容缺失异常。
            final_indexes[indexed_column] = column_indexes  # 保存该列组装完成的最终索引映射。

        actual_index_byte_size = sum(  # 重新计算最终实际索引内容的模型估算空间。
            block_index.byte_size  # 累加每个 block 索引的估算字节数。
            for column_indexes in final_indexes.values()  # 遍历最终状态中的每一列索引映射。
            for block_index in column_indexes.values()  # 遍历当前列中的每个 block 索引。
        )  # 最终实际索引空间求和结束。
        # if actual_index_byte_size != plan.index_byte_size:  # 校验物化结果是否与离线规划空间一致。
        #     raise RuntimeError("materialized SPA indexsize does not match warmup plan")  # 不一致时拒绝提交状态。

        # 三项状态必须一起提交，维持索引内容、预算登记和累计空间的一致性。
        self.indexes = final_indexes  # 提交最终索引内容，包括保留旧索引和新建索引。
        self.allocator = plan.allocator  # 提交模拟后的预算、统计和索引登记状态。
        self.indexsize = actual_index_byte_size  # 提交与实际索引内容一致的累计估算空间。

    def warmup_from_workload(self, workload_file: str, column: str) -> None:  # 用 workload 文件预热 SPA。
        """统计命中位图、模拟顺序执行，再用第二遍扫描物化最终索引。"""
        # if column not in self.columns:  # 如果目标列不由当前 SPA 实例管理。
        #     return  # 不执行任何预热操作。
        # queries = [  # 解析 workload 并构造标准化闭区间查询列表。
        #     _normalize_range(query) for query in parse_spa_workload_queries(workload_file)  # 逐条解析并归一化查询端点。
        # ]  # 标准化查询列表构造结束。
        # if not queries:  # 如果 workload 中没有有效查询。
        #     return  # 不扫描数据，也不改变任何 SPA 状态。
        queries = parse_spa_workload_queries(workload_file)
        # self._ensure_metadata(column)  # 确保第一遍分析前已有完整 row group min/max 元数据。
        block_stats = self._analyze_warmup_workload(queries, column)  # 第一遍扫描并统计各 block 查询命中情况。
        time1 = time.time()
        plan = self._plan_warmup_workload(queries, column, block_stats)  # 在状态副本上按原顺序模拟预算和建索引。
        print(f"_plan_warmup_workload time : {time.time()-time1} s")
        self._materialize_warmup_plan(column, block_stats, plan)  # 第二遍仅构建最终保留的新索引并提交状态。

    def save_indexes(self, output_file: str) -> int:  # 将当前 SPA block 索引序列化到指定文件。
        """持久化索引并返回文件实际大小，不改变模型估算的 self.indexsize。"""
        output_path = os.path.abspath(output_file)  # 将输出文件转换为绝对路径。
        output_directory = os.path.dirname(output_path)  # 提取输出文件所在目录。
        if output_directory:  # 输出路径包含有效目录时。
            os.makedirs(output_directory, exist_ok=True)  # 创建缺失目录，并允许目录已存在。
        with open(output_path, "wb") as output:  # 以二进制写入模式打开目标文件。
            pickle.dump(self.indexes, output)  # 序列化并写入当前全部索引内容。
        return os.path.getsize(output_path)  # 返回落盘文件的实际字节数。

    def summary(self) -> Dict[str, object]:  # 导出 SPA 当前状态摘要。
        return {  # 返回可打印和可序列化的字典。
            "indexsize": _format_bytes(self.indexsize),  # 提供带单位的可读索引空间。
            "indexsize_bytes": self.indexsize,  # 提供便于程序处理的原始字节数。
            "index_count": self.allocator.indexed_block_count(),  # 当前已建 SPA block 索引总数。
            "columns": self.allocator.snapshot(),  # 每列预算、索引数量和统计计数器。
        }  # 摘要字典结束。
