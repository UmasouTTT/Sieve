"""Qd-tree Sieve 适配器的测试。

workload 解析测试不依赖重型运行时库，会始终执行。合成 Parquet 测试需要
pyarrow 和 rtree；如果当前 Python 环境缺少其中任意一个依赖，就会自动跳过。
这与实验环境一致：这些包是运行时依赖，不随项目源码 vendor 进来。
"""

import os  # 导入路径工具，用于创建临时数据目录和拼接文件路径。
import sys  # 导入 sys，用于把项目根目录加入模块搜索路径。
import tempfile  # 导入临时目录工具，避免测试污染真实工作区。
import unittest  # 导入 Python 标准单元测试框架。

try:  # 尝试导入真实索引构建测试所需的运行时依赖。
    import pyarrow as pa  # 导入 PyArrow 表构造模块，用于生成合成 Parquet 数据。
    import pyarrow.parquet as pq  # 导入 Parquet 写入模块，用于落盘测试数据。
    import rtree  # noqa: F401  # 导入 rtree，确保 Qd-tree 构建路径依赖可用。
except ModuleNotFoundError as exc:  # 如果当前环境缺少上述任一依赖。
    pa = None  # 将 PyArrow 表模块置空，供 skip 条件识别。
    pq = None  # 将 Parquet 模块置空，供 skip 条件识别。
    MISSING_DEPENDENCY = exc.name  # 记录缺失依赖名称，写入跳过原因。
else:  # 如果所有运行时依赖都成功导入。
    MISSING_DEPENDENCY = None  # 标记没有缺失依赖，合成 Parquet 测试可以执行。

sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..")))  # 把 Sieve_Space_Allocation 加入模块搜索路径。

from index.qdTreeIndex import RootQdTreeIndex, parse_workload_queries  # 导入被测试的 Qd-tree 适配器和 workload 解析函数。


class QdTreeIndexTest(unittest.TestCase):  # 定义 Qd-tree 适配器测试用例。
    def test_parse_workload_queries(self):  # 测试 workload 解析函数。
        """分段标记应被忽略，range 和 point 行应被解析成闭区间。"""
        with tempfile.TemporaryDirectory() as tmpdir:  # 创建临时目录存放 workload 文件。
            workload_path = os.path.join(tmpdir, "test.workload")  # 拼出临时 workload 文件路径。
            with open(workload_path, "w", encoding="UTF-8") as workload:  # 以 UTF-8 写入测试 workload。
                workload.write("selectivity 1e-05 start\n")  # 写入应被忽略的 selectivity 分段标记。
                workload.write("range:2,5\n")  # 写入一个范围查询。
                workload.write("point:-3\n")  # 写入一个点查询。

            self.assertEqual(parse_workload_queries(workload_path), [[2, 5], [-3, -3]])  # 校验解析出的闭区间列表。

    def test_range_search_returns_whole_leaf_records_not_exact_hits(self):  # 测试查询返回叶子内全部记录而非精确命中记录。
        """命中叶子后应返回整片叶子的记录，而不是只返回谓词精确命中的记录。"""
        index = RootQdTreeIndex("unused", ["col"], "unused", min_block_size=2)  # 构造不依赖真实文件的 Qd-tree 适配器实例。
        index.indexs["col"] = [  # 手工填入两片叶子，模拟构建后的索引结构。
            (0.0, 10.0, [(0.0,), (5.0,), (5.0,)]),  # 第一片叶子覆盖 [0,10)，包含三条重分区后的数据记录。
            (10.0, 20.0, [(10.0,)]),  # 第二片叶子覆盖 [10,20)，用于确认查询不会误扫相邻叶子。
        ]  # 叶子列表结束。
        index.leaf_highs["col"] = [10.0, 20.0]  # 同步填入叶子右边界列表，供 range_search 二分定位。

        self.assertEqual(index.range_search([5, 5], "col"), [(0.0,), (5.0,), (5.0,)])  # 点查询命中第一片叶子时应返回整片叶子的全部记录并保留重复值。

    def test_range_search_uses_configurable_interval_extension(self):  # 测试闭区间转半开区间的右端点扩展量可配置。
        """interval_extension 应控制闭区间右端点转半开区间时追加的数值。"""
        index = RootQdTreeIndex("unused", ["col"], "unused", min_block_size=2, interval_extension=0.5)  # 构造右端点扩展量为 0.5 的适配器。
        index.indexs["col"] = [  # 手工构造两片相邻叶子，第二片从 5.6 开始。
            (0.0, 5.4, [(1.0,)]),  # 第一片叶子与 [5,5.5) 相交。
            (5.6, 10.0, [(6.0,)]),  # 第二片叶子不与 [5,5.5) 相交。
        ]  # 手工叶子列表结束。
        index.leaf_highs["col"] = [5.4, 10.0]  # 同步填入叶子右边界列表。

        self.assertEqual(index.range_search([5, 5], "col"), [(1.0,)])  # 点查询 [5,5] 应按 [5,5.5) 判断相交。

    def test_interval_extension_must_be_positive(self):  # 测试半开区间右端点扩展量必须为正。
        """非正 interval_extension 会破坏半开区间语义，应直接报错。"""
        with self.assertRaises(ValueError):  # 期望构造函数拒绝非法扩展量。
            RootQdTreeIndex("unused", ["col"], "unused", interval_extension=0)  # 传入 0 作为右端点扩展量。

    @unittest.skipIf(MISSING_DEPENDENCY is not None, "missing dependency: {}".format(MISSING_DEPENDENCY))  # 缺少 PyArrow 或 rtree 时跳过真实构建测试。
    def test_qdtree_range_search_returns_partition_records(self):  # 测试真实构建后的 Qd-tree 查询返回叶子中的具体数据记录。
        """Qd-tree 查询应返回相交叶子节点中重分区后的全部具体数据记录。"""
        with tempfile.TemporaryDirectory() as tmpdir:  # 创建临时目录存放合成 Parquet 和 workload。
            data_dir = os.path.join(tmpdir, "data")  # 拼出临时数据目录路径。
            os.makedirs(data_dir)  # 创建临时数据目录。
            values = [0, 1, 2, 3, 4, 5, 5, 8, 9, 10, 11, 12]  # 准备一列包含重复值的测试数据。
            table = pa.table({"col": pa.array(values, pa.int64())})  # 构造 PyArrow 表，列名与索引列一致。
            parquet_path = os.path.join(data_dir, "data.parquet")  # 拼出临时 Parquet 文件路径。
            pq.write_table(table, parquet_path, row_group_size=4)  # 写入 Parquet 文件，并显式设置 row group 大小。

            workload_path = os.path.join(tmpdir, "test.workload")  # 拼出临时 workload 文件路径。
            with open(workload_path, "w", encoding="UTF-8") as workload:  # 打开 workload 文件准备写入。
                workload.write("selectivity 1e-05 start\n")  # 写入分段标记，测试解析时会跳过。
                workload.write("range:0,0\n")  # 写入覆盖最小值附近的范围查询。
                workload.write("range:5,5\n")  # 写入命中重复值的点式范围查询。
                workload.write("range:3,9\n")  # 写入跨多个值域的范围查询。
                workload.write("point:12\n")  # 写入点查询，覆盖最大值边界。

            index = RootQdTreeIndex(data_dir + os.sep, ["col"], workload_path, min_block_size=2)  # 用合成数据和 workload 创建 Qd-tree 适配器。
            index.generateIndexes()  # 构建携带具体数据记录的 Qd-tree 叶子。

            for query in ([0, 0], [5, 5], [3, 9], [12, 12]):  # 遍历多种查询形态。
                expected = self._leaf_records_for_query(index, "col", query)  # 直接按叶子相交关系计算期望访问记录集合。
                actual = index.range_search(query, "col")  # 调用正式 range_search 获取实际访问记录列表。
                self.assertEqual(expected, actual, (query, expected, actual))  # 校验正式结果与叶子相交语义一致。
                self.assertTrue(all(isinstance(record, tuple) for record in actual), actual)  # 校验结果是具体数据记录 tuple，而不是 Parquet row id。

    @staticmethod  # 声明辅助方法不依赖测试实例状态。
    def _leaf_records_for_query(index, column, data_range):  # 按叶子相交关系计算期望访问记录集合。
        """直接按 Qd-tree 叶子相交关系计算应访问的全部记录。"""
        result = []  # 初始化期望访问记录列表。
        query_low = float(min(data_range[0], data_range[1]))  # 归一化查询左端点。
        query_high = float(max(data_range[0], data_range[1])) + index.interval_extension  # 将闭区间右端点按配置转换成半开区间右端点。
        for leaf_low, leaf_high, rows in index.indexs[column]:  # 顺序遍历当前列的所有 Qd-tree 叶子。
            if leaf_low >= query_high:  # 如果叶子已经完全位于查询右侧。
                break  # 后续叶子也不会相交，可以提前结束。
            if leaf_high > query_low:  # 如果叶子与查询区间存在交集。
                result.extend(rows)  # 把整片相交叶子的所有记录加入期望结果。
        return result  # 返回按叶子访问语义得到的期望记录列表。


if __name__ == "__main__":  # 允许直接运行本文件执行单测。
    unittest.main()  # 启动 unittest 默认测试入口。
