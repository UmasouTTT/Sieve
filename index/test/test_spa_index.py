import os  # 导入路径工具，用于拼接测试目录和修改模块搜索路径。
import sys  # 导入 sys，用于把项目根目录加入模块搜索路径。
import tempfile  # 导入临时目录工具，用于生成临时 workload 文件。
import unittest  # 导入 Python 标准单元测试框架。

sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..")))  # 将 Sieve_Space_Allocation 根目录加入搜索路径。

from index.spaIndex import RootSPAIndex, SPABlockIndex, parse_spa_workload_queries  # 导入 SPA 索引、block 索引和 workload 解析函数。
from index.spaceAllocator.spa_budget import SPABudgetAllocator, SPACostModel  # 导入 SPA 预算分配器和成本模型。
from index.spaceAllocator.spa_cost_calibration import calibrate_spa_costs  # 导入 SPA 成本自动标定函数。


class FakeSPAIndex(RootSPAIndex):  # 定义一个不依赖 PyArrow 的 SPA 假索引，用于轻量测试。
    def __init__(self, **kwargs):  # 初始化假索引并接受 RootSPAIndex 的可选参数。
        super(FakeSPAIndex, self).__init__("unused", ["col"], **kwargs)  # 调用真实 SPA 初始化逻辑，但目录用占位值。
        self.files = ["file"]  # 手工设置一个虚拟文件名。
        self.row_group_bounds = {  # 手工构造 row group min/max 元数据。
            "col": {  # 目标列名为 col。
                "file": [  # 虚拟文件 file 包含三个 row group。
                    (0.0, 9.0),  # 第 0 个 row group 的 min/max。
                    (10.0, 19.0),  # 第 1 个 row group 的 min/max。
                    (20.0, 29.0),  # 第 2 个 row group 的 min/max。
                ]
            }
        }
        self.rows = {  # 手工构造每个虚拟 row group 的实际列值。
            ("file", 0): [0, 1, 2],  # 第 0 个 row group 的值。
            ("file", 1): [10, 11, 12],  # 第 1 个 row group 的值。
            ("file", 2): [20, 21, 22],  # 第 2 个 row group 的值。
        }

    def _scan_row_group(self, file, row_group_index, column):  # 覆盖真实 Parquet 扫描函数。
        return self.rows[(file, row_group_index)]  # 直接返回手工构造的 row group 值。


class SPABudgetAllocatorTest(unittest.TestCase):  # 测试 SPA 预算分配器。
    def test_budget_feedback_loop_matches_spa_model(self):  # 验证 fd、fr、tprobe 的预算闭环。
        allocator = SPABudgetAllocator(  # 创建预算分配器。
            ["col"],  # 初始化一个测试列。
            SPACostModel(  # 使用一组便于手算的成本参数。
                deposit_factor=0.25,  # fd=0.25。
                reinvest_factor=0.5,  # fr=0.5。
                scan_cost=4.0,  # tscan=4。
                build_cost=1.0,  # tbuild=1。
                probe_cost=0.1,  # tprobe=0.1。
            ),
        )
        allocator.record_unindexed_scan("col", matched=True)  # 有命中的无索引扫描，不应充值预算。
        self.assertEqual(allocator.budgets["col"], 0.0)  # 预算仍为 0。
        allocator.record_unindexed_scan("col", matched=False)  # 无命中的无索引扫描，应充值 fd * tscan。
        self.assertEqual(allocator.budgets["col"], 1.0)  # 0.25 * 4 = 1。
        self.assertTrue(allocator.build_index("col", ("file", 0)))  # 预算足够支付 tbuild，应允许构建索引。
        self.assertEqual(allocator.budgets["col"], 0.0)  # 构建后扣除 1，预算回到 0。
        allocator.record_probe("col", skipped=True)  # 有索引且成功跳过 block，应再投资收益。
        self.assertAlmostEqual(allocator.budgets["col"], 1.95)  # fr * (tscan - tprobe) = 0.5 * 3.9 = 1.95。
        allocator.record_probe("col", skipped=False)  # 有索引但没跳过 block，应扣除 probe 成本。
        self.assertAlmostEqual(allocator.budgets["col"], 1.85)  # 1.95 - 0.1 = 1.85。


class SPABlockIndexTest(unittest.TestCase):  # 测试单个 row group 的 SPA block 索引。
    def test_sorted_values_support_point_and_range_probes(self):  # 验证排序去重值支持点查和范围查。
        index = SPABlockIndex.from_values([5, 1, 5, 9, None])  # 从包含重复值和空值的输入构建索引。
        self.assertEqual(index.values, [1.0, 5.0, 9.0])  # 应过滤 None、去重并排序。
        self.assertTrue(index.may_match_point(5))  # 点查询 5 应命中。
        self.assertTrue(index.may_match_range(4, 6))  # 范围 [4,6] 应命中 5。
        self.assertFalse(index.may_match_range(6, 8))  # 范围 [6,8] 不应命中任何值。


class SPACostCalibrationTest(unittest.TestCase):  # 测试 SPA 自动成本标定逻辑。
    def test_calibrate_costs_reads_sampled_row_groups(self):  # 验证标定会基于真实 sampled block 生成正成本。
        index = FakeSPAIndex()  # 创建一个假的 SPA 索引。
        costs = calibrate_spa_costs(  # 对 fake row group 执行自动标定。
            index,  # 传入 fake 索引对象。
            "col",  # 标定测试列。
            random_seed=0,  # 固定随机种子，保证测试可复现。
            min_sample_blocks=1,  # 允许最少采样 1 个 block。
            max_sample_blocks=3,  # 允许最多采样 3 个 block。
            build_repeat_count=2,  # 降低单测里的 build 重复次数，缩短执行时间。
            probe_repeat_count=8,  # 降低单测里的 probe 重复次数，缩短执行时间。
        )
        self.assertGreaterEqual(costs.sampled_blocks, 1)  # 应至少采样到 1 个 block。
        self.assertLessEqual(costs.sampled_blocks, 3)  # 采样 block 数不应超过上界。
        self.assertGreater(costs.scan_cost, 0.0)  # 测得的 tscan 应为正数。
        self.assertGreater(costs.build_cost, 0.0)  # 测得的 tbuild 应为正数。
        self.assertGreater(costs.probe_cost, 0.0)  # 测得的 tprobe 应为正数。
        self.assertFalse(costs.used_fallback)  # 这组 fake 数据足够完成真实采样，不应退回兜底值。

    def test_calibrate_costs_fall_back_when_no_blocks_exist(self):  # 验证没有可采样 block 时会退回兜底成本。
        index = FakeSPAIndex()  # 创建一个假的 SPA 索引。
        index.row_group_bounds["col"] = {"file": []}  # 手工保留文件键但清空 row group 列表，模拟无可采样 block 的情况。
        costs = calibrate_spa_costs(  # 对空 block 集合执行自动标定。
            index,  # 传入 fake 索引对象。
            "col",  # 标定测试列。
            fallback_scan_cost=1.5,  # 提供 tscan 兜底值。
            fallback_build_cost=2.5,  # 提供 tbuild 兜底值。
            fallback_probe_cost=0.25,  # 提供 tprobe 兜底值。
        )
        self.assertTrue(costs.used_fallback)  # 没有 block 时应标记使用了兜底值。
        self.assertEqual(costs.sampled_blocks, 0)  # 没有 block 时采样数应为 0。
        self.assertEqual(costs.scan_cost, 1.5)  # tscan 应退回到兜底值。
        self.assertEqual(costs.build_cost, 2.5)  # tbuild 应退回到兜底值。
        self.assertEqual(costs.probe_cost, 0.25)  # tprobe 应退回到兜底值。


class RootSPAIndexTest(unittest.TestCase):  # 测试 SPA 根索引的自适应行为。
    def test_range_search_builds_index_after_no_match_scan(self):  # 验证无命中扫描后会按预算构建索引。
        index = FakeSPAIndex(  # 创建假索引。
            deposit_factor=1.0,  # fd=1，便于一次无命中扫描就攒够预算。
            reinvest_factor=0.5,  # fr=0.5。
            scan_cost=1.0,  # tscan=1。
            build_cost=1.0,  # tbuild=1。
            probe_cost=0.1,  # tprobe=0.1。
        )
        self.assertEqual(index.range_search([5, 5], "col"), set())  # 查询 5 与 min/max 相交但实际无命中，应返回空。
        self.assertIn(("file", 0), index.indexes["col"])  # 无命中且预算足够，应为 row group 0 建索引。
        self.assertEqual(index.allocator.stats["col"].no_match_scans, 1)  # 记录一次无命中扫描。
        self.assertEqual(index.range_search([5, 5], "col"), set())  # 再次查询 5 时应通过已有索引跳过。
        self.assertEqual(index.allocator.stats["col"].helpful_index_probes, 1)  # 记录一次有用索引 probe。
        self.assertEqual(index.range_search([1, 1], "col"), {"file-0"})  # 查询 1 时已有索引判断可能命中，应返回 row group 0。
        self.assertEqual(index.allocator.stats["col"].unhelpful_index_probes, 1)  # 记录一次无用 probe 惩罚。

    def test_minmax_skip_does_not_scan_or_build(self):  # 验证 Parquet min/max 能跳过时不会触发扫描和建索引。
        index = FakeSPAIndex(deposit_factor=1.0, build_cost=1.0)  # 创建假索引。
        self.assertEqual(index.range_search([100, 100], "col"), set())  # 查询 100 与所有 min/max 不相交，应直接跳过。
        self.assertEqual(index.allocator.stats["col"].scanned_blocks, 0)  # 不应扫描任何 block。
        self.assertEqual(index.allocator.indexed_block_count("col"), 0)  # 不应构建任何 SPA 索引。

    def test_random_deconstruction_honors_index_count_limit(self):  # 验证索引数量上限会触发随机拆除。
        index = FakeSPAIndex(  # 创建假索引。
            deposit_factor=1.0,  # fd=1。
            scan_cost=1.0,  # tscan=1。
            build_cost=0.0,  # tbuild=0，便于每次无命中都能建索引。
            max_index_count=1,  # 最多保留一个索引。
            random_seed=1,  # 固定随机种子，保证测试可复现。
        )
        index.range_search([5, 5], "col")  # 触发第 0 个 row group 的无命中建索引。
        index.range_search([15, 15], "col")  # 触发第 1 个 row group 的无命中建索引并可能拆除。
        index.range_search([25, 25], "col")  # 触发第 2 个 row group 的无命中建索引并可能拆除。
        self.assertLessEqual(index.allocator.indexed_block_count("col"), 1)  # 预算账本中的索引数量不应超过上限。
        self.assertLessEqual(len(index.indexes["col"]), 1)  # 实际索引内容中的数量也不应超过上限。


class SPAWorkloadParserTest(unittest.TestCase):  # 测试 SPA workload 解析函数。
    def test_parse_workload_queries(self):  # 验证 range、point 和旧日志格式都能解析。
        with tempfile.TemporaryDirectory() as tmpdir:  # 创建临时目录，测试结束后自动清理。
            workload_path = os.path.join(tmpdir, "test.workload")  # 构造临时 workload 文件路径。
            with open(workload_path, "w", encoding="UTF-8") as workload:  # 打开临时 workload 文件准备写入。
                workload.write("selectivity 1e-05 start\n")  # 写入应被跳过的 selectivity 分段标记。
                workload.write("range:8,2\n")  # 写入端点逆序的范围查询。
                workload.write("point:3\n")  # 写入点查询。
                workload.write("for search -5-7\n")  # 写入旧日志格式查询。
            self.assertEqual(  # 校验解析结果。
                parse_spa_workload_queries(workload_path), [[2, 8], [3, 3], [-5, 7]]  # 期望所有查询都归一化为闭区间。
            )


if __name__ == "__main__":  # 允许直接运行本文执行单测。
    unittest.main()  # 启动 unittest 默认入口。
