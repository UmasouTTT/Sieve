"""SPA-only workload-aware compare helpers.

三个数据集的 SPA compare 脚本共享这里的通用逻辑。
"""

import os  # 导入 os，用于解析项目根目录和 workload 相对路径。
import sys  # 导入 sys，用于把项目根目录加入模块搜索路径。
import time  # 导入 time，用于统计初始化、warmup 和查询耗时。
from contextlib import redirect_stderr, redirect_stdout
from multiprocessing import Process

PROJECT_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "../../.."))  # 定位 Sieve_Space_Allocation 项目根目录。
SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))  # 保存当前 index_compare 脚本目录。
if PROJECT_ROOT not in sys.path:  # 避免重复插入项目根目录。
    sys.path.insert(0, PROJECT_ROOT)  # 将项目根目录放到 sys.path 最前。

from index.spaIndex import RootSPAIndex  # 导入 SPA 的项目 Index 适配器。
from index.spaceAllocator.spa_cost_calibration import SPACalibratedCosts, calibrate_spa_costs  # 导入 SPA 成本自动标定逻辑。

SPA_COST_CACHE = {}  # 缓存同一数据集和列的标定结果，避免每个 workload 都重复采样。
CALIBRATION_RANDOM_SEED = 0  # 固定标定随机种子，保证实验可复现。
CALIBRATION_MIN_BLOCKS = 4  # 标定时至少随机采样 4 个 row group。
CALIBRATION_MAX_BLOCKS = 16  # 标定时至多随机采样 16 个 row group。


def resolve_prelog_path(prelog):  # 把 workload 路径解析成绝对路径。
    """把相对 workload 路径解析到当前 index_compare 脚本目录下。"""
    if os.path.isabs(prelog):  # 如果调用方已经传入绝对路径。
        return prelog  # 直接返回原路径。
    return os.path.abspath(os.path.join(SCRIPT_DIR, prelog))  # 相对路径按 index_compare 目录解析。


def workload_name(prelog):
    return os.path.splitext(os.path.basename(prelog))[0]


def resolve_run_dir(dataset_name, train_prelog, run_root=None):
    base_dir = run_root if run_root is not None else os.path.join(SCRIPT_DIR, "spa_parallel_outputs")
    return os.path.join(base_dir, dataset_name, workload_name(train_prelog))


def optional_limit(value):  # 将命令行资源限制值转换为 None 或非负整数。
    """负数表示不限制。"""
    return None if value is None or int(value) < 0 else int(value)  # 负数转 None，非负数转 int。


def config_value(config, key, default):
    return config[key] if key in config else default


def parse_search_range(line):  # 从 workload 单行解析闭区间查询。
    """解析 range/point workload 行。"""
    stripped = line.strip()  # 去掉首尾空白。
    if stripped.startswith("range"):  # 当前行是范围查询。
        values = stripped.split(":", 1)[1].split(",")  # 取冒号后的两个端点。
        return [int(float(values[0])), int(float(values[1]))]  # 兼容整数和浮点字符串端点。
    if stripped.startswith("point"):  # 当前行是点查询。
        value = int(float(stripped.split(":", 1)[1].split(",")[0]))  # 解析点值。
        return [value, value]  # 点查询转成闭区间。
    return None  # 非查询行返回 None。


def selectivity_label(line):  # 从 selectivity 分段行提取标签。
    """提取 selectivity 分段标签。"""
    parts = line.strip().split()  # 按空白切分分段行。
    if len(parts) >= 3:  # 标准格式通常包含 selectivity、数值、start 三段。
        return parts[-2]  # 倒数第二段就是 selectivity 数值或 point。
    if parts:  # 如果不是标准格式但有 token。
        return parts[-1]  # 使用最后一段作为标签。
    return "unknown"  # 异常空行统一标记为 unknown。


def print_segment(datasetdir, column, label, query_count, block_count, search_time, total_blocks):  # 输出单个 selectivity 分段指标。
    """输出某个 selectivity 分段中 SPA 的平均访问 row group 和查询时间。"""
    if query_count == 0:  # 如果当前分段没有查询。
        return  # 不输出，避免除零。
    query_label = f"{label} rangesearch" if label else "all queries"  # 组织显示标签。
    avg_blocks = block_count / query_count
    avg_blocks_ratio = avg_blocks / total_blocks if total_blocks else 0
    print(  # 输出该分段平均指标。
        f"for dataset {datasetdir}, column {column}, {query_label}, spa avg blks is {avg_blocks}, avg blks ratio is {avg_blocks_ratio}, search time is {search_time / query_count}"
    )


def _print_query_type_result(datasetdir, column, query_type, query_count, block_count, search_time, total_blocks):
    if query_count == 0:
        return
    avg_blocks = block_count / query_count
    avg_time = search_time / query_count
    avg_blocks_ratio = avg_blocks / total_blocks if total_blocks else 0
    print(
        f"for dataset {datasetdir}, column {column}, predict cluster mix {query_type} spa avg blks is {avg_blocks}, total blks is {total_blocks}, avg blks ratio is {avg_blocks_ratio}, search time is {avg_time}"
    )


def _cluster_mix_query_type(query_index, queries_in_each_cluster, selectivity_count=4):
    if queries_in_each_cluster <= 0:
        return "range"
    queries_per_cluster = queries_in_each_cluster * selectivity_count
    position_in_cluster = query_index % queries_per_cluster
    if position_in_cluster >= queries_per_cluster - queries_in_each_cluster:
        return "point"
    return "range"


def _ss_mix_query_type(searchrange):
    return "point" if searchrange[0] == searchrange[1] or searchrange[1] == searchrange[0] + 1 else "range"


def _is_ss_mix_workload(prelog):
    basename = os.path.basename(prelog)
    return basename.startswith("storesales_") and basename.endswith("_mix.workload")


def spa_total_row_groups(spa, column):  # 统计当前 SPA 管理列的 row group 总数。
    """统计用于计算平均访问比例的 row group 总数。"""
    return sum(len(bounds) for bounds in spa.row_group_bounds.get(column, {}).values())  # 汇总每个文件的 row group 数。


def _calibration_cache_key(datasetdir, column, max_files, file_offset):  # 生成成本标定缓存键。
    """把数据集窗口和目标列组合成稳定的缓存键。"""
    return (os.path.abspath(datasetdir), column, max_files, file_offset)  # 使用绝对路径和文件窗口信息标识一次标定配置。


def _apply_calibrated_costs(spa, costs):  # 把自动标定出的成本写回到 SPA 成本模型。
    """让后续预算更新和建索引决策使用真实测得的成本。"""
    spa.allocator.cost_model.scan_cost = costs.scan_cost  # 更新 tscan：真实扫描单个 row group 的平均时间。
    spa.allocator.cost_model.build_cost = costs.build_cost  # 更新 tbuild：真实构建单块索引的平均时间。
    spa.allocator.cost_model.probe_cost = costs.probe_cost  # 更新 tprobe：真实 probe 单块索引的平均 CPU 时间。


def resolve_spa_costs(
    datasetdir,
    column,
    spa,
    max_files=1,
    file_offset=0,
    fallback_scan_cost=1.0,
    fallback_build_cost=1.0,
    fallback_probe_cost=0.01,
) -> SPACalibratedCosts:  # 获取当前数据集窗口对应的 SPA 自动标定成本。
    """优先复用缓存；若没有缓存，则使用所有 row group 进行成本标定。"""
    cache_key = _calibration_cache_key(datasetdir, column, max_files, file_offset)  # 先生成当前实验窗口的缓存键。
    if cache_key not in SPA_COST_CACHE:  # 如果此前还没有为这组数据做过标定。
        curtime = time.time()  # 记录本次自动标定开始时间。
        SPA_COST_CACHE[cache_key] = calibrate_spa_costs(  # 真实访问所有 row group 来自动标定三类成本。
            spa,  # 传入已经加载完元数据的 SPA 对象。
            column,  # 传入需要标定的列名。
            random_seed=CALIBRATION_RANDOM_SEED,  # 使用固定随机种子保证实验可复现。
            min_sample_blocks=CALIBRATION_MIN_BLOCKS,  # 规定最少采样多少个 row group。
            max_sample_blocks=CALIBRATION_MAX_BLOCKS,  # 规定最多采样多少个 row group。
            fallback_scan_cost=fallback_scan_cost,  # 仅在完全无法采样时，才退回外部传入的旧成本值。
            fallback_build_cost=fallback_build_cost,  # 仅在完全无法采样时，才退回外部传入的旧成本值。
            fallback_probe_cost=fallback_probe_cost,  # 仅在完全无法采样时，才退回外部传入的旧成本值。
        )  # 自动标定流程结束。
        costs = SPA_COST_CACHE[cache_key]  # 取出刚完成标定的结果。
        print(  # 输出本次真实标定的结果，便于实验日志对照。
            f"spa calibrated costs for dataset {datasetdir}, column {column} are scan_cost={costs.scan_cost}, build_cost={costs.build_cost}, probe_cost={costs.probe_cost}, sampled_blocks={costs.sampled_blocks}, probe_iterations={costs.probe_iterations}, scan_measurement_time={costs.scan_measurement_time} s, build_measurement_time={costs.build_measurement_time} s, probe_measurement_time={costs.probe_measurement_time} s, used_fallback={costs.used_fallback}, calibration time is {time.time() - curtime} s"
        )
    else:  # 如果此前已经标定过相同的数据窗口和列。
        costs = SPA_COST_CACHE[cache_key]  # 直接复用缓存中的标定结果。
        print(  # 输出缓存命中信息，说明本次没有再次采样磁盘块。
            f"spa reuse calibrated costs for dataset {datasetdir}, column {column} with scan_cost={costs.scan_cost}, build_cost={costs.build_cost}, probe_cost={costs.probe_cost}, sampled_blocks={costs.sampled_blocks}, probe_iterations={costs.probe_iterations}, scan_measurement_time={costs.scan_measurement_time} s, build_measurement_time={costs.build_measurement_time} s, probe_measurement_time={costs.probe_measurement_time} s, used_fallback={costs.used_fallback}"
        )
    return costs  # 返回最终要应用到 SPA 成本模型里的成本参数。


def replay_workload(spa, prelog, column, datasetdir=None, emit_segments=False, readonly=False, query_type=None):  # 重放 workload 并统计 SPA 指标。
    """重放 workload，返回整体平均查询时间和平均访问 row group 数。"""
    total_blocks = 0  # 累计所有查询访问的 row group 数。
    total_time = 0  # 累计所有查询耗时。
    total_queries = 0  # 累计查询数量。
    segment_blocks = 0  # 累计当前 selectivity 分段访问的 row group 数。
    segment_time = 0  # 累计当前 selectivity 分段查询耗时。
    segment_queries = 0  # 累计当前 selectivity 分段查询数量。
    current_selectivity = ""  # 保存当前 selectivity 标签。
    row_group_count = spa_total_row_groups(spa, column)  # 统计当前列总 row group 数，用于输出访问比例。
    with open(prelog, "r", encoding="UTF-8") as workload:  # 打开 workload 文件。
        for line in workload:  # 逐行读取 workload。
            if "selectivity" in line or "Selectivity" in line:  # selectivity 行表示新分段开始。
                if emit_segments:  # 如果需要输出分段指标。
                    print_segment(datasetdir, column, current_selectivity, segment_queries, segment_blocks, segment_time, row_group_count)  # 输出上一段指标。
                current_selectivity = selectivity_label(line)  # 更新当前分段标签。
                segment_blocks = 0  # 重置当前分段访问 row group 计数。
                segment_time = 0  # 重置当前分段耗时。
                segment_queries = 0  # 重置当前分段查询数量。
                continue  # 分段行不是查询。
            searchrange = parse_search_range(line)  # 尝试解析查询范围。
            if searchrange is None:  # 如果不是 range/point 查询。
                continue  # 跳过非查询行。
            current_query_type = "point" if searchrange[0] == searchrange[1] else "range"
            if query_type is not None and current_query_type != query_type:
                continue
            curtime = time.time()  # 记录查询开始时间。
            spa_ans = spa.range_search_readonly(searchrange, column) if readonly else spa.range_search(searchrange, column)  # 执行 SPA 查询。
            elapsed = time.time() - curtime  # 计算本次查询耗时。
            result_size = len(spa_ans)  # 统计本次查询需要访问的 row group 数。
            total_blocks += result_size  # 累加整体访问 row group 数。
            total_time += elapsed  # 累加整体查询时间。
            total_queries += 1  # 累加整体查询数量。
            segment_blocks += result_size  # 累加当前分段访问 row group 数。
            segment_time += elapsed  # 累加当前分段查询时间。
            segment_queries += 1  # 累加当前分段查询数量。
    if emit_segments:  # 文件结束后，如果需要分段输出。
        print_segment(datasetdir, column, current_selectivity, segment_queries, segment_blocks, segment_time, row_group_count)  # 输出最后一段指标。
    if total_queries == 0:  # 如果 workload 中没有查询。
        return 0, 0  # 返回零指标。
    return total_time / total_queries, total_blocks / total_queries  # 返回平均查询时间和平均访问 row group 数。


# def evaluate_performance_by_selectivity(spa, prelog, column, datasetdir):  # 对外提供按 selectivity 分段输出的评测函数。
#     """按 selectivity 分段输出 SPA 指标，并返回整体平均指标。"""
#     return replay_workload(spa, prelog, column, datasetdir=datasetdir, emit_segments=True, readonly=True)  # 打开分段输出。


def evaluate_performance_by_query_type(spa, prelog, column, datasetdir):
    stats = {
        "point": {"blocks": 0, "time": 0, "queries": 0},
        "range": {"blocks": 0, "time": 0, "queries": 0},
    }
    queries_in_each_cluster = 15
    query_index = 0
    with open(prelog, "r", encoding="UTF-8") as workload:
        for line in workload:
            if "Selectivity" in line:
                parts = line.strip().split(":", 1)[1].split(",")
                if len(parts) >= 2:
                    queries_in_each_cluster = int(parts[1])
                    query_index = 0
                continue
            searchrange = parse_search_range(line)
            if searchrange is None:
                continue
            query_type = _cluster_mix_query_type(query_index, queries_in_each_cluster)
            curtime = time.time()
            spa_ans = spa.range_search_readonly(searchrange, column)
            elapsed = time.time() - curtime
            stats[query_type]["blocks"] += len(spa_ans)
            stats[query_type]["time"] += elapsed
            stats[query_type]["queries"] += 1
            query_index += 1
    total_blocks = spa_total_row_groups(spa, column)
    for query_type in ["point", "range"]:
        query_stats = stats[query_type]
        _print_query_type_result(datasetdir, column, query_type, query_stats["queries"], query_stats["blocks"], query_stats["time"], total_blocks)
    return stats


def evaluate_ss_mix_performance_by_query_type(spa, prelog, column, datasetdir):
    stats = {
        "point": {"blocks": 0, "time": 0, "queries": 0},
        "range": {"blocks": 0, "time": 0, "queries": 0},
    }
    with open(prelog, "r", encoding="UTF-8") as workload:
        for line in workload:
            searchrange = parse_search_range(line)
            if searchrange is None:
                continue
            query_type = _ss_mix_query_type(searchrange)
            curtime = time.time()
            spa_ans = spa.range_search_readonly(searchrange, column)
            elapsed = time.time() - curtime
            stats[query_type]["blocks"] += len(spa_ans)
            stats[query_type]["time"] += elapsed
            stats[query_type]["queries"] += 1
    total_blocks = spa_total_row_groups(spa, column)
    for query_type in ["point", "range"]:
        query_stats = stats[query_type]
        _print_query_type_result(datasetdir, column, query_type, query_stats["queries"], query_stats["blocks"], query_stats["time"], total_blocks)
    return stats


def build_spa(
    datasetdir,
    column,
    max_files=1,
    file_offset=0,
    deposit_factor=0.1,
    reinvest_factor=0.5,
    fallback_scan_cost=1.0,
    fallback_build_cost=1.0,
    fallback_probe_cost=0.01,
    max_index_count=None,
    max_index_bytes=None,
):  # 按外部传入参数创建 SPA 适配器。
    """创建并初始化 SPA 索引。"""
    spa = RootSPAIndex(  # 构造 SPA 根索引。
        datasetdir,  # 数据集目录。
        [column],  # 目标列列表。
        deposit_factor=deposit_factor,  # fd：无命中扫描后的预算充值比例。
        reinvest_factor=reinvest_factor,  # fr：成功跳过后的收益再投资比例。
        scan_cost=0.0,  # 先占位为 0，稍后通过真实随机采样的 row group 自动标定 tscan。
        build_cost=0.0,  # 先占位为 0，稍后通过真实随机采样的 row group 自动标定 tbuild。
        probe_cost=0.0,  # 先占位为 0，稍后通过真实随机采样的 row group 自动标定 tprobe。
        max_index_count=max_index_count,  # 索引数量上限。
        max_index_bytes=max_index_bytes,  # 索引空间上限。
        max_files=max_files,  # 只读取部分文件，便于小规模调试。
        file_offset=file_offset,  # 文件偏移，用于切换数据文件窗口。
        print_progress=False,  # compare 脚本默认不打印每个文件的元数据进度。
    )
    curtime = time.time()  # 记录元数据初始化开始时间。
    spa.generateIndexes()  # 加载 row group min/max 元数据。
    print(f"spa metadata initialization time is {time.time() - curtime} s")  # 输出元数据初始化耗时。
    costs = resolve_spa_costs(
        datasetdir,
        column,
        spa,
        max_files=max_files,
        file_offset=file_offset,
        fallback_scan_cost=fallback_scan_cost,
        fallback_build_cost=fallback_build_cost,
        fallback_probe_cost=fallback_probe_cost,
    )  # 自动标定这组数据窗口的 SPA 成本。
    _apply_calibrated_costs(spa, costs)  # 把真实测得的成本写回当前 SPA 对象。
    print(  # 输出当前 SPA 实际启用的成本模型，方便实验日志核对。
        f"spa active cost model for dataset {datasetdir}, column {column} is scan_cost={costs.scan_cost}, build_cost={costs.build_cost}, probe_cost={costs.probe_cost}"
    )
    return spa  # 返回初始化后的 SPA 对象。


# def _write_index_summary(run_dir, datasetdir, column, train_prelog, predict_prelog, spa):
#     summary_file = os.path.join(run_dir, "spa_index_size.txt")
#     with open(summary_file, "w", encoding="UTF-8") as output:
#         output.write("dataset={}\n".format(datasetdir))
#         output.write("column={}\n".format(column))
#         output.write("train_prelog={}\n".format(train_prelog))
#         output.write("predict_prelog={}\n".format(predict_prelog))
#         output.write("simulated_index_bytes={}\n".format(spa.indexsize))
#         output.write("summary={}\n".format(spa.summary()))


def compareCurDataset_with_train(
    datasetdir,
    column,
    train_prelog,
    predict_prelog,
    max_files=1,
    file_offset=0,
    run_dir=None,
    deposit_factor=0.1,
    reinvest_factor=0.5,
    fallback_scan_cost=1.0,
    fallback_build_cost=1.0,
    fallback_probe_cost=0.01,
    max_index_count=None,
    max_index_bytes=None,
):
    """用 train workload 预热 SPA，再用 predict workload 评测。"""
    train_prelog = resolve_prelog_path(train_prelog)  # 将训练 workload 转成绝对路径。
    predict_prelog = resolve_prelog_path(predict_prelog)  # 将预测 workload 转成绝对路径。
    spa = build_spa(
        datasetdir,
        column,
        max_files=max_files,
        file_offset=file_offset,
        deposit_factor=deposit_factor,
        reinvest_factor=reinvest_factor,
        fallback_scan_cost=fallback_scan_cost,
        fallback_build_cost=fallback_build_cost,
        fallback_probe_cost=fallback_probe_cost,
        max_index_count=max_index_count,
        max_index_bytes=max_index_bytes,
    )  # 创建并初始化 SPA。
    curtime = time.time()  # 记录 warmup 开始时间。
    spa.warmup_from_workload(predict_prelog, column)  # 两遍分析训练 workload，并只物化最终选中的索引。
    print(f"spa train warmup time is {time.time() - curtime} s")  # 输出训练预热耗时。
    # 索引落盘暂时停用；需要时可显式调用 spa.save_indexes(output_file)。
    # spa_index_dump_file = os.path.join(run_dir or SCRIPT_DIR, "spa_indexes.pkl")
    # spa_index_dump_size = spa.save_indexes(spa_index_dump_file)
    # print(f"spa index file bytes is {spa_index_dump_size}, dump file is {spa_index_dump_file}")
    # if run_dir is not None:
    #     os.makedirs(run_dir, exist_ok=True)
    #     _write_index_summary(run_dir, datasetdir, column, train_prelog, predict_prelog, spa)
    print(f"spa summary after train is {spa.summary()}")  # 输出训练后的预算和索引状态。
    
    
    # total_blocks = spa_total_row_groups(spa, column)  # 统计总 row group 数。
    
    # spa_search_time, spa_blocks = replay_workload(spa, predict_prelog, column, datasetdir=datasetdir, emit_segments=True, readonly=True, query_type="point")  # 在预测 workload 上评测 SPA。
    # spa_blocks_ratio = spa_blocks / total_blocks if total_blocks else 0  # 计算平均访问 row group 比例。
    # print(
    #     f"for dataset {datasetdir}, column {column}, query_type point, spa avg blks is {spa_blocks}, avg blks ratio is {spa_blocks_ratio}, search time is {spa_search_time}, summary is {spa.summary()}"
    # )
    
    # spa_search_time, spa_blocks = replay_workload(spa, predict_prelog, column, datasetdir=datasetdir, emit_segments=True, readonly=True, query_type="range")  # 在预测 workload 上评测 SPA。
    # spa_blocks_ratio = spa_blocks / total_blocks if total_blocks else 0  # 计算平均访问 row group 比例。
    # print(
    #     f"for dataset {datasetdir}, column {column}, query_type range, spa avg blks is {spa_blocks}, avg blks ratio is {spa_blocks_ratio}, search time is {spa_search_time}, summary is {spa.summary()}"
    # )
    
    # spa_search_time, spa_blocks = replay_workload(spa, predict_prelog, column, datasetdir=datasetdir, emit_segments=True, readonly=True)  # 在预测 workload 上评测 SPA。
    # spa_blocks_ratio = spa_blocks / total_blocks if total_blocks else 0  # 计算平均访问 row group 比例。
    # print(
    #     f"for dataset {datasetdir}, column {column}, spa avg blks is {spa_blocks}, avg blks ratio is {spa_blocks_ratio}, search time is {spa_search_time}, summary is {spa.summary()}"
    # )
    # if os.path.basename(predict_prelog).endswith("cluster_mix_test.workload"):
    #     evaluate_performance_by_query_type(spa, predict_prelog, column, datasetdir)
    # if _is_ss_mix_workload(predict_prelog):
    #     evaluate_ss_mix_performance_by_query_type(spa, predict_prelog, column, datasetdir)

    return spa  # 返回 SPA 对象，便于交互式调试。


def _run_workload_to_log(
    datasetdir,
    column,
    train_prelog,
    predict_prelog,
    max_files,
    file_offset,
    run_dir,
    deposit_factor,
    reinvest_factor,
    fallback_scan_cost,
    fallback_build_cost,
    fallback_probe_cost,
    max_index_count,
    max_index_bytes,
):
    os.makedirs(run_dir, exist_ok=True)
    log_file = os.path.join(run_dir, "run.log")
    with open(log_file, "w", encoding="UTF-8") as log:
        with redirect_stdout(log), redirect_stderr(log):
            print(f"test on prelog {train_prelog}", flush=True)
            print(f"predict prelog {predict_prelog}", flush=True)
            compareCurDataset_with_train(
                datasetdir,
                column,
                train_prelog,
                predict_prelog,
                max_files=max_files,
                file_offset=file_offset,
                run_dir=run_dir,
                deposit_factor=deposit_factor,
                reinvest_factor=reinvest_factor,
                fallback_scan_cost=fallback_scan_cost,
                fallback_build_cost=fallback_build_cost,
                fallback_probe_cost=fallback_probe_cost,
                max_index_count=max_index_count,
                max_index_bytes=max_index_bytes,
            )


def run_workloads_in_parallel(
    datasetdir,
    column,
    train_prelogs,
    predict_prelogs,
    max_files=1,
    file_offset=0,
    run_root=None,
    dataset_name=None,
    deposit_factor=0.1,
    reinvest_factor=0.5,
    fallback_scan_cost=1.0,
    fallback_build_cost=1.0,
    fallback_probe_cost=0.01,
    max_index_count=None,
    max_index_bytes=None,
):
    dataset_name = dataset_name or workload_name(datasetdir.rstrip("/"))
    base_dir = run_root if run_root is not None else os.path.join(SCRIPT_DIR, "spa_parallel_outputs")
    os.makedirs(base_dir, exist_ok=True)
    processes = []
    for train_prelog, predict_prelog in zip(train_prelogs, predict_prelogs):
        run_dir = resolve_run_dir(dataset_name, train_prelog, base_dir)
        process = Process(
            target=_run_workload_to_log,
            args=(
                datasetdir,
                column,
                train_prelog,
                predict_prelog,
                max_files,
                file_offset,
                run_dir,
                deposit_factor,
                reinvest_factor,
                fallback_scan_cost,
                fallback_build_cost,
                fallback_probe_cost,
                max_index_count,
                max_index_bytes,
            ),
        )
        process.start()
        processes.append((process, train_prelog, run_dir))
        print(f"started prelog {train_prelog}, run dir {run_dir}", flush=True)
    failed = False
    for process, train_prelog, run_dir in processes:
        process.join()
        print(f"finished prelog {train_prelog}, exit code {process.exitcode}, run dir {run_dir}", flush=True)
        if process.exitcode != 0:
            failed = True
    if failed:
        sys.exit(1)


def run_dataset_configs_in_parallel(
    dataset_configs,
    run_root=None,
    deposit_factor=0.1,
    reinvest_factor=0.5,
    fallback_scan_cost=1.0,
    fallback_build_cost=1.0,
    fallback_probe_cost=0.01,
    max_index_count=None,
    max_index_bytes=None,
    max_parallel_processes=4,
):
    if max_parallel_processes is None or int(max_parallel_processes) <= 0:
        raise ValueError("max_parallel_processes must be a positive integer")
    max_parallel_processes = int(max_parallel_processes)
    base_dir = run_root if run_root is not None else os.path.join(SCRIPT_DIR, "spa_parallel_outputs")
    os.makedirs(base_dir, exist_ok=True)
    processes = []
    failed = False
    for config in dataset_configs:
        dataset_name = config["dataset_name"]
        datasetdir = config["datasetdir"]
        column = config["column"]
        max_files = config.get("max_files", 1)
        file_offset = config.get("file_offset", 0)
        config_deposit_factor = config_value(config, "deposit_factor", deposit_factor)
        config_reinvest_factor = config_value(config, "reinvest_factor", reinvest_factor)
        config_fallback_scan_cost = config_value(config, "fallback_scan_cost", fallback_scan_cost)
        config_fallback_build_cost = config_value(config, "fallback_build_cost", fallback_build_cost)
        config_fallback_probe_cost = config_value(config, "fallback_probe_cost", fallback_probe_cost)
        config_max_index_count = optional_limit(config_value(config, "max_index_count", max_index_count))
        config_max_index_bytes = optional_limit(config_value(config, "max_index_bytes", max_index_bytes))
        train_prelogs = config["train_prelogs"]
        predict_prelogs = config["predict_prelogs"]
        if isinstance(train_prelogs, str):
            train_prelogs = [train_prelogs]
        if isinstance(predict_prelogs, str):
            predict_prelogs = [predict_prelogs]
        for train_prelog, predict_prelog in zip(train_prelogs, predict_prelogs):
            if len(processes) >= max_parallel_processes:
                running_process, running_dataset_name, running_train_prelog, running_run_dir = processes.pop(0)
                running_process.join()
                print(
                    f"finished dataset {running_dataset_name}, prelog {running_train_prelog}, "
                    f"exit code {running_process.exitcode}, run dir {running_run_dir}",
                    flush=True,
                )
                if running_process.exitcode != 0:
                    failed = True
            run_dir = resolve_run_dir(dataset_name, train_prelog, base_dir)
            process = Process(
                target=_run_workload_to_log,
                args=(
                    datasetdir,
                    column,
                    train_prelog,
                    predict_prelog,
                    max_files,
                    file_offset,
                    run_dir,
                    config_deposit_factor,
                    config_reinvest_factor,
                    config_fallback_scan_cost,
                    config_fallback_build_cost,
                    config_fallback_probe_cost,
                    config_max_index_count,
                    config_max_index_bytes,
                ),
            )
            process.start()
            processes.append((process, dataset_name, train_prelog, run_dir))
            print(f"started dataset {dataset_name}, prelog {train_prelog}, run dir {run_dir}", flush=True)
    for process, dataset_name, train_prelog, run_dir in processes:
        process.join()
        print(f"finished dataset {dataset_name}, prelog {train_prelog}, exit code {process.exitcode}, run dir {run_dir}", flush=True)
        if process.exitcode != 0:
            failed = True
    if failed:
        sys.exit(1)
