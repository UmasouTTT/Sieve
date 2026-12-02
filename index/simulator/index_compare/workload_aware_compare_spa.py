"""SPA-only workload-aware compare helpers.

三个数据集的 SPA compare 脚本共享这里的通用逻辑。
"""

import os
import sys
import time
from contextlib import redirect_stderr, redirect_stdout
from multiprocessing import Process

PROJECT_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "../../.."))
SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

from index.spa.spaIndex import RootSPAIndex
from index.spa.spa_cost_calibration import SPACalibratedCosts, calibrate_spa_costs

SPA_COST_CACHE = {}
CALIBRATION_RANDOM_SEED = 0
CALIBRATION_MIN_BLOCKS = 4
CALIBRATION_MAX_BLOCKS = 16


def resolve_prelog_path(prelog):
    """把相对 workload 路径解析到当前 index_compare 脚本目录下。"""
    if os.path.isabs(prelog):
        return prelog
    return os.path.abspath(os.path.join(SCRIPT_DIR, prelog))


def workload_name(prelog):
    return os.path.splitext(os.path.basename(prelog))[0]


def resolve_run_dir(dataset_name, train_prelog, run_root=None):
    base_dir = run_root if run_root is not None else os.path.join(SCRIPT_DIR, "spa_parallel_outputs")
    return os.path.join(base_dir, dataset_name, workload_name(train_prelog))


def optional_limit(value):
    """负数表示不限制。"""
    return None if value is None or int(value) < 0 else int(value)


def config_value(config, key, default):
    return config[key] if key in config else default


def parse_search_range(line):
    """解析 range/point workload 行。"""
    stripped = line.strip()
    if stripped.startswith("range"):
        values = stripped.split(":", 1)[1].split(",")
        return [int(float(values[0])), int(float(values[1]))]
    if stripped.startswith("point"):
        value = int(float(stripped.split(":", 1)[1].split(",")[0]))
        return [value, value]
    return None


def selectivity_label(line):
    """提取 selectivity 分段标签。"""
    parts = line.strip().split()
    if len(parts) >= 3:
        return parts[-2]
    if parts:
        return parts[-1]
    return "unknown"


def print_segment(datasetdir, column, label, query_count, block_count, search_time, total_blocks):
    """输出某个 selectivity 分段中 SPA 的平均访问 row group 和查询时间。"""
    if query_count == 0:
        return
    query_label = f"{label} rangesearch" if label else "all queries"
    avg_blocks = block_count / query_count
    avg_blocks_ratio = avg_blocks / total_blocks if total_blocks else 0
    print(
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


def spa_total_row_groups(spa, column):
    """统计用于计算平均访问比例的 row group 总数。"""
    return sum(len(bounds) for bounds in spa.row_group_bounds.get(column, {}).values())


def _calibration_cache_key(datasetdir, column, max_files, file_offset):
    """把数据集窗口和目标列组合成稳定的缓存键。"""
    return (os.path.abspath(datasetdir), column, max_files, file_offset)


def _apply_calibrated_costs(spa, costs):
    """让后续预算更新和建索引决策使用真实测得的成本。"""
    spa.allocator.cost_model.scan_cost = costs.scan_cost
    spa.allocator.cost_model.build_cost = costs.build_cost
    spa.allocator.cost_model.probe_cost = costs.probe_cost


def resolve_spa_costs(
    datasetdir,
    column,
    spa,
    max_files=1,
    file_offset=0,
    fallback_scan_cost=1.0,
    fallback_build_cost=1.0,
    fallback_probe_cost=0.01,
) -> SPACalibratedCosts:
    """优先复用缓存；若没有缓存，则使用所有 row group 进行成本标定。"""
    cache_key = _calibration_cache_key(datasetdir, column, max_files, file_offset)
    if cache_key not in SPA_COST_CACHE:
        curtime = time.time()
        SPA_COST_CACHE[cache_key] = calibrate_spa_costs(
            spa,
            column,
            random_seed=CALIBRATION_RANDOM_SEED,
            min_sample_blocks=CALIBRATION_MIN_BLOCKS,
            max_sample_blocks=CALIBRATION_MAX_BLOCKS,
            fallback_scan_cost=fallback_scan_cost,
            fallback_build_cost=fallback_build_cost,
            fallback_probe_cost=fallback_probe_cost,
        )
        costs = SPA_COST_CACHE[cache_key]
        print(
            f"spa calibrated costs for dataset {datasetdir}, column {column} are scan_cost={costs.scan_cost}, build_cost={costs.build_cost}, probe_cost={costs.probe_cost}, sampled_blocks={costs.sampled_blocks}, probe_iterations={costs.probe_iterations}, scan_measurement_time={costs.scan_measurement_time} s, build_measurement_time={costs.build_measurement_time} s, probe_measurement_time={costs.probe_measurement_time} s, used_fallback={costs.used_fallback}, calibration time is {time.time() - curtime} s"
        )
    else:
        costs = SPA_COST_CACHE[cache_key]
        print(
            f"spa reuse calibrated costs for dataset {datasetdir}, column {column} with scan_cost={costs.scan_cost}, build_cost={costs.build_cost}, probe_cost={costs.probe_cost}, sampled_blocks={costs.sampled_blocks}, probe_iterations={costs.probe_iterations}, scan_measurement_time={costs.scan_measurement_time} s, build_measurement_time={costs.build_measurement_time} s, probe_measurement_time={costs.probe_measurement_time} s, used_fallback={costs.used_fallback}"
        )
    return costs


def replay_workload(spa, prelog, column, datasetdir=None, emit_segments=False, readonly=False, query_type=None):
    """重放 workload，返回整体平均查询时间和平均访问 row group 数。"""
    total_blocks = 0
    total_time = 0
    total_queries = 0
    segment_blocks = 0
    segment_time = 0
    segment_queries = 0
    current_selectivity = ""
    row_group_count = spa_total_row_groups(spa, column)
    with open(prelog, "r", encoding="UTF-8") as workload:
        for line in workload:
            if "selectivity" in line or "Selectivity" in line:
                if emit_segments:
                    print_segment(datasetdir, column, current_selectivity, segment_queries, segment_blocks, segment_time, row_group_count)
                current_selectivity = selectivity_label(line)
                segment_blocks = 0
                segment_time = 0
                segment_queries = 0
                continue
            searchrange = parse_search_range(line)
            if searchrange is None:
                continue
            current_query_type = "point" if searchrange[0] == searchrange[1] else "range"
            if query_type is not None and current_query_type != query_type:
                continue
            curtime = time.time()
            spa_ans = spa.range_search_readonly(searchrange, column) if readonly else spa.range_search(searchrange, column)
            elapsed = time.time() - curtime
            result_size = len(spa_ans)
            total_blocks += result_size
            total_time += elapsed
            total_queries += 1
            segment_blocks += result_size
            segment_time += elapsed
            segment_queries += 1
    if emit_segments:
        print_segment(datasetdir, column, current_selectivity, segment_queries, segment_blocks, segment_time, row_group_count)
    if total_queries == 0:
        return 0, 0
    return total_time / total_queries, total_blocks / total_queries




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
):
    """创建并初始化 SPA 索引。"""
    spa = RootSPAIndex(
        datasetdir,
        [column],
        deposit_factor=deposit_factor,
        reinvest_factor=reinvest_factor,
        scan_cost=0.0,
        build_cost=0.0,
        probe_cost=0.0,
        max_index_count=max_index_count,
        max_index_bytes=max_index_bytes,
        max_files=max_files,
        file_offset=file_offset,
        print_progress=False,
    )
    curtime = time.time()
    spa.generateIndexes()
    print(f"spa metadata initialization time is {time.time() - curtime} s")
    costs = resolve_spa_costs(
        datasetdir,
        column,
        spa,
        max_files=max_files,
        file_offset=file_offset,
        fallback_scan_cost=fallback_scan_cost,
        fallback_build_cost=fallback_build_cost,
        fallback_probe_cost=fallback_probe_cost,
    )
    _apply_calibrated_costs(spa, costs)
    print(
        f"spa active cost model for dataset {datasetdir}, column {column} is scan_cost={costs.scan_cost}, build_cost={costs.build_cost}, probe_cost={costs.probe_cost}"
    )
    return spa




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
    train_prelog = resolve_prelog_path(train_prelog)
    predict_prelog = resolve_prelog_path(predict_prelog)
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
    )
    curtime = time.time()
    spa.warmup_from_workload(predict_prelog, column)
    print(f"spa train warmup time is {time.time() - curtime} s")
    print(f"spa summary after train is {spa.summary()}")
    
    total_blocks = spa_total_row_groups(spa, column)
    
    spa_search_time, spa_blocks = replay_workload(spa, predict_prelog, column, datasetdir=datasetdir, emit_segments=True, readonly=True, query_type="point") 
    spa_blocks_ratio = spa_blocks / total_blocks if total_blocks else 0  
    print(
        f"for dataset {datasetdir}, column {column}, query_type point, spa avg blks is {spa_blocks}, avg blks ratio is {spa_blocks_ratio}, search time is {spa_search_time}, summary is {spa.summary()}"
    )
    
    spa_search_time, spa_blocks = replay_workload(spa, predict_prelog, column, datasetdir=datasetdir, emit_segments=True, readonly=True, query_type="range") 
    spa_blocks_ratio = spa_blocks / total_blocks if total_blocks else 0 
    print(
        f"for dataset {datasetdir}, column {column}, query_type range, spa avg blks is {spa_blocks}, avg blks ratio is {spa_blocks_ratio}, search time is {spa_search_time}, summary is {spa.summary()}"
    )
    
    spa_search_time, spa_blocks = replay_workload(spa, predict_prelog, column, datasetdir=datasetdir, emit_segments=True, readonly=True)  
    spa_blocks_ratio = spa_blocks / total_blocks if total_blocks else 0 
    print(
        f"for dataset {datasetdir}, column {column}, spa avg blks is {spa_blocks}, avg blks ratio is {spa_blocks_ratio}, search time is {spa_search_time}, summary is {spa.summary()}"
    )

    return spa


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
