"""SPA-only workload-aware compare helpers.

三个数据集的 SPA compare 脚本共享这里的通用逻辑。
"""

import os
import sys
import tempfile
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
SELECTIVITY_SEGMENTS = ("1e-05", "0.0001", "0.001", "point")


def resolve_prelog_path(prelog):
    """把相对 workload 路径解析到当前 index_compare 脚本目录下。"""
    if os.path.isabs(prelog):
        return prelog
    return os.path.abspath(os.path.join(SCRIPT_DIR, prelog))


def resolve_prelog_paths(prelogs):
    return [resolve_prelog_path(prelog) for prelog in normalize_prelogs(prelogs)]


def normalize_prelogs(prelogs):
    if isinstance(prelogs, (list, tuple)):
        return list(prelogs)
    return [prelogs]


def is_prelog_group(prelogs):
    return isinstance(prelogs, (list, tuple)) and any(isinstance(item, (list, tuple)) for item in prelogs)


def train_predict_pairs(train_prelogs, predict_prelogs):
    if is_prelog_group(train_prelogs):
        return zip(train_prelogs, predict_prelogs)
    if len(predict_prelogs) == 1:
        return [(train_prelogs, predict_prelogs[0])]
    return zip(train_prelogs, predict_prelogs)


def workload_name(prelog):
    if isinstance(prelog, (list, tuple)):
        return "__".join(workload_name(item) for item in prelog)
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
    query_label = f"{label} rangesearch" if label else "all queries"
    avg_blocks = block_count / query_count if query_count else 0
    avg_blocks_ratio = avg_blocks / total_blocks if total_blocks else 0
    avg_time = search_time / query_count if query_count else 0
    print(
        f"for dataset {datasetdir}, column {column}, {query_label}, spa avg blks is {avg_blocks}, avg blks ratio is {avg_blocks_ratio}, search time is {avg_time}"
    )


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


def replay_workload(spa, prelog, column, datasetdir=None, emit_segments=False, readonly=False):
    """重放 workload，返回整体平均查询时间和平均访问 row group 数。"""
    total_blocks = 0
    total_time = 0
    total_queries = 0
    current_selectivity = ""
    row_group_count = spa_total_row_groups(spa, column)
    segment_stats = {label: {"blocks": 0, "time": 0, "queries": 0} for label in SELECTIVITY_SEGMENTS}
    with open(prelog, "r", encoding="UTF-8") as workload:
        for line in workload:
            if "selectivity" in line or "Selectivity" in line:
                current_selectivity = selectivity_label(line)
                continue
            searchrange = parse_search_range(line)
            if searchrange is None:
                continue
            curtime = time.time()
            spa_ans = spa.range_search_readonly(searchrange, column) if readonly else spa.range_search(searchrange, column)
            elapsed = time.time() - curtime
            result_size = len(spa_ans)
            total_blocks += result_size
            total_time += elapsed
            total_queries += 1
            if emit_segments and current_selectivity in segment_stats:
                segment_stats[current_selectivity]["blocks"] += result_size
                segment_stats[current_selectivity]["time"] += elapsed
                segment_stats[current_selectivity]["queries"] += 1
    if emit_segments:
        for label in SELECTIVITY_SEGMENTS:
            stats = segment_stats[label]
            print_segment(datasetdir, column, label, stats["queries"], stats["blocks"], stats["time"], row_group_count)
    if total_queries == 0:
        return 0, 0
    return total_time / total_queries, total_blocks / total_queries


def evaluate_performance(spa, prelog, column):
    """重放 workload，返回 SPA 的平均查询时间和平均访问 row group 数。"""
    return replay_workload(spa, prelog, column)


def evaluate_performance_by_selectivity(spa, prelog, column, datasetdir):
    """按 selectivity 分段输出 SPA 指标，并返回整体平均指标。"""
    return replay_workload(spa, prelog, column, datasetdir=datasetdir, emit_segments=True, readonly=True)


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


def warmup_from_workloads(spa, train_prelogs, column):
    train_prelogs = resolve_prelog_paths(train_prelogs)
    with tempfile.NamedTemporaryFile("w", encoding="UTF-8", suffix=".workload", delete=False) as output:
        combined_prelog = output.name
        for train_prelog in train_prelogs:
            with open(train_prelog, "r", encoding="UTF-8") as workload:
                for line in workload:
                    output.write(line)
                    if not line.endswith("\n"):
                        output.write("\n")
    try:
        spa.warmup_from_workload(combined_prelog, column)
    finally:
        os.remove(combined_prelog)


def _write_index_summary(run_dir, datasetdir, column, train_prelogs, predict_prelog, spa):
    summary_file = os.path.join(run_dir, "spa_index_size.txt")
    with open(summary_file, "w", encoding="UTF-8") as output:
        output.write("dataset={}\n".format(datasetdir))
        output.write("column={}\n".format(column))
        for train_prelog in normalize_prelogs(train_prelogs):
            output.write("train_prelog={}\n".format(train_prelog))
        output.write("predict_prelog={}\n".format(predict_prelog))
        output.write("simulated_index_bytes={}\n".format(spa.indexsize))
        output.write("summary={}\n".format(spa.summary()))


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
    """用 predict workload 预热 SPA，再用 predict workload 评测。"""
    train_prelogs = resolve_prelog_paths(train_prelog)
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
    spa_search_time, spa_blocks = evaluate_performance_by_selectivity(spa, predict_prelog, column, datasetdir) 
    total_blocks = spa_total_row_groups(spa, column)  
    spa_blocks_ratio = spa_blocks / total_blocks if total_blocks else 0  
    print(
        f"for dataset {datasetdir}, column {column}, spa avg blks is {spa_blocks}, avg blks ratio is {spa_blocks_ratio}, search time is {spa_search_time}, summary is {spa.summary()}"
    )
    return spa


def compareCurDataset_v2(
    datasetdir,
    column,
    prelogfile,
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
    return compareCurDataset_with_train(
        datasetdir,
        column,
        prelogfile,
        prelogfile,
        max_files=optional_limit(max_files),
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


def compareCurDataset(
    datasetdir,
    column,
    prelogfile,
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
    """用同一份 prelog 运行 SPA 在线自适应评测。"""
    prelogfile = resolve_prelog_path(prelogfile)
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
    spa_search_time, spa_blocks = evaluate_performance_by_selectivity(spa, prelogfile, column, datasetdir)
    print(
        f"for dataset {datasetdir}, column {column}, spa avg blks is {spa_blocks}, search time is {spa_search_time}, summary is {spa.summary()}"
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
            for current_train_prelog in normalize_prelogs(train_prelog):
                print(f"test on prelog {current_train_prelog}", flush=True)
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
    max_files = optional_limit(max_files)
    for train_prelog, predict_prelog in train_predict_pairs(train_prelogs, predict_prelogs):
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
):
    base_dir = run_root if run_root is not None else os.path.join(SCRIPT_DIR, "spa_parallel_outputs_1TB_test_time")
    os.makedirs(base_dir, exist_ok=True)
    processes = []
    for config in dataset_configs:
        dataset_name = config["dataset_name"]
        datasetdir = config["datasetdir"]
        column = config["column"]
        max_files = optional_limit(config.get("max_files", 1))
        file_offset = config.get("file_offset", 0)
        config_deposit_factor = config_value(config, "deposit_factor", deposit_factor)
        config_reinvest_factor = config_value(config, "reinvest_factor", reinvest_factor)
        config_fallback_scan_cost = config_value(config, "fallback_scan_cost", fallback_scan_cost)
        config_fallback_build_cost = config_value(config, "fallback_build_cost", fallback_build_cost)
        config_fallback_probe_cost = config_value(config, "fallback_probe_cost", fallback_probe_cost)
        config_max_index_count = optional_limit(config_value(config, "max_index_count", max_index_count))
        config_max_index_bytes = optional_limit(config_value(config, "max_index_bytes", max_index_bytes))
        train_prelogs = config.get("train_prelog_groups", config["train_prelogs"])
        for train_prelog, predict_prelog in train_predict_pairs(train_prelogs, config["predict_prelogs"]):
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
    failed = False
    for process, dataset_name, train_prelog, run_dir in processes:
        process.join()
        print(f"finished dataset {dataset_name}, prelog {train_prelog}, exit code {process.exitcode}, run dir {run_dir}", flush=True)
        if process.exitcode != 0:
            failed = True
    if failed:
        sys.exit(1)
