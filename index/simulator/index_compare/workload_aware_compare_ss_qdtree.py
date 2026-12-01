"""StoreSales / ss_ticket_number 列的 Qd-tree-only workload-aware 实验入口。

Qd-tree 使用 train prelog 学习 workload-aware 值域分区，再在 predict prelog
上重放查询。该脚本只保留 Qd-tree 构建、查询计时和返回数据行数统计。
"""

import os
import sys
import time
import traceback
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path

SCRIPT_DIR = Path(__file__).resolve().parent
PROJECT_ROOT = SCRIPT_DIR.parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from index.qdtree.qdTreeIndex import RootQdTreeIndex


def _parse_search_range(line):
    """从 workload 的 range/point 行解析闭区间查询。"""
    stripped = line.strip()
    if stripped.startswith("range"):
        values = stripped.split(":", 1)[1].split(",")
        return [int(float(values[0])), int(float(values[1]))]
    if stripped.startswith("point"):
        value = int(float(stripped.split(":", 1)[1].split(",")[0]))
        return [value, value]
    return None


def _selectivity_label(line):
    """提取 selectivity 分段标签，兼容旧 workload 的 'selectivity x start' 格式。"""
    parts = line.strip().split()
    if len(parts) >= 3:
        return parts[-2]
    if parts:
        return parts[-1]
    return "unknown"


def _print_segment(datasetdir, column, label, query_count, row_count, search_time):
    """输出某个 selectivity 分段下的 Qd-tree 平均指标。"""
    if query_count == 0:
        return
    query_label = label if label else "unknown"
    print("for dataset {}, column {}, test workload type {}, query count {}, qdtree avg rows is {}, search time is {}".format(datasetdir, column, query_label, query_count, row_count / query_count, search_time / query_count))


def _replay_workload(qdtree, prelog, column, datasetdir=None, emit_segments=False, query_type=None):
    """重放 workload，返回整体平均查询时间和平均访问数据行数。"""
    total_rows = 0
    total_time = 0
    total_queries = 0

    segment_rows = 0
    segment_time = 0
    segment_queries = 0
    current_selectivity = ""

    with open(prelog, "r", encoding="UTF-8") as workload:
        for line in workload:
            if "selectivity" in line.lower():
                if emit_segments:
                    _print_segment(datasetdir, column, current_selectivity, segment_queries, segment_rows, segment_time)
                current_selectivity = _selectivity_label(line)
                segment_rows = 0
                segment_time = 0
                segment_queries = 0
                continue

            searchrange = _parse_search_range(line)
            if searchrange is None:
                continue
            current_query_type = "point" if searchrange[0] == searchrange[1] else "range"
            if query_type is not None and current_query_type != query_type:
                continue

            curtime = time.time()
            qdtreeans = qdtree.range_search_leaf_infos(searchrange, column)
            elapsed = time.time() - curtime

            result_size = qdtreeans
            total_rows += result_size
            total_time += elapsed
            total_queries += 1
            segment_rows += result_size
            segment_time += elapsed
            segment_queries += 1

    if emit_segments:
        _print_segment(datasetdir, column, current_selectivity, segment_queries, segment_rows, segment_time)

    if total_queries == 0:
        return 0, 0
    return total_time / total_queries, total_rows / total_queries

def evaluate_performance_by_selectivity(qdtree, prelog, column, datasetdir, emit_segments=True, query_type=None):
    """按 selectivity 分段输出 Qd-tree 指标，并返回整体平均指标。"""
    return _replay_workload(qdtree, prelog, column, datasetdir=datasetdir, emit_segments=emit_segments, query_type=query_type)

def _resolve_workload_path(workload_file):
    path = Path(workload_file).expanduser()
    if not path.is_absolute():
        path = SCRIPT_DIR / path
    return path.resolve()

def _layout_directory_for_workload(datasetdir, column, train_prelogfile):
    dataset_name = Path(datasetdir).expanduser().resolve().name
    workload_name = _resolve_workload_path(train_prelogfile).stem
    return SCRIPT_DIR / "qdtree_logs_ss_3" / "layouts" / f"{dataset_name}_{column}_{workload_name}"

def compareCurDataset(datasetdir, column, train_prelogfile, test_prelogfile, max_files=None, file_offset=0):
    train_prelog = str(_resolve_workload_path(train_prelogfile))
    test_prelog = str(_resolve_workload_path(test_prelogfile))
    layout_directory = _layout_directory_for_workload(datasetdir, column, train_prelogfile)
    print(f"qdtree layout directory {layout_directory}", flush=True)
    qdtree = RootQdTreeIndex(
        datasetdir,
        [column],
        train_prelog,
        50000,
        1,
        max_files=max_files,
        file_offset=file_offset,
        output_directory=layout_directory,
        overwrite=True,
    )
    curtime = time.time()
    qdtree.generateIndexes()
    print(f"qdtree initialization time is {time.time() - curtime} s")

    point_search_time, point_rows = evaluate_performance_by_selectivity(qdtree, test_prelog, column, datasetdir, emit_segments=False, query_type="point")
    print(f"for dataset {datasetdir}, column {column}, point test qdtree avg rows is {point_rows}, search time is {point_search_time}")
    range_search_time, range_rows = evaluate_performance_by_selectivity(qdtree, test_prelog, column, datasetdir, emit_segments=False, query_type="range")
    print(f"for dataset {datasetdir}, column {column}, range test qdtree avg rows is {range_rows}, search time is {range_search_time}")

    qdtree_search_time, qdtree_rows = evaluate_performance_by_selectivity(qdtree, test_prelog, column, datasetdir)
    print(f"for dataset {datasetdir}, column {column}, test qdtree avg rows is {qdtree_rows}, search time is {qdtree_search_time}")
    return qdtree

def _log_file_for_workload(log_dir, train_prelogfile):
    return log_dir / f"{_resolve_workload_path(train_prelogfile).stem}.log"


def _run_workload_to_log(datasetdir, column, train_prelog, predict_prelog, max_files, file_offset, log_file):
    with open(log_file, "w", encoding="UTF-8") as log:
        with redirect_stdout(log), redirect_stderr(log):
            print("test on prelog {}".format(train_prelog), flush=True)
            print("predict prelog {}".format(predict_prelog), flush=True)
            try:
                compareCurDataset(datasetdir, column, train_prelog, predict_prelog, max_files=max_files, file_offset=file_offset)
            except Exception:
                traceback.print_exc()
                return False
    return True


if __name__ == "__main__":
    directory = "/mydata/bigdata/data/StoreSales/"
    column = "ss_ticket_number"
    max_files = 10
    file_offset = 0

    train_prelogs = [
        "./prelogs/100GB/cluster/mix/with_predict/train/storesales_cluster_mix.workload",
    ]

    predict_prelogs = [
        "./prelogs/100GB/cluster/mix/with_predict/predict/storesales_cluster_mix.workload",
    ]


    if len(train_prelogs) != len(predict_prelogs):
        raise ValueError("train_prelogs and predict_prelogs must have equal lengths")

    log_dir = SCRIPT_DIR / "qdtree_logs_ss_3" / "storesales"
    log_dir.mkdir(parents=True, exist_ok=True)
    failed = False
    for train_prelog, predict_prelog in zip(train_prelogs, predict_prelogs):
        log_file = _log_file_for_workload(log_dir, train_prelog)
        print("started prelog {}, log file {}".format(train_prelog, log_file), flush=True)
        succeeded = _run_workload_to_log(directory, column, train_prelog, predict_prelog, max_files, file_offset, log_file)
        print("finished prelog {}, exit code {}, log file {}".format(train_prelog, int(not succeeded), log_file), flush=True)
        failed |= not succeeded

    if failed:
        sys.exit(1)
