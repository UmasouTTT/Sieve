"""Qd-tree-only workload-aware 实验入口。

Qd-tree 使用 train prelog 学习 workload-aware 值域分区，再在 predict prelog
上重放查询。该脚本只保留 Qd-tree 构建、查询计时和返回数据行数统计。
"""

import sys
import time

sys.path.append("../../../")

from param import args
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
    query_label = "{} rangesearch".format(label) if label else "all queries"
    print("for dataset {}, column {}, {}, qdtree avg rows is {}, search time is {}".format(datasetdir, column, query_label, row_count / query_count, search_time / query_count))


def _replay_workload(qdtree, prelog, column, datasetdir=None, emit_segments=False):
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
            if "selectivity" in line:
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

            curtime = time.time()
            qdtreeans = qdtree.range_search(searchrange, column)
            elapsed = time.time() - curtime

            result_size = len(qdtreeans)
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


def evaluate_performance(qdtree, prelog, column):
    """重放 workload，返回 Qd-tree 的平均查询时间和平均访问数据行数。"""
    return _replay_workload(qdtree, prelog, column)


def evaluate_performance_by_selectivity(qdtree, prelog, column, datasetdir):
    """按 selectivity 分段输出 Qd-tree 指标，并返回整体平均指标。"""
    return _replay_workload(qdtree, prelog, column, datasetdir=datasetdir, emit_segments=True)


def compareCurDataset_with_train(datasetdir, column, train_prelog, predict_prelog):
    """用 train workload 构建 Qd-tree，用 predict workload 评测。"""
    qdtree = RootQdTreeIndex(datasetdir, [column], train_prelog, args.row_group_size, args.qdtree_interval_extension)
    curtime = time.time()
    qdtree.generateIndexes()
    print("qdtree initialization time is {} s".format(time.time() - curtime))

    qdtree_search_time, qdtree_rows = evaluate_performance_by_selectivity(qdtree, predict_prelog, column, datasetdir)
    total_rows = qdtree.column_record_counts.get(column, 0)
    qdtree_rows_ratio = qdtree_rows / total_rows if total_rows else 0
    print("for dataset {}, column {}, qdtree avg rows is {}, avg rows ratio is {}, search time is {}".format(datasetdir, column, qdtree_rows, qdtree_rows_ratio, qdtree_search_time))
    return qdtree


def compareCurDataset(datasetdir, column, prelogfile):
    """用同一份 prelog 构建并评测 Qd-tree。"""
    qdtree = RootQdTreeIndex(datasetdir, [column], prelogfile, args.row_group_size, args.qdtree_interval_extension)
    curtime = time.time()
    qdtree.generateIndexes()
    print("qdtree initialization time is {} s".format(time.time() - curtime))

    qdtree_search_time, qdtree_rows = evaluate_performance_by_selectivity(qdtree, prelogfile, column, datasetdir)
    print("for dataset {}, column {}, qdtree avg rows is {}, search time is {}".format(datasetdir, column, qdtree_rows, qdtree_search_time))
    return qdtree


if __name__ == "__main__":
    directorys = [
        "/mydata/data_100/StoreSales/",
        "/mydata/data_100/Wikipedia/",
        "/mydata/data_100/Maps/",
        "/mydata/data_100/StoreSales/",
        "/mydata/data_100/Wikipedia/",
        "/mydata/data_100/Maps/",
    ]

    columns = [
        "ss_ticket_number",
        "pagecount",
        "lon",
        "ss_ticket_number",
        "pagecount",
        "lon",
    ]

    train_prelogs = [
        "./prelogs/100GB/cluster/mix/with_predict/train/storesales_cluster_mix.workload",
        "./prelogs/100GB/cluster/mix/with_predict/train/wiki_cluster_mix.workload",
        "./prelogs/100GB/cluster/mix/with_predict/train/maps_cluster_mix.workload",
        "./prelogs/100GB/uniform/mix/with_predict/train/storesales_uniform_mix.workload",
        "./prelogs/100GB/uniform/mix/with_predict/train/wiki_uniform_mix.workload",
        "./prelogs/100GB/uniform/mix/with_predict/train/maps_uniform_mix.workload",
    ]

    predict_prelogs = [
        "./prelogs/100GB/cluster/mix/with_predict/predict/storesales_cluster_mix.workload",
        "./prelogs/100GB/cluster/mix/with_predict/predict/wiki_cluster_mix.workload",
        "./prelogs/100GB/cluster/mix/with_predict/predict/maps_cluster_mix.workload",
        "./prelogs/100GB/uniform/mix/with_predict/predict/storesales_uniform_mix.workload",
        "./prelogs/100GB/uniform/mix/with_predict/predict/wiki_uniform_mix.workload",
        "./prelogs/100GB/uniform/mix/with_predict/predict/maps_uniform_mix.workload",
    ]

    for datasetdir, column, train_prelog, predict_prelog in zip(directorys, columns, train_prelogs, predict_prelogs):
        print("test on prelog {}".format(train_prelog))
        compareCurDataset_with_train(datasetdir, column, train_prelog, predict_prelog)
