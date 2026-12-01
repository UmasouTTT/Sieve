"""Qd-tree-only prelog 实验入口。"""

from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
import sys
import time
import traceback

sys.path.append("../../../")

from index.qdtree.qdTreeIndex import RootQdTreeIndex

SCRIPT_DIR = Path(__file__).resolve().parent


def _resolve_workload_path(workload_file):
    """相对路径按当前脚本目录解析，绝对路径保持不变。"""
    path = Path(workload_file).expanduser()
    if not path.is_absolute():
        path = SCRIPT_DIR / path
    return path.resolve()


def _log_file_for_workload(log_dir, train_prelogfile):
    return log_dir / f"{_resolve_workload_path(train_prelogfile).stem}.log"


def _layout_directory_for_workload(datasetdir, column, train_prelogfile):
    dataset_name = Path(datasetdir).expanduser().resolve().name
    workload_name = _resolve_workload_path(train_prelogfile).stem
    return SCRIPT_DIR / "qdtree_logs_1TB_2" / "layouts" / f"{dataset_name}_{column}_{workload_name}"


def _run_workload_to_log(datasetdir, column, train_prelogfile, test_prelogfile, log_file):
    with open(log_file, "w", encoding="UTF-8") as log:
        with redirect_stdout(log), redirect_stderr(log):
            print(f"train prelog {train_prelogfile}", flush=True)
            print(f"test prelog {test_prelogfile}", flush=True)
            try:
                compareCurDataset(datasetdir, column, train_prelogfile, test_prelogfile)
            except Exception:
                traceback.print_exc()
                return False
    return True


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
    print(f"for dataset {datasetdir}, column {column}, test workload type {query_label}, query count {query_count}, qdtree avg rows is {row_count / query_count}, search time is {search_time / query_count}")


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


def evaluate_performance(qdtree, prelog, column):
    """重放 workload，返回 Qd-tree 的平均查询时间和平均访问数据行数。"""
    return _replay_workload(qdtree, prelog, column)


def evaluate_performance_by_selectivity(qdtree, prelog, column, datasetdir):
    """按 selectivity 分段输出 Qd-tree 指标，并返回整体平均指标。"""
    return _replay_workload(qdtree, prelog, column, datasetdir=datasetdir, emit_segments=True)


def compareCurDataset(datasetdir, column, train_prelogfile, test_prelogfile):
    """使用训练 workload 文件构建 Qd-tree，并按测试 workload 的 selectivity 分段输出结果。"""
    train_prelog = str(_resolve_workload_path(train_prelogfile))
    test_prelog = str(_resolve_workload_path(test_prelogfile))
    layout_directory = _layout_directory_for_workload(datasetdir, column, train_prelogfile)
    print(f"qdtree layout directory {layout_directory}", flush=True)
    qdtree = RootQdTreeIndex(datasetdir, [column], train_prelog, 50000, 1, output_directory=layout_directory, overwrite=True)
    curtime = time.time()
    qdtree.generateIndexes()
    print(f"qdtree initialization time is {time.time() - curtime} s")

    qdtree_search_time, qdtree_rows = evaluate_performance_by_selectivity(qdtree, test_prelog, column, datasetdir)
    print(f"for dataset {datasetdir}, column {column}, test qdtree avg rows is {qdtree_rows}, search time is {qdtree_search_time}")
    return qdtree


if __name__ == "__main__":
    directorys = [
        "/mydata/bigdata/data/StoreSales/",
        "/mydata/bigdata/data/Wikipedia/",
        "/mydata/bigdata/data/Maps/",
    ]
    columns = [
        "ss_ticket_number",
        "pagecount",
        "lon"
        ]
    train_prelogs = [
        "./prelogs/generated_one_tenth/store_sales.workload",
        "./prelogs/generated_one_tenth/wiki.workload",
        "./prelogs/generated_one_tenth/maps.workload",
    ]
    test_prelogs = [
        "./prelogs/store_sales_100.workload",
        "./prelogs/wiki.workload",
        "./prelogs/maps.workload",
    ]

    log_dir = SCRIPT_DIR / "qdtree_logs_1TB_2" / "prelog"
    log_dir.mkdir(parents=True, exist_ok=True)
    failed = False
    for directory, column, train_prelog, test_prelog in zip(directorys, columns, train_prelogs, test_prelogs):
        log_file = _log_file_for_workload(log_dir, train_prelog)
        print(f"started prelog {train_prelog} log file {log_file}", flush=True)
        succeeded = _run_workload_to_log(directory, column, train_prelog, test_prelog, log_file)
        print(f"finished prelog {train_prelog} exit code {int(not succeeded)} log file {log_file}", flush=True)
        failed |= not succeeded

    if failed:
        sys.exit(1)
