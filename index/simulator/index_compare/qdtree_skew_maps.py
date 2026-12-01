from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
import sys
import time
import traceback

SCRIPT_DIR = Path(__file__).resolve().parent
PROJECT_ROOT = SCRIPT_DIR.parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from index.qdtree.qdTreeIndex import RootQdTreeIndex


def _resolve_workload_path(workload_file):
    path = Path(workload_file).expanduser()
    if not path.is_absolute():
        path = SCRIPT_DIR / path
    return path.resolve()


def _log_file_for_workload(log_dir, train_prelogfile):
    workload_path = _resolve_workload_path(train_prelogfile)
    return log_dir / f"{workload_path.parent.name}_{workload_path.stem}.log"


def _layout_directory_for_workload(datasetdir, column, train_prelogfile):
    dataset_name = Path(datasetdir).expanduser().resolve().name
    workload_name = _resolve_workload_path(train_prelogfile).stem
    return SCRIPT_DIR / "qdtree_logs_skew" / "layouts" / f"{dataset_name}_{workload_name}"


def _parse_search_range(line):
    stripped = line.strip()
    if stripped.startswith("range"):
        values = stripped.split(":", 1)[1].split(",")
        return [int(values[0]), int(values[1])]
    if stripped.startswith("point"):
        value = int(stripped.split(":", 1)[1].split(",")[0])
        return [value, value]
    return None


def _selectivity_label(line):
    parts = line.strip().split()
    if len(parts) >= 3:
        return parts[-2]
    if parts:
        return parts[-1]
    return "unknown"


def _print_segment(datasetdir, column, label, query_count, row_count, search_time):
    if query_count == 0:
        return
    query_label = label if label else "unknown"
    print(f"for dataset {datasetdir}, column {column}, test workload type {query_label}, query count {query_count}, qdtree avg rows is {row_count / query_count}, search time is {search_time / query_count}")


def _replay_workload(qdtree, prelog, column, datasetdir=None, emit_segments=False, query_type=None):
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


def evaluate_performance_by_selectivity(qdtree, prelog, column, datasetdir, query_type=None):
    return _replay_workload(qdtree, prelog, column, datasetdir=datasetdir, emit_segments=True, query_type=query_type)


def compareCurDataset(datasetdir, column, train_prelogfile, test_prelogfile, max_files=None, file_offset=0):
    train_prelog = str(train_prelogfile)
    test_prelog = str(test_prelogfile)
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
    if "cluster" in Path(test_prelog).name.lower():
        point_search_time, point_rows = evaluate_performance_by_selectivity(qdtree, test_prelog, column, datasetdir, query_type="point")
        print(f"for dataset {datasetdir}, column {column}, point test qdtree avg rows is {point_rows}, search time is {point_search_time}")
        range_search_time, range_rows = evaluate_performance_by_selectivity(qdtree, test_prelog, column, datasetdir, query_type="range")
        print(f"for dataset {datasetdir}, column {column}, range test qdtree avg rows is {range_rows}, search time is {range_search_time}")

    qdtree_search_time, qdtree_rows = evaluate_performance_by_selectivity(qdtree, test_prelog, column, datasetdir)
    print(f"for dataset {datasetdir}, column {column}, test qdtree avg rows is {qdtree_rows}, search time is {qdtree_search_time}")
    return qdtree


def _run_workload_to_log(datasetdir, column, train_prelogfile, test_prelogfile, max_files, file_offset, log_file):
    with open(log_file, "w", encoding="UTF-8") as log:
        with redirect_stdout(log), redirect_stderr(log):
            print(f"train prelog {train_prelogfile}", flush=True)
            print(f"test prelog {test_prelogfile}", flush=True)
            try:
                compareCurDataset(
                    datasetdir,
                    column,
                    train_prelogfile,
                    test_prelogfile,
                    max_files=max_files,
                    file_offset=file_offset,
                )
            except Exception:
                traceback.print_exc()
                return False
    return True


if __name__ == "__main__":
    directories = [
        "/opt/code/Sieve_Space_Allocation_my/dataset/skewed_data/maps/alpha_0/1.parquet",
        "/opt/code/Sieve_Space_Allocation_my/dataset/skewed_data/maps/alpha_0_25/1.parquet",
        "/opt/code/Sieve_Space_Allocation_my/dataset/skewed_data/maps/alpha_0_5/1.parquet",
        "/opt/code/Sieve_Space_Allocation_my/dataset/skewed_data/maps/alpha_0_75/1.parquet",
        "/opt/code/Sieve_Space_Allocation_my/dataset/skewed_data/maps/alpha_1_0/1.parquet",
        "/opt/code/Sieve_Space_Allocation_my/dataset/skewed_data/maps/alpha_1_25/1.parquet",
        "/opt/code/Sieve_Space_Allocation_my/dataset/skewed_data/maps/alpha_1_5/1.parquet",
        "/opt/code/Sieve_Space_Allocation_my/dataset/skewed_data/maps/alpha_1_75/1.parquet",
        "/opt/code/Sieve_Space_Allocation_my/dataset/skewed_data/maps/alpha_2_0/1.parquet",
        "/opt/code/Sieve_Space_Allocation_my/dataset/skewed_data/maps/alpha_2_5/1.parquet",
        "/opt/code/Sieve_Space_Allocation_my/dataset/skewed_data/maps/alpha_3_0/1.parquet",

        "/opt/code/Sieve_Space_Allocation_my/dataset/skewed_data/maps/alpha_0/1.parquet",
        "/opt/code/Sieve_Space_Allocation_my/dataset/skewed_data/maps/alpha_0_25/1.parquet",
        "/opt/code/Sieve_Space_Allocation_my/dataset/skewed_data/maps/alpha_0_5/1.parquet",
        "/opt/code/Sieve_Space_Allocation_my/dataset/skewed_data/maps/alpha_0_75/1.parquet",
        "/opt/code/Sieve_Space_Allocation_my/dataset/skewed_data/maps/alpha_1_0/1.parquet",
        "/opt/code/Sieve_Space_Allocation_my/dataset/skewed_data/maps/alpha_1_25/1.parquet",
        "/opt/code/Sieve_Space_Allocation_my/dataset/skewed_data/maps/alpha_1_5/1.parquet",
        "/opt/code/Sieve_Space_Allocation_my/dataset/skewed_data/maps/alpha_1_75/1.parquet",
        "/opt/code/Sieve_Space_Allocation_my/dataset/skewed_data/maps/alpha_2_0/1.parquet",
        "/opt/code/Sieve_Space_Allocation_my/dataset/skewed_data/maps/alpha_2_5/1.parquet",
        "/opt/code/Sieve_Space_Allocation_my/dataset/skewed_data/maps/alpha_3_0/1.parquet",
    ]
    column = "key"
    max_files = 1
    file_offset = 0

    train_prelogs = [
        "/opt/code/Sieve_Space_Allocation_my/dataset/workloads_skew/maps/alpha_0/uniform_point_train",
        "/opt/code/Sieve_Space_Allocation_my/dataset/workloads_skew/maps/alpha_0_25/uniform_point_train",
        "/opt/code/Sieve_Space_Allocation_my/dataset/workloads_skew/maps/alpha_0_5/uniform_point_train",
        "/opt/code/Sieve_Space_Allocation_my/dataset/workloads_skew/maps/alpha_0_75/uniform_point_train",
        "/opt/code/Sieve_Space_Allocation_my/dataset/workloads_skew/maps/alpha_1_0/uniform_point_train",
        "/opt/code/Sieve_Space_Allocation_my/dataset/workloads_skew/maps/alpha_1_25/uniform_point_train",
        "/opt/code/Sieve_Space_Allocation_my/dataset/workloads_skew/maps/alpha_1_5/uniform_point_train",
        "/opt/code/Sieve_Space_Allocation_my/dataset/workloads_skew/maps/alpha_1_75/uniform_point_train",
        "/opt/code/Sieve_Space_Allocation_my/dataset/workloads_skew/maps/alpha_2_0/uniform_point_train",
        "/opt/code/Sieve_Space_Allocation_my/dataset/workloads_skew/maps/alpha_2_5/uniform_point_train",
        "/opt/code/Sieve_Space_Allocation_my/dataset/workloads_skew/maps/alpha_3_0/uniform_point_train",

        "/opt/code/Sieve_Space_Allocation_my/dataset/workloads_skew/maps/alpha_0/uniform_range_train",
        "/opt/code/Sieve_Space_Allocation_my/dataset/workloads_skew/maps/alpha_0_25/uniform_range_train",
        "/opt/code/Sieve_Space_Allocation_my/dataset/workloads_skew/maps/alpha_0_5/uniform_range_train",
        "/opt/code/Sieve_Space_Allocation_my/dataset/workloads_skew/maps/alpha_0_75/uniform_range_train",
        "/opt/code/Sieve_Space_Allocation_my/dataset/workloads_skew/maps/alpha_1_0/uniform_range_train",
        "/opt/code/Sieve_Space_Allocation_my/dataset/workloads_skew/maps/alpha_1_25/uniform_range_train",
        "/opt/code/Sieve_Space_Allocation_my/dataset/workloads_skew/maps/alpha_1_5/uniform_range_train",
        "/opt/code/Sieve_Space_Allocation_my/dataset/workloads_skew/maps/alpha_1_75/uniform_range_train",
        "/opt/code/Sieve_Space_Allocation_my/dataset/workloads_skew/maps/alpha_2_0/uniform_range_train",
        "/opt/code/Sieve_Space_Allocation_my/dataset/workloads_skew/maps/alpha_2_5/uniform_range_train",
        "/opt/code/Sieve_Space_Allocation_my/dataset/workloads_skew/maps/alpha_3_0/uniform_range_train",
    ]

    predict_prelogs = [
        "/opt/code/Sieve_Space_Allocation_my/dataset/workloads_skew/maps/alpha_0/uniform_point_test",
        "/opt/code/Sieve_Space_Allocation_my/dataset/workloads_skew/maps/alpha_0_25/uniform_point_test",
        "/opt/code/Sieve_Space_Allocation_my/dataset/workloads_skew/maps/alpha_0_5/uniform_point_test",
        "/opt/code/Sieve_Space_Allocation_my/dataset/workloads_skew/maps/alpha_0_75/uniform_point_test",
        "/opt/code/Sieve_Space_Allocation_my/dataset/workloads_skew/maps/alpha_1_0/uniform_point_test",
        "/opt/code/Sieve_Space_Allocation_my/dataset/workloads_skew/maps/alpha_1_25/uniform_point_test",
        "/opt/code/Sieve_Space_Allocation_my/dataset/workloads_skew/maps/alpha_1_5/uniform_point_test",
        "/opt/code/Sieve_Space_Allocation_my/dataset/workloads_skew/maps/alpha_1_75/uniform_point_test",
        "/opt/code/Sieve_Space_Allocation_my/dataset/workloads_skew/maps/alpha_2_0/uniform_point_test",
        "/opt/code/Sieve_Space_Allocation_my/dataset/workloads_skew/maps/alpha_2_5/uniform_point_test",
        "/opt/code/Sieve_Space_Allocation_my/dataset/workloads_skew/maps/alpha_3_0/uniform_point_test",

        "/opt/code/Sieve_Space_Allocation_my/dataset/workloads_skew/maps/alpha_0/uniform_range_test",
        "/opt/code/Sieve_Space_Allocation_my/dataset/workloads_skew/maps/alpha_0_25/uniform_range_test",
        "/opt/code/Sieve_Space_Allocation_my/dataset/workloads_skew/maps/alpha_0_5/uniform_range_test",
        "/opt/code/Sieve_Space_Allocation_my/dataset/workloads_skew/maps/alpha_0_75/uniform_range_test",
        "/opt/code/Sieve_Space_Allocation_my/dataset/workloads_skew/maps/alpha_1_0/uniform_range_test",
        "/opt/code/Sieve_Space_Allocation_my/dataset/workloads_skew/maps/alpha_1_25/uniform_range_test",
        "/opt/code/Sieve_Space_Allocation_my/dataset/workloads_skew/maps/alpha_1_5/uniform_range_test",
        "/opt/code/Sieve_Space_Allocation_my/dataset/workloads_skew/maps/alpha_1_75/uniform_range_test",
        "/opt/code/Sieve_Space_Allocation_my/dataset/workloads_skew/maps/alpha_2_0/uniform_range_test",
        "/opt/code/Sieve_Space_Allocation_my/dataset/workloads_skew/maps/alpha_2_5/uniform_range_test",
        "/opt/code/Sieve_Space_Allocation_my/dataset/workloads_skew/maps/alpha_3_0/uniform_range_test",
    ]

    if not len(directories) == len(train_prelogs) == len(predict_prelogs):
        raise ValueError("directories, train_prelogs, and predict_prelogs must have equal lengths")

    log_dir = SCRIPT_DIR / "qdtree_logs_skew" / "maps"
    log_dir.mkdir(parents=True, exist_ok=True)
    failed = False
    for directory, train_prelog, predict_prelog in zip(directories, train_prelogs, predict_prelogs):
        log_file = _log_file_for_workload(log_dir, train_prelog)
        print(f"started prelog {train_prelog} log file {log_file}", flush=True)
        succeeded = _run_workload_to_log(
            directory,
            column,
            train_prelog,
            predict_prelog,
            max_files,
            file_offset,
            log_file,
        )
        print(f"finished prelog {train_prelog} exit code {int(not succeeded)} log file {log_file}", flush=True)
        failed |= not succeeded

    if failed:
        sys.exit(1)
