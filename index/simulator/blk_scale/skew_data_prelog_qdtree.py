import sys
import time
from pathlib import Path

sys.path.append("../../..")
from index.qdtree.qdTreeIndex import RootQdTreeIndex

SCRIPT_DIR = Path(__file__).resolve().parent


def _resolve_workload_path(workload_file):
    path = Path(workload_file).expanduser()
    if not path.is_absolute():
        path = SCRIPT_DIR / path
    return path.resolve()


def _layout_directory_for_workload(parquetdir, column, train_prelogfile, record_num_per_block):
    dataset_name = Path(parquetdir).expanduser().resolve().name
    workload_name = _resolve_workload_path(train_prelogfile).stem
    return SCRIPT_DIR / "qdtree_logs_skew_data" / "layouts" / f"{dataset_name}_{workload_name}"


def _parse_search_range(line):
    stripped = line.strip()
    if stripped.startswith("range"):
        values = stripped.split(":", 1)[1].split(",")
        return [int(float(values[0])), int(float(values[1]))]
    if stripped.startswith("point"):
        value = int(float(stripped.split(":", 1)[1].split(",")[0]))
        return [value, value]
    return None


def _selectivity_label(line):
    parts = line.strip().split()
    if len(parts) >= 3:
        return parts[-2]
    if parts:
        return parts[-1]
    return "unknown"


def _print_segment(parquetdir, column, record_num_per_block, label, query_count, row_count, search_time):
    if query_count == 0:
        return
    query_label = label if label else "unknown"
    print(f"for dataset {parquetdir}, column {column}, block size {record_num_per_block}, test workload type {query_label}, query count {query_count}, qdtree avg rows is {row_count / query_count}, search time is {search_time / query_count}")


def evaluate_performance_by_selectivity(qdtree, prelog, column, parquetdir, record_num_per_block):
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
                _print_segment(parquetdir, column, record_num_per_block, current_selectivity, segment_queries, segment_rows, segment_time)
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
            total_rows += qdtreeans
            total_time += elapsed
            total_queries += 1
            segment_rows += qdtreeans
            segment_time += elapsed
            segment_queries += 1

    _print_segment(parquetdir, column, record_num_per_block, current_selectivity, segment_queries, segment_rows, segment_time)
    if total_queries == 0:
        return 0, 0
    return total_time / total_queries, total_rows / total_queries


def compare(parquetdir, column, record_num_per_block, train_prelogfile, test_prelogfile):
    train_prelog = str(_resolve_workload_path(train_prelogfile))
    test_prelog = str(_resolve_workload_path(test_prelogfile))
    layout_directory = _layout_directory_for_workload(parquetdir, column, train_prelogfile, record_num_per_block)
    print(f"qdtree block size {record_num_per_block}, layout directory {layout_directory}", flush=True)
    qdtree = RootQdTreeIndex(
        parquetdir,
        [column],
        train_prelog,
        min_block_size=record_num_per_block,
        interval_extension=1,
        output_directory=layout_directory,
        overwrite=True,
    )
    curtime = time.time()
    qdtree.generateIndexes()
    print(f"qdtree block size {record_num_per_block}, initialization time is {time.time() - curtime} s")
    qdtree_search_time, qdtree_rows = evaluate_performance_by_selectivity(
        qdtree,
        test_prelog,
        column,
        parquetdir,
        record_num_per_block,
    )
    print(f"for dataset {parquetdir}, column {column}, block size {record_num_per_block}, test qdtree avg rows is {qdtree_rows}, search time is {qdtree_search_time}")
    return qdtree


if __name__ == "__main__":
    data_directory = (SCRIPT_DIR / "../../../dataset/skewed_data_Maps1").resolve()
    workload_directory = SCRIPT_DIR / "maps"
    column = "lon"
    
    recordperblock = 50000
    parquet_files = [
        "alpha_0.parquet",
        "alpha_0_25.parquet",
        "alpha_0_5.parquet",
        "alpha_0_75.parquet",
        "alpha_1_0.parquet",
        "alpha_1_25.parquet",
        "alpha_1_5.parquet",
        "alpha_1_75.parquet",
        "alpha_2_0.parquet",
        "alpha_2_5.parquet",
        "alpha_3_0.parquet",
    ]
    workload_types = ["uniform_point", "uniform_range", "uniform_mix"]
    originfiles = [data_directory / parquet_file for parquet_file in parquet_files]
    print(f"found {len(originfiles)} parquet files in {data_directory}", flush=True)
    for file_index, originfile in enumerate(originfiles, start=1):
        workload_name = "alpha_0_0" if originfile.stem == "alpha_0" else originfile.stem
        for workload_index, workload_type in enumerate(workload_types, start=1):
            train_workload = workload_directory / workload_name / f"{workload_type}_train"
            test_workload = workload_directory / workload_name / f"{workload_type}_test"
            print(f"processing file {file_index}/{len(originfiles)}, workload {workload_index}/{len(workload_types)}: {originfile}, {workload_type}", flush=True)
            compare(str(originfile), column, recordperblock, str(train_workload), str(test_workload))
