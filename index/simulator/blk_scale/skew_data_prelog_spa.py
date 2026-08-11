# 用于VLDB的补充实验，改变block size查看效果，本脚本主要用于：重写parquet，并测试
import sys
from pathlib import Path

import pyarrow.parquet as pp

SCRIPT_DIR = Path(__file__).resolve().parent
PROJECT_ROOT = SCRIPT_DIR.parents[2]
sys.path.append(str(PROJECT_ROOT))

from index.simulator.index_compare.workload_aware_compare_spa import build_spa
from workload.generate_adaptive_workload import *


def compare(parquetdir, column, train_workload, test_workload, max_index_bytes, file_offset):
    spa = build_spa(
        str(parquetdir),
        column,
        max_files=1,
        file_offset=file_offset,
        max_index_bytes=max_index_bytes,
    )
    spa.warmup_from_workload(str(test_workload), column)
    total_row_groups = sum(pp.ParquetFile(path).num_row_groups for path in spa.files)

    def print_metrics(selectivity, block_count, query_count):
        avg_blks = block_count / query_count
        scan_ratio = avg_blks / total_row_groups
        print(f"for {selectivity}, total row groups is {total_row_groups}")
        print(f"spa avg blks is {avg_blks}, scan ratio is {scan_ratio}")

    search_blks = 0
    search_exp_num, curselect = 0, ""
    with open(test_workload, "r", encoding="UTF-8") as f:
        for line in f:
            if "selectivity" in line:
                if search_exp_num != 0:
                    print_metrics(curselect, search_blks, search_exp_num)
                    search_blks = 0
                    search_exp_num = 0
                curselect = line.strip()
            elif "range" in line or "point" in line:
                tempv = line.strip().split(":")[1]
                if "range" in line:
                    searchrange = [int(tempv.split(",")[0]), int(tempv.split(",")[1])]
                else:
                    searchrange = [int(tempv), int(tempv)]
                search_exp_num += 1
                spa_ans = spa.range_search_readonly(searchrange, column)
                search_blks += len(spa_ans)
    if search_exp_num != 0:
        print_metrics(curselect, search_blks, search_exp_num)


if __name__ == "__main__":
    data_directory = PROJECT_ROOT / "dataset/skewed_data_Maps1"
    workload_directory = SCRIPT_DIR / "maps"
    column = "lon"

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
    
    spa_size_point = [2562053962, 2505823326, 2312690186, 1856290041, 906824571, 180683035, 39143756, 20533043, 17401916, 16638610, 139664]
    spa_size_range = [2562054303, 2505822545, 2312689371, 1856289748, 906824101, 180683841, 39141547, 20534666, 17499838, 16635570, 139664]
    spa_size_point = [size / 0.62 * 2 for size in spa_size_point]
    spa_size_range = [size / 0.62 * 2 for size in spa_size_range]
    workload_configs = [
        ("uniform_point", spa_size_point),
        ("uniform_range", spa_size_range),
    ]
    originfiles = [data_directory / parquet_file for parquet_file in parquet_files]
    print(f"found {len(originfiles)} parquet files in {data_directory}", flush=True)
    for file_offset, originfile in enumerate(originfiles):
        if not originfile.is_file():
            raise FileNotFoundError(f"parquet file not found: {originfile}")
        workload_name = "alpha_0_0" if originfile.stem == "alpha_0" else originfile.stem
        for workload_index, (workload_type, spa_sizes) in enumerate(workload_configs, start=1):
            train_workload = workload_directory / workload_name / f"{workload_type}_train"
            test_workload = workload_directory / workload_name / f"{workload_type}_test"
            if not train_workload.is_file() or not test_workload.is_file():
                raise FileNotFoundError(f"workload files not found: {train_workload}, {test_workload}")
            max_index_bytes = spa_sizes[file_offset]
            print(
                f"processing file {file_offset + 1}/{len(originfiles)}, workload {workload_index}/{len(workload_configs)}: {originfile}, {workload_type}, max_index_bytes={max_index_bytes}",
                flush=True,
            )
            compare(
                data_directory,
                column,
                train_workload,
                test_workload,
                max_index_bytes,
                file_offset,
            )
