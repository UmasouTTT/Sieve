# 用于VLDB的补充实验，改变block size查看效果，本脚本主要用于：重写parquet，并测试
import os
import sys

import pyarrow.parquet as pp

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
PROJECT_ROOT = os.path.abspath(os.path.join(SCRIPT_DIR, "../../.."))
sys.path.append(PROJECT_ROOT)
from param import args
from index.learnedIndexDemo.IndexOnTheLake import RootLakeIndex
from index.simulator.index_compare.workload_aware_compare_spa import build_spa
from workload.generate_adaptive_workload import *

def transfile(originfile, writedir, dstblksize):
    # dstblksize指的是每个行组内的数据的条数，1万、5万、10万、20万
    if not os.path.exists(writedir):
        os.makedirs(writedir)
    _table = pp.read_table(originfile)
    pp.write_table(_table, writedir + str(dstblksize) + ".parquet", row_group_size=dstblksize)

def compare(parquetdir, column, recordNumPerBlock, error, train_workload, test_workload, max_index_bytes):
    args.segment_error = error
    if recordNumPerBlock == 1e4:
        args.partition_num = 200 * 2
        args.num_of_intervals = 200 * 2
    elif recordNumPerBlock == 5e4:
        args.partition_num = 1000 * 2
        args.num_of_intervals = 1000 * 2
    elif recordNumPerBlock == 1e5:
        args.partition_num = 2000 * 2
        args.num_of_intervals = 2000 * 2
    else:
        args.partition_num = 2000 * 2
        args.num_of_intervals = 2000 * 2
    sieve_0 = RootLakeIndex(parquetdir, [column])
    sieve_0.generateIndexes()
    spa = build_spa(parquetdir, column, max_index_bytes=max_index_bytes)
    spa.warmup_from_workload(train_workload, column)
    parquet_files = [
        os.path.join(parquetdir, filename)
        for filename in os.listdir(parquetdir)
        if filename.endswith(".parquet")
    ]
    total_row_groups = sum(pp.ParquetFile(path).num_row_groups for path in parquet_files)

    def print_metrics(selectivity, block_counts, query_count):
        avg_blks = [v / query_count for v in block_counts]
        scan_ratios = [v / total_row_groups for v in avg_blks]
        print(f"for {selectivity}, total row groups is {total_row_groups}")
        print(f"sieve avg blks is {avg_blks[0]}, scan ratio is {scan_ratios[0]}")
        print(f"spa avg blks is {avg_blks[1]}, scan ratio is {scan_ratios[1]}")

    f = open(test_workload, "r+", encoding="UTF-8")
    search_blks = [0, 0]
    search_exp_num, curselect = 0, ""
    for line in f:
        if "selectivity" in line:
            if search_exp_num != 0:
                print_metrics(curselect, search_blks, search_exp_num)
                search_blks = [0, 0]
                search_exp_num = 0
            curselect = line.strip()
        elif "range" in line or "point" in line:
            tempv = line.strip().split(":")[1]
            if "range" in line:
                searchrange = [int(tempv.split(",")[0]), int(tempv.split(",")[1])]
            else:
                searchrange = [int(tempv), int(tempv)]
            search_exp_num += 1

            # sieve-0.1查询
            sieve_0_ans = sieve_0.range_search(searchrange, column)
            search_blks[0] += len(sieve_0_ans)
            spa_ans = spa.range_search_readonly(searchrange, column)
            search_blks[1] += len(spa_ans)
    if search_exp_num != 0:
        print_metrics(curselect, search_blks, search_exp_num)
    f.close()
    
def genworkload(parquetdir, column, logname):
    workload = WorkLoad(parquetdir, 123)
    workload.init(column)
    _points = workload.genseries_point(500, 0.5)
    _ranges = workload.genseries_range(0.00001, 200)
    _points = workload.random.sample(_points, len(_points) // 10)
    _ranges = workload.random.sample(_ranges, len(_ranges) // 10)
    
    wf = open(logname, "w+", encoding="UTF-8")
    wf.write("selectivity 1e-05\n")
    for _range in _ranges:
        wf.write("range:{},{}\n".format(_range[0], _range[1]))
    wf.write("selectivity point\n")
    for _point in _points:
        wf.write("point:{}\n".format(_point))
    wf.close()

if __name__=="__main__":
    originfile = "/mydata/bigdata/data/Maps/1.parquet"
    column = "lon"
    error = 70000
    # genworkload("../../../dataset/diffblock/lon/recordperblock50000/", column, "train_diffblkpre.workload")
    test_workload = os.path.join(SCRIPT_DIR, "diffblkpre.workload")
    train_workload = os.path.join(SCRIPT_DIR, "train_diffblkpre.workload")
    spa_size = [20013700, 20002700, 20002850, 13351133.25, 9999200]
    spa_size = [size / 0.62 * 2 for size in spa_size]
    for v, max_index_bytes in zip([1e4, 5e4, 1e5, 15e4, 2e5], spa_size):
        recordperblock = int(v)
        writedir = os.path.join(PROJECT_ROOT, f"dataset/diffblock/{column}/recordperblock{recordperblock}/")
        # transfile(originfile, writedir, recordperblock)
        compare(writedir, column, recordperblock, error, train_workload, test_workload, max_index_bytes)
