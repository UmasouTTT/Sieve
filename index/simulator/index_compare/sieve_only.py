import os
import re
import sys
import time

sys.path.append("../../../")
from index.learnedIndexDemo.IndexOnTheLake import *


SIEVE_CONFIGS = {
    "sieve-0.1": 1000,
    "sieve-1": 10000,
    "sieve-10": 100000,
}

DEFAULT_A = 0.1
DEFAULT_SEGMENT_ERROR = 70000
DEFAULT_MAX_FILES = 10
DEFAULT_FILE_OFFSET = 0


def ensure_index_dirs():
    indexdumpdirs = [args.minmaxIndexDir, args.learnedIndexDir]
    for indexdumpdir in indexdumpdirs:
        if not os.path.exists(indexdumpdir):
            os.makedirs(indexdumpdir)


def parse_query(line):
    stripped = line.strip()
    if stripped.startswith("range:"):
        tempv = stripped.split(":", 1)[1]
        return [int(float(tempv.split(",")[0])), int(float(tempv.split(",")[1]))]
    if stripped.startswith("point:"):
        tempv = stripped.split(":", 1)[1]
        value = int(float(tempv.split(",")[0]))
        return [value, value]
    if "for search" in stripped:
        match = re.search(r"(-?\d+(?:\.\d+)?)-(-?\d+(?:\.\d+)?)", stripped)
        if match:
            return [int(float(match.group(1))), int(float(match.group(2)))]
        return None
    return None


def iter_queries(prelog):
    with open(prelog, "r", encoding="UTF-8") as f:
        for line in f:
            searchrange = parse_query(line)
            if searchrange is not None:
                yield searchrange


def build_sieve_index(datasetdir, column, sieve_name, max_files=DEFAULT_MAX_FILES, file_offset=DEFAULT_FILE_OFFSET):
    args.partition_num = SIEVE_CONFIGS[sieve_name]
    print("start building {} on dataset {}, column {}, max_files {}, file_offset {}".format(sieve_name, datasetdir, column, max_files, file_offset), flush=True)
    sieve_index = RootLakeIndex(datasetdir, [column], max_files=max_files, file_offset=file_offset)
    curtime = time.time()
    sieve_index.generateIndexes(sieve_name)
    print("{} initialization time is {} s".format(sieve_name, time.time() - curtime), flush=True)
    return sieve_index


def evaluate_sieve(index, prelog, column):
    print("start evaluating prelog {}".format(prelog), flush=True)
    total_blocks = 0
    exp_num = 0
    search_time = 0
    for searchrange in iter_queries(prelog):
        exp_num += 1
        curtime = time.time()
        result = index.range_search(searchrange, column)
        search_time += time.time() - curtime
        total_blocks += len(result)
    if exp_num == 0:
        print("finish evaluating prelog {}, query num is 0".format(prelog), flush=True)
        return 0, 0
    print("finish evaluating prelog {}, query num is {}".format(prelog, exp_num), flush=True)
    return search_time / exp_num, total_blocks / exp_num


def dynamic_threshold_with_train(datasetdir, column, predict_prelog, a=DEFAULT_A, segment_error=DEFAULT_SEGMENT_ERROR, max_files=DEFAULT_MAX_FILES, file_offset=DEFAULT_FILE_OFFSET):
    ensure_index_dirs()
    args.segment_error = segment_error
    args.partition_change_threshold = a
    print("start sieve experiment, dataset is {}, column is {}, prelog is {}, a is {}, segment_error is {}, max_files is {}, file_offset is {}".format(datasetdir, column, predict_prelog, a, segment_error, max_files, file_offset), flush=True)
    sieve_0 = build_sieve_index(datasetdir, column, "sieve-0.1", max_files=max_files, file_offset=file_offset)
    sieve0_search_time, sieve0_blocks = evaluate_sieve(sieve_0, predict_prelog, column)

    sieve_1 = build_sieve_index(datasetdir, column, "sieve-1", max_files=max_files, file_offset=file_offset)
    sieve1_search_time, sieve1_blocks = evaluate_sieve(sieve_1, predict_prelog, column)

    sieve_10 = build_sieve_index(datasetdir, column, "sieve-10", max_files=max_files, file_offset=file_offset)
    sieve10_search_time, sieve10_blocks = evaluate_sieve(sieve_10, predict_prelog, column)

    origin_blocks = [sieve0_blocks, sieve1_blocks, sieve10_blocks]
    origin_search_times = [sieve0_search_time, sieve1_search_time, sieve10_search_time]

    print("***********************************************Analysis******************************************************************************************", flush=True)
    print("for dataset {}, column {}\n, sieve0.1-sieve1-sieve10 avg blks is {}\n, search time is {}".format(datasetdir, column, origin_blocks, origin_search_times), flush=True)
    print("***********************************************Finish**************************************************************************************************", flush=True)

    return sieve_0, sieve_1, sieve_10
