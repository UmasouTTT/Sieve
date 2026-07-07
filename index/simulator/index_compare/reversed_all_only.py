import os
import re
import sys
import time

sys.path.append("../../../")
from index.gapListIndex.reversedAll import ReversedAllIndex
from param import args


DEFAULT_MAX_FILES = 10
DEFAULT_FILE_OFFSET = 0


def ensure_index_dirs():
    indexdumpdirs = [args.reversedIndexDir]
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


def build_reversed_all_index(datasetdir, column, max_files=DEFAULT_MAX_FILES, file_offset=DEFAULT_FILE_OFFSET):
    print("start building reversedAll on dataset {}, column {}, max_files {}, file_offset {}".format(datasetdir, column, max_files, file_offset), flush=True)
    reversed_all_index = ReversedAllIndex(datasetdir, [column], max_files=max_files, file_offset=file_offset)
    curtime = time.time()
    reversed_all_index.generateIndexes()
    print("reversedAll initialization time is {} s".format(time.time() - curtime), flush=True)
    return reversed_all_index


def evaluate_reversed_all(index, prelog, column):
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


def dynamic_threshold_with_train(datasetdir, column, predict_prelog, max_files=DEFAULT_MAX_FILES, file_offset=DEFAULT_FILE_OFFSET):
    ensure_index_dirs()
    print("start reversedAll experiment, dataset is {}, column is {}, prelog is {}, max_files is {}, file_offset is {}".format(datasetdir, column, predict_prelog, max_files, file_offset), flush=True)
    reversed_all_index = build_reversed_all_index(datasetdir, column, max_files=max_files, file_offset=file_offset)
    reversed_all_search_time, reversed_all_blocks = evaluate_reversed_all(reversed_all_index, predict_prelog, column)

    print("***********************************************Analysis******************************************************************************************", flush=True)
    print("for dataset {}, column {}\n, reversedAll avg blks is {}\n, search time is {}".format(datasetdir, column, reversed_all_blocks, reversed_all_search_time), flush=True)
    print("***********************************************Finish**************************************************************************************************", flush=True)

    return reversed_all_index
