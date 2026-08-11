# 从openstreet里面获取数据，然后变成连续的不中断的数据，再映射回去
import os
import random
import sys
import time
import pyarrow.parquet as pp
import pyarrow as pa

sys.path.append("../../../")
from index.learnedIndexDemo.IndexOnTheLake import RootLakeIndex
from workload.generate_adaptive_workload import *
from index.simulator.index_compare.workload_aware_compare_spa import build_spa

def getCurdensFile(originfile, column_name, gapsize, writedir):
    table = pp.ParquetFile(originfile)
    num_of_row_groups = table.num_row_groups
    recordset = set()
    for row_group_index in range(num_of_row_groups):
        row_group_contents = table.read_row_group(row_group_index, columns=[column_name])
        for record in row_group_contents.column(column_name):
            recordValue = int(str(record))
            recordset.add(recordValue)
    recordlist = list(recordset)
    recordlist.sort()
    # 目前recordlist是排序好的原的数组，维护一个原数据->排序编号的map
    recordindexmap = {}
    for i in range(len(recordlist)):
        recordindexmap[recordlist[i]] = i
    ids, lons, ya = [], [], gapsize
    curid = 0
    for row_group_index in range(num_of_row_groups):
        row_group_contents = table.read_row_group(row_group_index, columns=[column_name])
        for record in row_group_contents.column(column_name):
            curindex = recordindexmap[int(str(record))]
            if gapsize >= 10:
                ya = random.randint(int(gapsize * 0.5), int(gapsize * 1.5) - 1)
            newlon = curindex * ya
            ids.append(curid)
            lons.append(newlon)
            curid += 1
    schema = pa.schema([
        ('id', pa.int64()),
        ('lon', pa.int64())
    ])
    batch = pa.RecordBatch.from_arrays([pa.array(ids, pa.int64()),
                                        pa.array(lons, pa.int64())],
                                       schema=schema)
    table = pa.Table.from_batches([batch])
    pp.write_table(table, '{}sparseworstdata.parquet'.format(writedir), row_group_size=50000)

def compare(parquetdir, column, train_workload, max_index_bytes):
    # learnedIndex = RootLakeIndex(parquetdir, [column])
    # learnedIndex.generateIndexes()
    spa = build_spa(parquetdir, column, max_index_bytes=max_index_bytes)
    spa.warmup_from_workload(train_workload, column)
    expnum = 0
    search_time = 0
    blk_num = 0
    with open("sparseworstpre.workload", "r+", encoding="UTF-8") as f:
        for line in f:
            expnum += 1
            _point = int(line.strip().split(":")[1])
            _range = [_point, _point]
            curtime = time.time()
            # learnedRowGroups = learnedIndex.range_search(_range, column)
            spa_ans = spa.range_search_readonly(_range, column)
            search_time += time.time() - curtime
            # blk_num += len(learnedRowGroups)
            blk_num += len(spa_ans)
    print("sieve avg blk num is {}, avg search time is {}".format(
        blk_num / expnum, search_time / expnum
    ))
    
def genpointworkload(parquetdir, column):
    workload = WorkLoad(parquetdir, 123)
    workload.init(column)
    _points = workload.genseries_point(500)
    _points = workload.random.sample(_points, len(_points) // 10)
    wf = open("train_sparseworst.workload", "w+", encoding="UTF-8")
    for _point in _points:
        wf.write("point:{}\n".format(_point))
    wf.close()

if __name__=="__main__":
    # 密度测试如下几组：100%，50%，10%，1%，0.01%
    gapsize = 100
    writedir = "../../../dataset/sparseworstdata/"
    if not os.path.exists(writedir):
        os.makedirs(writedir)
    # getCurdensFile("../../../dataset/Maps/1.parquet", "lon", gapsize, writedir)
    # genpointworkload(writedir, "lon")
    sizes = [4068335964, 28792552, 439084, 111608, 102044]
    sizes = [size / 0.62 * 64 / 32 for size in sizes]
    for size in sizes:
        compare(writedir, "lon", "train_sparseworst.workload", size)