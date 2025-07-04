# 用之前随机跑出来过结果的日志进行实验，各索引对比、包括：minmax、finger、GRT、sieve-0.1、sieve-1、sieve-10、opt
import os
import random
import shutil
import sys
import re
import psutil

sys.path.append("../../../")
from index.gapListIndex.minMaxIndex import *
from index.gapListIndex.fingerprint import *
from index.learnedIndexDemo.IndexOnTheLake import *
from index.FIT.FITingTree import *
import copy

def compareCurDataset(datasetdir, column, prelogfile):
    indexnum = 8
    indexdumpdirs = [args.minmaxIndexDir, args.learnedIndexDir]
    for indexdumpdir in indexdumpdirs:
        if not os.path.exists(indexdumpdir):
            os.makedirs(indexdumpdir)
    # 创建各种索引
    minmaxindex = MinMaxIndex(datasetdir, [column])
    curtime = time.time()
    minmaxindex.generateIndexes()
    print("zonemap initialization time is {} s".format(time.time() - curtime))
    args.partition_num = 1000
    sieve_0 = RootLakeIndex(datasetdir, [column])
    curtime = time.time()
    sieve_0.generateIndexes("sieve-0.1")
    print("sieve-0.1 initialization time is {} s".format(time.time() - curtime))
    sieve_0_workload = copy.deepcopy(sieve_0)
    curtime = time.time()
    sieve_0_workload.regenerate_by_workload(column, prelogfile)
    print("sieve-0.1 regenerate by workload time is {} s".format(time.time() - curtime))
    args.partition_num = 10000
    sieve_1 = RootLakeIndex(datasetdir, [column])
    curtime = time.time()
    sieve_1.generateIndexes("sieve-1")
    print("sieve-1 initialization time is {} s".format(time.time() - curtime))
    sieve_1_workload = copy.deepcopy(sieve_1)
    curtime = time.time()
    sieve_1_workload.regenerate_by_workload(column, prelogfile)
    print("sieve-1 regenerate by workload time is {} s".format(time.time() - curtime))
    args.partition_num = 100000
    sieve_10 = RootLakeIndex(datasetdir, [column])
    curtime = time.time()
    sieve_10.generateIndexes("sieve-10")
    print("sieve-10 initialization time is {} s".format(time.time() - curtime))
    sieve_10_workload = copy.deepcopy(sieve_10)
    curtime = time.time()
    sieve_10_workload.regenerate_by_workload(column, prelogfile)
    print("sieve-1 regenerate by workload time is {} s".format(time.time() - curtime))
    fitingtree = FIT(datasetdir, [column])
    curtime = time.time()
    fitingtree.generateIndexes()
    print("fiting(learned) initialization time is {} s".format(time.time() - curtime))
    f = open(prelogfile, "r+", encoding="UTF-8")
    search_blks = [0] * indexnum
    serch_times = [0] * indexnum
    search_exp_num, curselect = 0, ""
    for line in f:
        if "selectivity" in line:
            if search_exp_num != 0:
                print(
                    "for dataset {}, column {}\n, {} rangesearch, minmax-sieve0.1-sieve1-sieve10 avg blks is {}\n, workload aware sieve is {}, opt is {}, search time is {}".format(
                        curselect, datasetdir, column, [v / search_exp_num for v in search_blks[:4]],
                        [v / search_exp_num for v in search_blks[5:]],
                        search_blks[4] / search_exp_num,
                        [v / search_exp_num for v in serch_times]
                    ))
                search_blks = [0] * indexnum
                serch_times = [0] * indexnum
                search_exp_num = 0
            curselect = line.strip().split()[-2]
        elif "range" in line or "point" in line:
            tempv = line.strip().split(":")[1]
            if "range" in line:
                searchrange = [int(tempv.split(",")[0]), int(tempv.split(",")[1])]
            else:
                searchrange = [int(tempv), int(tempv)]
            search_exp_num += 1

            opt_result = int(tempv.split(",")[-1])

            # minmax查询
            curtime = time.time()
            minmaxans = minmaxindex.range_search(searchrange, column)

            serch_times[0] += time.time() - curtime
            search_blks[0] += len(minmaxans)


            # sieve-0.1查询
            curtime = time.time()
            sieve_0_ans = sieve_0.range_search(searchrange, column)
            serch_times[1] += time.time() - curtime
            search_blks[1] += len(sieve_0_ans)

            # sieve-1查询
            curtime = time.time()
            sieve_1_ans = sieve_1.range_search(searchrange, column)
            serch_times[2] += time.time() - curtime
            search_blks[2] += len(sieve_1_ans)

            # sieve-10查询
            curtime = time.time()
            sieve_10_ans = sieve_10.range_search(searchrange, column)
            serch_times[3] += time.time() - curtime
            search_blks[3] += len(sieve_10_ans)

            # fit查询
            curtime = time.time()
            fitingans = fitingtree.range_search(searchrange, column)
            serch_times[4] += time.time() - curtime
            search_blks[4] += len(fitingans)


            # 更新后sieve查询
            curtime = time.time()
            sieve_0_workload_ans = sieve_0_workload.range_search(searchrange, column)
            serch_times[5] += time.time() - curtime
            search_blks[5] += len(sieve_0_workload_ans)

            curtime = time.time()
            sieve_1_workload_ans = sieve_1_workload.range_search(searchrange, column)
            serch_times[6] += time.time() - curtime
            search_blks[6] += len(sieve_1_workload_ans)

            curtime = time.time()
            sieve_10_workload_ans = sieve_10_workload.range_search(searchrange, column)
            serch_times[7] += time.time() - curtime
            search_blks[7] += len(sieve_10_workload_ans)

            # 正确性检查
            for rg in fitingans:
                if rg not in minmaxans:
                    print("minmaxindex error ! for range {}".format(searchrange))
                    print("optimizeRG:" + str(fitingans))
                    print("minmaxans:" + str(minmaxans))
                    break
                if rg not in sieve_0_ans:
                    print("sieve_0_ans error ! for range {}".format(searchrange))
                    print("optimizeRG:" + str(fitingans))
                    print("sieve_0_ans:" + str(sieve_0_ans))
                    break
                if rg not in sieve_1_ans:
                    print("sieve_1_ans error ! for range {}".format(searchrange))
                    print("optimizeRG:" + str(fitingans))
                    print("sieve_1_ans:" + str(sieve_1_ans))
                    break
                if rg not in sieve_10_ans:
                    print("sieve_10_ans error ! for range {}".format(searchrange))
                    print("optimizeRG:" + str(fitingans))
                    print("sieve_10_ans:" + str(sieve_10_ans))
                    break
                if rg not in sieve_0_workload_ans:
                    print("sieve_0_workload_ans error ! for range {}".format(searchrange))
                    print("optimizeRG:" + str(fitingans))
                    print("sieve_10_ans:" + str(sieve_10_ans))
                    break
                if rg not in sieve_1_workload_ans:
                    print("sieve_1_workload_ans error ! for range {}".format(searchrange))
                    print("optimizeRG:" + str(fitingans))
                    print("sieve_10_ans:" + str(sieve_10_ans))
                    break
                if rg not in sieve_10_workload_ans:
                    print("sieve_10_workload_ans error ! for range {}".format(searchrange))
                    print("optimizeRG:" + str(fitingans))
                    print("sieve_10_ans:" + str(sieve_10_ans))
                    break



    if search_exp_num != 0:
        print(
            "for dataset {}, column {},\n point search, minmax-sieve0.1-sieve1-sieve10 avg blks is {}\n, workload aware sieve is {}, opt is {}, search time is {}".format(
                datasetdir, column, [v / search_exp_num for v in search_blks[0:4]],
                [v / search_exp_num for v in search_blks[5:]],
                search_blks[4] / search_exp_num,
                [v / search_exp_num for v in serch_times]
            ))
    f.close()

def parquets2csvs(parquetdir, csvdir):
    if not os.path.exists(csvdir):
        os.makedirs(csvdir)
    parquetfiles = os.listdir(parquetdir)
    for parquetfile in parquetfiles:
        parquet_file = pp.ParquetFile(parquetdir + parquetfile)
        df = parquet_file.read().to_pandas()
        df.to_csv('{}{}.csv'.format(csvdir, parquetfile.split(".")[0]), index=False)

if __name__=="__main__":
    # current_path = os.getcwd()
    # directorys = ["../../../dataset/StoreSales/",
    #               "../../../dataset/Wikipedia/",
    #               "../../../dataset/Maps/"]
    # columns = ["ss_ticket_number", "pagecount", "lon"]
    # prelogs = ["./prelogs/store_sales_100.workload",
    #            "./prelogs/wiki.workload",
    #            "./prelogs/maps.workload"]
    # cuckoo_scripts = ["./runstoresales.sh",
    #                   "./runwiki.sh",
    #                   "./runmaps.sh"]
    # cuckoo_workloads = ["../../../cuckoo-index/searchlogs/store_sales_100.workload",
    #                     "../../../cuckoo-index/searchlogs/wiki.workload",
    #                     "../../../cuckoo-index/searchlogs/maps.workload"]
    # cuckoo_datadir = ["../../../cuckoo-index/storesales/",
    #            "../../../cuckoo-index/wiki/",
    #            "../../../cuckoo-index/maps/"]
    # cuckoo_logdir = ["../../../cuckoo-index/sslog/",
    #                   "../../../cuckoo-index/wikilog/",
    #                   "../../../cuckoo-index/mapslog/"]
    #
    # errors = [100, 100, 70000]


    directorys = ["../../../dataset/data/wiki/"]
    columns = ["pagecount"]
    prelogs = ["./prelogs/wiki_aware_10-50.workload"]

    errors = [100]
    for i in range(len(directorys)):
        print("test on column {}".format(columns[i]))
        args.segment_error = errors[i]
        compareCurDataset(directorys[i], columns[i], prelogs[i])
