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


def longterm_trace(datasetdir, column, prelog, window_length):
    indexdumpdirs = [args.minmaxIndexDir, args.learnedIndexDir]
    for indexdumpdir in indexdumpdirs:
        if not os.path.exists(indexdumpdir):
            os.makedirs(indexdumpdir)

    sieve_0 = RootLakeIndex(datasetdir, [column])
    curtime = time.time()
    sieve_0.generateIndexes("sieve-0.1")
    print("sieve-0.1 initialization time is {} s".format(time.time() - curtime))

    sieve_1 = RootLakeIndex(datasetdir, [column])
    curtime = time.time()
    sieve_1.generateIndexes("sieve-1")
    print("sieve-1 initialization time is {} s".format(time.time() - curtime))

    sieve_10 = RootLakeIndex(datasetdir, [column])
    curtime = time.time()
    sieve_10.generateIndexes("sieve-10")
    print("sieve-10 initialization time is {} s".format(time.time() - curtime))

    f = open(prelog, "r+", encoding="UTF-8")
    query_id = 0

    regenerate_windows = []
    sieve_0_results = []
    sieve_1_results = []
    sieve_10_results = []
    sieve_0_workload_results = []
    sieve_1_workload_results = []
    sieve_10_workload_results = []
    sieve_0_regenerate_time = []
    sieve_1_regenerate_time = []
    sieve_10_regenerate_time = []
    for line in f:
        if "workload pattern:" in line:
            if len(sieve_0_results) <= 0:
                continue
            print("For present workload Pattern, average workload aware improvement is {}, {}, {}".format((sum(sieve_0_results) - sum(sieve_0_workload_results)) / sum(sieve_0_results),
                                                                                                          (sum(sieve_1_results) - sum(sieve_1_workload_results)) / sum(sieve_1_results),
                                                                                                          (sum(sieve_10_results) - sum(sieve_10_workload_results)) / sum(sieve_10_results)
                                                                                                          ))
            print("Total regenerate time is {}, {}, {}, parallel is {}, {}, {}".format(sum([_[1] for _ in sieve_0_regenerate_time]), sum([_[1] for _ in sieve_1_regenerate_time]), sum([_[1] for _ in sieve_10_regenerate_time]),
                                                                                       sum([_[0] for _ in sieve_0_regenerate_time]), sum([_[0] for _ in sieve_1_regenerate_time]), sum([_[0] for _ in sieve_10_regenerate_time])))

        elif "range" in line or "point" in line:
            query_id += 1
            tempv = line.strip().split(":")[1]
            if "range" in line:
                searchrange = [int(tempv.split(",")[0]), int(tempv.split(",")[1])]
            else:
                searchrange = [int(tempv), int(tempv)]

            regenerate_windows.append(searchrange)

            if len(regenerate_windows) > window_length:
                while len(regenerate_windows) > window_length:
                    regenerate_windows.pop(0)


            # sieve-0.1查询
            sieve_0_ans = len(sieve_0.range_search(searchrange, column))
            sieve_0_results.append(sieve_0_ans)

            # sieve-1查询
            sieve_1_ans = len(sieve_1.range_search(searchrange, column))
            sieve_1_results.append(sieve_1_ans)

            # sieve-10查询
            sieve_10_ans = len(sieve_10.range_search(searchrange, column))
            sieve_10_results.append(sieve_10_ans)

            print("For query {}, origin Sieve 0.1: {}, Sieve 1: {}, Sieve 10: {}".format(query_id, sieve_0_ans, sieve_1_ans, sieve_10_ans))


            # sieve01-workload
            sieve_0_workload = copy.deepcopy(sieve_0)
            curtime = time.time()
            sieve_0_workload.regenerate_by_workload(column, regenerate_windows)
            print("sieve-0.1 regenerate by workload time is {} s".format(time.time() - curtime))
            sieve_0_regenerate_time.append([sieve_0_workload.workload_aware_regenerate_max_time, time.time() - curtime])
            sieve_0_workload_ans = len(sieve_0_workload.range_search(searchrange, column))
            sieve_0_workload_results.append(sieve_0_workload_ans)


            # sieve1-workload
            sieve_1_workload = copy.deepcopy(sieve_1)
            curtime = time.time()
            sieve_1_workload.regenerate_by_workload(column, regenerate_windows)
            print("sieve-1 regenerate by workload time is {} s".format(time.time() - curtime))
            sieve_1_regenerate_time.append([sieve_1_workload.workload_aware_regenerate_max_time, time.time() - curtime])
            sieve_1_workload_ans = len(sieve_1_workload.range_search(searchrange, column))
            sieve_1_workload_results.append(sieve_1_workload_ans)


            # sieve10-workload
            sieve_10_workload = copy.deepcopy(sieve_10)
            curtime = time.time()
            sieve_10_workload.regenerate_by_workload(column, regenerate_windows)
            print("sieve-10 regenerate by workload time is {} s".format(time.time() - curtime))
            sieve_10_regenerate_time.append([sieve_10_workload.workload_aware_regenerate_max_time, time.time() - curtime])
            sieve_10_workload_ans = len(sieve_10_workload.range_search(searchrange, column))
            sieve_10_workload_results.append(sieve_10_workload_ans)


            print("New Sieve 0.1: {}, Sieve 1: {}, Sieve 10: {}".format(sieve_0_workload_ans, sieve_1_workload_ans,
                                                                                         sieve_10_workload_ans))

            print("Improvement: {}, {}, {}".format((sieve_0_ans - sieve_0_workload_ans)/sieve_0_ans, (sieve_1_ans - sieve_1_workload_ans)/sieve_1_ans, (sieve_10_ans - sieve_10_workload_ans)/sieve_10_ans))


def evaluate_performance(index, prelog, column):
    total_blocks = 0
    exp_num = 0
    search_time = 0
    f = open(prelog, "r+", encoding="UTF-8")
    for line in f:
        if "selectivity" in line:
            continue
        if "range" in line or "point" in line:
            tempv = line.strip().split(":")[1]
            if "range" in line:
                searchrange = [int(tempv.split(",")[0]), int(tempv.split(",")[1])]
            else:
                searchrange = [int(tempv), int(tempv)]
            exp_num += 1


            # minmax查询
            curtime = time.time()
            result = index.range_search(searchrange, column)

            search_time += time.time() - curtime
            total_blocks  += len(result)

    return search_time / exp_num, total_blocks /exp_num

def estimate_threshold(opt_blocks, origin_blocks, index, column):
    false_blocks_per_seg = (origin_blocks - opt_blocks) / len(index.lakeindexs[column].keys())
    block_per_seg = index.return_blocks_per_segment(column)
    print("false blocks per seg:{}, block per seg:{}".format(false_blocks_per_seg, block_per_seg))
    return block_per_seg / false_blocks_per_seg * args.partition_change_threshold

def dynamic_threshold_with_train(datasetdir, column, train_prelog, predict_prelog):
    indexnum = 8
    indexdumpdirs = [args.minmaxIndexDir, args.learnedIndexDir]
    for indexdumpdir in indexdumpdirs:
        if not os.path.exists(indexdumpdir):
            os.makedirs(indexdumpdir)
    # 创建各种索引
    # opt
    fitingtree = FIT(datasetdir, [column])
    curtime = time.time()
    fitingtree.generateIndexes()
    print("fiting(learned) initialization time is {} s".format(time.time() - curtime))
    opt_search_time, opt_blocks = evaluate_performance(fitingtree, predict_prelog, column)

    # sieve0.1
    args.partition_num = 1000
    sieve_0 = RootLakeIndex(datasetdir, [column])
    curtime = time.time()
    sieve_0.generateIndexes("sieve-0.1")
    print("sieve-0.1 initialization time is {} s".format(time.time() - curtime))
    sieve0_search_time, sieve0_blocks = evaluate_performance(sieve_0, predict_prelog, column)

    args.partition_change_threshold = estimate_threshold(opt_blocks, sieve0_blocks, sieve_0, column)

    sieve_0_workload = copy.deepcopy(sieve_0)
    curtime = time.time()
    sieve_0_workload.regenerate_by_workload(column, train_prelog)
    print("sieve-0.1 regenerate by workload time is {} s".format(time.time() - curtime))
    wsieve0_search_time, wsieve0_blocks = evaluate_performance(sieve_0_workload, predict_prelog, column)



    # sieve1
    args.partition_num = 10000
    sieve_1 = RootLakeIndex(datasetdir, [column])
    curtime = time.time()
    sieve_1.generateIndexes("sieve-1")
    print("sieve-1 initialization time is {} s".format(time.time() - curtime))
    sieve1_search_time, sieve1_blocks = evaluate_performance(sieve_1, predict_prelog, column)

    args.partition_change_threshold = estimate_threshold(opt_blocks, sieve1_blocks, sieve_1, column)

    sieve_1_workload = copy.deepcopy(sieve_1)
    curtime = time.time()
    sieve_1_workload.regenerate_by_workload(column, train_prelog)
    print("sieve-1 regenerate by workload time is {} s".format(time.time() - curtime))
    wsieve1_search_time, wsieve1_blocks = evaluate_performance(sieve_1_workload, predict_prelog, column)



    # sieve10

    args.partition_num = 100000
    sieve_10 = RootLakeIndex(datasetdir, [column])
    curtime = time.time()
    sieve_10.generateIndexes("sieve-10")
    print("sieve-10 initialization time is {} s".format(time.time() - curtime))
    sieve10_search_time, sieve10_blocks = evaluate_performance(sieve_10, predict_prelog, column)

    args.partition_change_threshold = estimate_threshold(opt_blocks, sieve10_blocks, sieve_10, column)

    sieve_10_workload = copy.deepcopy(sieve_10)
    curtime = time.time()
    sieve_10_workload.regenerate_by_workload(column, train_prelog)
    print("sieve-10 regenerate by workload time is {} s".format(time.time() - curtime))
    wsieve10_search_time, wsieve10_blocks = evaluate_performance(sieve_10_workload, predict_prelog, column)


    print("***********************************************Analysis******************************************************************************************")
    print(
        "for dataset {}, column {}\n, sieve0.1-sieve1-sieve10 avg blks is {}\n,  opt is {}, search time is {}".format(
         datasetdir, column, [sieve0_blocks, sieve1_blocks, sieve10_blocks], opt_blocks, [sieve0_search_time, sieve1_search_time, sieve10_search_time]))

    print("Workload aware sieve is {}, improvement is {}".format([wsieve0_blocks, wsieve1_blocks, wsieve10_blocks], [(sieve0_blocks - wsieve0_blocks)/sieve0_blocks, (sieve1_blocks - wsieve1_blocks)/sieve1_blocks, (sieve10_blocks - wsieve10_blocks)/sieve10_blocks]))

    print("***********************************************Finish**************************************************************************************************")


def compareCurDataset_with_train(datasetdir, column, train_prelog, predict_prelog):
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
    sieve_0_workload.regenerate_by_workload(column, train_prelog)
    print("sieve-0.1 regenerate by workload time is {} s".format(time.time() - curtime))
    args.partition_num = 10000
    sieve_1 = RootLakeIndex(datasetdir, [column])
    curtime = time.time()
    sieve_1.generateIndexes("sieve-1")
    print("sieve-1 initialization time is {} s".format(time.time() - curtime))
    sieve_1_workload = copy.deepcopy(sieve_1)
    curtime = time.time()
    sieve_1_workload.regenerate_by_workload(column, train_prelog)
    print("sieve-1 regenerate by workload time is {} s".format(time.time() - curtime))
    args.partition_num = 100000
    sieve_10 = RootLakeIndex(datasetdir, [column])
    curtime = time.time()
    sieve_10.generateIndexes("sieve-10")
    print("sieve-10 initialization time is {} s".format(time.time() - curtime))
    sieve_10_workload = copy.deepcopy(sieve_10)
    curtime = time.time()
    sieve_10_workload.regenerate_by_workload(column, train_prelog)
    print("sieve-10 regenerate by workload time is {} s".format(time.time() - curtime))
    fitingtree = FIT(datasetdir, [column])
    curtime = time.time()
    fitingtree.generateIndexes()
    print("fiting(learned) initialization time is {} s".format(time.time() - curtime))
    f = open(predict_prelog, "r+", encoding="UTF-8")
    exp_results = {}
    search_blks = [0] * indexnum
    serch_times = [0] * indexnum
    search_exp_num, curselect = 0, ""
    for line in f:
        if "selectivity" in line:
            if search_exp_num != 0:
                exp_results[curselect] = [search_blks[1:4], search_blks[5:]]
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
        exp_results["point"] = [search_blks[1:4], search_blks[5:]]
        print(
            "for dataset {}, column {},\n point search, minmax-sieve0.1-sieve1-sieve10 avg blks is {}\n, workload aware sieve is {}, opt is {}, search time is {}".format(
                datasetdir, column, [v / search_exp_num for v in search_blks[0:4]],
                [v / search_exp_num for v in search_blks[5:]],
                search_blks[4] / search_exp_num,
                [v / search_exp_num for v in serch_times]
            ))
    f.close()

    print("**********************************************Result Analysis************************************************")

    for _ in exp_results:
        print("Selectivity: {}, Sieve improvement across storage: {}".format(_, [(exp_results[_][0][i] - exp_results[_][1][i]) / exp_results[_][0][i]  for i in range(len(exp_results[_][0]))]))

    # print("**********Sieve_0 analysis:**********")
    # sieve_0.return_segment_analysis(column)
    # sieve_0_workload.return_segment_analysis(column)
    #
    # print("**********Sieve_1 analysis:**********")
    # sieve_1.return_segment_analysis(column)
    # sieve_1_workload.return_segment_analysis(column)
    #
    # print("**********Sieve_10 analysis:**********")
    # sieve_10.return_segment_analysis(column)
    # sieve_10_workload.return_segment_analysis(column)

    print("**********************************************Finish************************************************")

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
    print("sieve-10 regenerate by workload time is {} s".format(time.time() - curtime))
    fitingtree = FIT(datasetdir, [column])
    curtime = time.time()
    fitingtree.generateIndexes()
    print("fiting(learned) initialization time is {} s".format(time.time() - curtime))
    f = open(prelogfile, "r+", encoding="UTF-8")
    exp_results = {}
    search_blks = [0] * indexnum
    serch_times = [0] * indexnum
    search_exp_num, curselect = 0, ""
    for line in f:
        if "selectivity" in line:
            if search_exp_num != 0:
                exp_results[curselect] = [search_blks[1:4], search_blks[5:]]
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
        exp_results["point"] = [search_blks[1:4], search_blks[5:]]
        print(
            "for dataset {}, column {},\n point search, minmax-sieve0.1-sieve1-sieve10 avg blks is {}\n, workload aware sieve is {}, opt is {}, search time is {}".format(
                datasetdir, column, [v / search_exp_num for v in search_blks[0:4]],
                [v / search_exp_num for v in search_blks[5:]],
                search_blks[4] / search_exp_num,
                [v / search_exp_num for v in serch_times]
            ))
    f.close()

    print("**********************************************Result Analysis************************************************")

    for _ in exp_results:
        print("Selectivity: {}, Sieve improvement across storage: {}".format(_, [(exp_results[_][0][i] - exp_results[_][1][i]) / exp_results[_][0][i]  for i in range(len(exp_results[_][0]))]))

    # print("**********Sieve_0 analysis:**********")
    # sieve_0.return_segment_analysis(column)
    # sieve_0_workload.return_segment_analysis(column)
    #
    # print("**********Sieve_1 analysis:**********")
    # sieve_1.return_segment_analysis(column)
    # sieve_1_workload.return_segment_analysis(column)
    #
    # print("**********Sieve_10 analysis:**********")
    # sieve_10.return_segment_analysis(column)
    # sieve_10_workload.return_segment_analysis(column)

    print("**********************************************Finish************************************************")

def parquets2csvs(parquetdir, csvdir):
    if not os.path.exists(csvdir):
        os.makedirs(csvdir)
    parquetfiles = os.listdir(parquetdir)
    for parquetfile in parquetfiles:
        parquet_file = pp.ParquetFile(parquetdir + parquetfile)
        df = parquet_file.read().to_pandas()
        df.to_csv('{}{}.csv'.format(csvdir, parquetfile.split(".")[0]), index=False)

def getcuckooinfo(cuckoologdir):
    files = os.listdir(cuckoologdir)
    indexsize = 0
    indexinittime = 0
    blknums = [0] * 4
    searchtimes = [0] * 4
    for file in files:
        f = open(cuckoologdir + file, "r+", encoding="UTF-8")
        _index = 0
        for line in f:
            if "byte_size is" in line:
                indexsize += float(line.strip().split(":")[1].strip())
            if "cuckoo create time" in line:
                indexinittime += float(line.strip().split(":")[1].strip())
            if "avg blk num is" in line:
                blknums[_index] += float(line.strip().split(":")[1].strip())
            if "avg search time is" in line:
                searchtimes[_index] += float(line.strip().split(":")[1].strip())
                _index += 1
        f.close()
    print("cuckoo index init time is {}, size is {}, avg blk num is {}, avg search time is {}".
          format(indexinittime, indexsize, blknums, searchtimes))

if __name__=="__main__":
    current_path = os.getcwd()

    directorys = ["/mydata/data_100/StoreSales/",
                  "/mydata/data_100/Wikipedia/",
                  "/mydata/data_100/Maps/",
                  "/mydata/data_100/StoreSales/",
                  "/mydata/data_100/Wikipedia/",
                  "/mydata/data_100/Maps/",
                  "/mydata/data_100/StoreSales/",
                  "/mydata/data_100/Wikipedia/",
                  "/mydata/data_100/Maps/",
                  "/mydata/data_100/StoreSales/",
                  "/mydata/data_100/Wikipedia/",
                  "/mydata/data_100/Maps/"
                  ]

    columns = ["ss_ticket_number", "pagecount", "lon",
               "ss_ticket_number", "pagecount", "lon",
               "ss_ticket_number", "pagecount", "lon",
               "ss_ticket_number", "pagecount", "lon"]

    # prelogs = ["./prelogs/cluster/storesales_workloadAware.workload",
    #            "./prelogs/cluster/wiki_workloadAware.workload",
    #            "./prelogs/cluster/maps_workloadAware.workload",
    #            "./prelogs/cluster/storesales_workloadAware_point.workload",
    #            "./prelogs/cluster/wiki_workloadAware_point.workload",
    #            "./prelogs/cluster/maps_workloadAware_point.workload"
    #            ]

    prelogs = ["./prelogs/uniform/storesales.workload",
               "./prelogs/uniform/wiki.workload",
               "./prelogs/uniform/maps.workload",
               "./prelogs/uniform/storesales_point.workload",
               "./prelogs/uniform/wiki_point.workload",
               "./prelogs/uniform/maps_point.workload"
               ]

    # train_prelogs = ["./prelogs/100GB/cluster/with_predict/train/storesales_workloadAware_range.workload",
    #            "./prelogs/100GB/cluster/with_predict/train/wiki_workloadAware_range.workload",
    #            "./prelogs/100GB/cluster/with_predict/train/maps_workloadAware_range.workload",
    #            "./prelogs/100GB/cluster/with_predict/train/storesales_workloadAware_point.workload",
    #            "./prelogs/100GB/cluster/with_predict/train/wiki_workloadAware_point.workload",
    #            "./prelogs/100GB/cluster/with_predict/train/maps_workloadAware_point.workload",
    #            ]
    #
    # predict_prelog = ["./prelogs/100GB/cluster/with_predict/predict/storesales_workloadAware_range.workload",
    #            "./prelogs/100GB/cluster/with_predict/predict/wiki_workloadAware_range.workload",
    #            "./prelogs/100GB/cluster/with_predict/predict/maps_workloadAware_range.workload",
    #            "./prelogs/100GB/cluster/with_predict/predict/storesales_workloadAware_point.workload",
    #            "./prelogs/100GB/cluster/with_predict/predict/wiki_workloadAware_point.workload",
    #            "./prelogs/100GB/cluster/with_predict/predict/maps_workloadAware_point.workload",
    #            ]

    train_prelogs = [
               "./prelogs/100GB/uniform/with_predict/train/storesales_uniform_range.workload",
               "./prelogs/100GB/uniform/with_predict/train/wiki_uniform_range.workload",
               "./prelogs/100GB/uniform/with_predict/train/maps_uniform_range.workload",
               "./prelogs/100GB/uniform/with_predict/train/storesales_uniform_point.workload",
               "./prelogs/100GB/uniform/with_predict/train/wiki_uniform_point.workload",
               "./prelogs/100GB/uniform/with_predict/train/maps_uniform_point.workload"
               ]

    predict_prelog = [
              "./prelogs/100GB/uniform/with_predict/predict/storesales_uniform_range.workload",
              "./prelogs/100GB/uniform/with_predict/predict/wiki_uniform_range.workload",
              "./prelogs/100GB/uniform/with_predict/predict/maps_uniform_range.workload",
              "./prelogs/100GB/uniform/with_predict/predict/storesales_uniform_point.workload",
              "./prelogs/100GB/uniform/with_predict/predict/wiki_uniform_point.workload",
              "./prelogs/100GB/uniform/with_predict/predict/maps_uniform_point.workload"
               ]


    # train_prelogs = ["./prelogs/100GB/cluster/mix/with_predict/train/storesales_cluster_mix.workload",
    #                 "./prelogs/100GB/cluster/mix/with_predict/train/wiki_cluster_mix.workload",
    #                  "./prelogs/100GB/cluster/mix/with_predict/train/maps_cluster_mix.workload",
    #                  "./prelogs/100GB/uniform/mix/with_predict/train/storesales_uniform_mix.workload",
    #                 "./prelogs/100GB/uniform/mix/with_predict/train/wiki_uniform_mix.workload",
    #                  "./prelogs/100GB/uniform/mix/with_predict/train/maps_uniform_mix.workload",
    #            ]
    #
    # predict_prelog = ["./prelogs/100GB/cluster/mix/with_predict/predict/storesales_cluster_mix.workload",
    #                 "./prelogs/100GB/cluster/mix/with_predict/predict/wiki_cluster_mix.workload",
    #                  "./prelogs/100GB/cluster/mix/with_predict/predict/maps_cluster_mix.workload",
    #                  "./prelogs/100GB/uniform/mix/with_predict/predict/storesales_uniform_mix.workload",
    #                 "./prelogs/100GB/uniform/mix/with_predict/predict/wiki_uniform_mix.workload",
    #                  "./prelogs/100GB/uniform/mix/with_predict/predict/maps_uniform_mix.workload",
    #            ]

    longterm_prelogs = ["/prelogs/100GB/longterm/shuffle/storesales_cluster_longterm_mix.workload",
                        "/prelogs/100GB/longterm/shuffle/wiki_cluster_longterm_mix.workload",
                        "/prelogs/100GB/longterm/shuffle/maps_cluster_longterm_mix.workload"
    ]

    # train_prelogs = ["./prelogs/100GB/uniform/mix/with_predict/train/storesales_uniform_mix.workload",
    #                  "./prelogs/100GB/uniform/with_predict/train/storesales_uniform.workload",
    #                  "./prelogs/100GB/uniform/with_predict/train/storesales_uniform_point.workload"
    #                   ]
    #
    #
    # predict_prelog = ["./prelogs/100GB/uniform/mix/with_predict/predict/storesales_uniform_mix.workload",
    #                   "./prelogs/100GB/uniform/with_predict/predict/storesales_uniform.workload",
    #                   "./prelogs/100GB/uniform/with_predict/predict/storesales_uniform_point.workload"
    #            ]

    cuckoo_scripts = ["./runstoresales.sh",
                      "./runwiki.sh",
                      "./runmaps.sh",
                      "./runstoresales_workload.sh",
                      "./runwiki_workload.sh",
                      "./runmaps_workload.sh"
                      ]

    cuckoo_workloads = ["../../../cuckoo-index/searchlogs/store_sales_100.workload",
                        "../../../cuckoo-index/searchlogs/wiki.workload",
                        "../../../cuckoo-index/searchlogs/maps.workload",
                        "../../../cuckoo-index/searchlogs/store_sales_workloadAware.workload",
                        "../../../cuckoo-index/searchlogs/wiki_workloadAware.workload",
                        "../../../cuckoo-index/searchlogs/maps_workloadAware.workload"
                        ]

    cuckoo_datadir = ["../../../cuckoo-index/storesales/",
                      "../../../cuckoo-index/wiki/",
                      "../../../cuckoo-index/maps/",
                      "../../../cuckoo-index/storesales/",
                      "../../../cuckoo-index/wiki/",
                      "../../../cuckoo-index/maps/"
                      ]

    cuckoo_logdir = ["../../../cuckoo-index/sslog/",
                     "../../../cuckoo-index/wikilog/",
                     "../../../cuckoo-index/mapslog/",
                     "../../../cuckoo-index/ssworkloadlog/",
                     "../../../cuckoo-index/wikiworkloadlog/",
                     "../../../cuckoo-index/mapsworkloadlog/"
                     ]

    errors = [100, 100, 70000, 100, 100, 70000, 100, 100, 70000, 100, 100, 70000]

    for _ in [1, 10, 100, 300, 500, 700, 1000]:
        print("a is {}".format(_))
        args.partition_change_threshold = _
        for i in [1, 4]:
            print("test on prelog {}".format(train_prelogs[i]))
            args.segment_error = errors[i]
        # compareCurDataset(directorys[i], columns[i], prelogs[i])
            dynamic_threshold_with_train(directorys[i], columns[i], train_prelogs[i], predict_prelog[i])





    # for _ in [0.8, 1, 1.2, 1.5, 2]:
    #     for j in [100, 200, 300, 500]:
    #         args.partition_change_threshold = _
    #         print("Present Config is: threshold: {}, windows length:{}".format(_, j))
    #         for i in range(len(train_prelogs)):
    #             print("test on prelog {}".format(train_prelogs[i]))
    #             args.segment_error = errors[i]
    #             # compareCurDataset(directorys[i], columns[i], prelogs[i])
    #             # compareCurDataset_with_train(directorys[i], columns[i], train_prelogs[i], predict_prelog[i])
    #             longterm_trace(directorys[i], columns[i], longterm_prelogs[i], j)


        # parquets2csvs(directorys[i], cuckoo_datadir[i])
        # shutil.copy2(prelogs[i], cuckoo_workloads[i])
        # if not os.path.exists(cuckoo_logdir[i]):
        #     os.makedirs(cuckoo_logdir[i])
        # os.chdir("../../../cuckoo-index/")
        # os.system("chmod +x {}".format(cuckoo_scripts[i]))
        # os.system("{} > temp.log 2>&1".format(cuckoo_scripts[i]))
        # os.chdir(current_path)
        # getcuckooinfo(cuckoo_logdir[i])

    #
    # directorys = ["../../../dataset/data/wiki/"]
    # columns = ["pagecount"]
    # prelogs = ["./prelogs/wiki_aware_10-50.workload"]
    #
    # errors = [100]
    # for i in range(len(directorys)):
    #     print("test on column {}".format(columns[i]))
    #     args.segment_error = errors[i]
    #     compareCurDataset(directorys[i], columns[i], prelogs[i])
