import copy
import math
import time
from time import sleep

from param import *
import pyarrow.parquet as pp
import os
import sys
import numpy as np
from scipy import stats
from index.learnedIndexDemo.segment import *
from index.util import *
from bitarray.util import *
from index.learnedIndexDemo.Rowgroupdict import Rowgroupdict
import pickle
import concurrent.futures
import threading
from concurrent.futures import ThreadPoolExecutor, wait, ALL_COMPLETED
from collections import OrderedDict


class RootLakeIndex:
    def __init__(self, directory, columns, max_files=None, file_offset=0):
        self.directory = directory
        self.columns = columns
        self.max_files = None if max_files is None else int(max_files)
        self.file_offset = int(file_offset)
        self.lakeindexs = {column: {} for column in self.columns}
        self.init()

    def init(self):
        self.directory = self.directory if self.directory.endswith("/") else self.directory + "/"
        files = sorted(os.listdir(self.directory))
        files = files[self.file_offset:]
        if self.max_files is not None:
            files = files[:self.max_files]
        files = [self.directory + _ for _ in files]
        for column in self.columns:
            for file in files:
                args.learnedIndexDir = args.learnedIndexDir if args.learnedIndexDir.endswith("/") else args.learnedIndexDir + "/"
                dump_path = args.learnedIndexDir + file[1:].replace("/", "-") + "-" + str(args.partition_num) + "-" + column
                self.lakeindexs[column][file] = LakeIndex(column, file, dump_path)

    def generateIndexes(self, sievename="sieve"):
        for column in self.columns:
            indexsize = 0
            for file in self.lakeindexs[column]:
                indexsize += self.lakeindexs[column][file].generateIndex()
            print("{} size is {}B".format(sievename, indexsize))

    def generateIndexFromFile(self):
        for column in self.columns:
            for file in self.lakeindexs[column]:
                self.lakeindexs[column][file].generateIndexFromFile()

    def range_search(self, _range, column):
        rowgroups = set()
        for file in self.lakeindexs[column]:
            rowgroups = rowgroups.union(self.lakeindexs[column][file].rough_range_search(_range[0], _range[1]))
        return rowgroups

    def point_search(self, _value, column):
        rowgroups = set()
        for file in self.lakeindexs[column]:
            rowgroups = rowgroups.union(self.lakeindexs[column][file].rough_range_search(_value, _value))
        return rowgroups

    def insert(self, _value, rgid, column, file):
        self.lakeindexs[column][file].update(_value, rgid)

    def regenerate_by_workload(self, column, prelogfile):
        self.workload_aware_regenerate_max_time = 0
        self.directory = self.directory if self.directory.endswith("/") else self.directory + "/"
        files = os.listdir(self.directory)
        files = [self.directory + _ for _ in files]
        with concurrent.futures.ProcessPoolExecutor(max_workers=10) as executor:

            futures = {}

            for file in files:
                index_obj = self.lakeindexs[column][file]
                future = executor.submit(index_obj.workload_aware_update, prelogfile)
                futures[future] = file

            for future in concurrent.futures.as_completed(futures):
                file = futures[future]
                try:
                    updated_index  = future.result()
                    self.lakeindexs[column][file] = updated_index
                except Exception as e:
                    self.results.append({
                        'file_path': file,
                        'result': str(e),
                        'status': 'error'
                    })
                    print(f"处理失败 {file}: {str(e)}")

        return

        # for file in files:
        #     start_time = time.time()
        #     self.lakeindexs[column][file].workload_aware_update(prelogfile)
        #     self.workload_aware_regenerate_max_time = max(time.time()  - start_time, self.workload_aware_regenerate_max_time)

    def return_segment_analysis(self, column):
        for file in self.lakeindexs[column]:
            print(self.lakeindexs[column][file].segment_access_blocks)

    def return_blocks_per_segment(self, column):
        total_blocks = 0
        total_segments = 0
        for file in self.lakeindexs[column]:
            for seg in self.lakeindexs[column][file].segments:
                total_blocks += seg.get_rowgroups().count(1)
                total_segments += 1
        return total_blocks / total_segments

class LakeIndex:
    def __init__(self, column, file, dump_path):
        self.column = column
        self.file = file
        self.segments = list()
        self.dump_path = dump_path
        # todo compress
        self.insertdata = {}
        self.insertnumaftreg = 0
        # for log
        self.segment_access_blocks = {}

    def generateIndex(self):
        data, num_of_row_groups = self.indexParquet()
        segments, rowgroups, keyrange = self.segmentData(data, num_of_row_groups) #rowgroups是list，每个元素是该分段下所有元素存在的row group集合
        left_partition_num = args.partition_num
        ideal_size = (keyrange[1] - keyrange[0] + 1) / left_partition_num
        cumulative_block_cardinality = 0
        total_partition_num = 0
        for _ in range(len(segments)):
            if (self.column != "ss_ticket_number" or args.partition_num == 1000) and 1 / self.segments[_].slope > ideal_size:
                partition_num = (self.segments[_].segment_range[-1] - self.segments[_].segment_range[0] + 1) * self.segments[_].slope
                total_partition_num += self.segments[_].build_middle_layer(partition_num, num_of_row_groups)
                left_partition_num -= len(self.segments[_].sub_segments)
                for key in segments[_]:
                    self.segments[_].sub_segments[self.segments[_].find_subsegment_idx(key)].row_groups |= data[key]
            else:
                cumulative_block_cardinality += rowgroups[_].count(1)
        for _ in range(len(segments)):
            if not ((self.column != "ss_ticket_number" or args.partition_num == 1000) and 1 / self.segments[_].slope > ideal_size):
                partition_num = left_partition_num * (rowgroups[_].count() / cumulative_block_cardinality)
                total_partition_num += self.segments[_].build_middle_layer(partition_num, num_of_row_groups)
                for key in segments[_]:
                    self.segments[_].sub_segments[self.segments[_].find_subsegment_idx(key)].row_groups |= data[key]
        if args.partition_num >= 10000:
            for i in range(len(self.segments)):
                self.segments[i].unionrgs = True
                self.segments[i].rgs = rowgroups[i]
        if args.isinsert:
            for i in range(len(self.segments)):
                current_block_density = sum([_.get_row_group_nums() for _ in self.segments[i].sub_segments]) / (
                        self.segments[i].sub_segments[0].num_of_blocks() * len(self.segments[i].sub_segments))
                self.segments[i].insert_threshold = current_block_density
        if args.isdump:
            with open(self.dump_path, 'wb+') as f:
                pickle.dump(self.segments, f)
        return ((64 * 3 * len(segments) + num_of_row_groups * total_partition_num)/8)

    # 插入实验创建的
    def regenerateIndex(self, segindex):
        data, num_of_row_groups = self.insertParquet(segindex)
        segments, rowgroups, keyrange, tempsegs = self.insertSegmentData(data, num_of_row_groups) #rowgroups是list，每个元素是该分段下所有元素存在的row group集合
        left_partition_num = len(self.segments[segindex].sub_segments) + int(args.partition_num * self.insertnumaftreg / (50000*800))
        ideal_size = (keyrange[1] - keyrange[0] + 1) / left_partition_num
        cumulative_block_cardinality = 0
        for _ in range(len(segments)):
            if 1 / tempsegs[_].slope > ideal_size:
                partition_num = (tempsegs[_].segment_range[-1] - tempsegs[_].segment_range[0] + 1) * tempsegs[_].slope
                tempsegs[_].build_middle_layer(partition_num, num_of_row_groups)
                left_partition_num -= len(tempsegs[_].sub_segments)
                for key in segments[_]:
                    tempsegs[_].sub_segments[tempsegs[_].find_subsegment_idx(key)].row_groups |= data[key]
            else:
                cumulative_block_cardinality += len(rowgroups[_])
        for _ in range(len(segments)):
            if not 1 / tempsegs[_].slope > ideal_size:
                partition_num = left_partition_num * (len(rowgroups[_]) / cumulative_block_cardinality)
                tempsegs[_].build_middle_layer(partition_num, num_of_row_groups)
                for key in segments[_]:
                    tempsegs[_].sub_segments[tempsegs[_].find_subsegment_idx(key)].row_groups |= data[key]
        for i in range(len(tempsegs)):
            current_block_density = sum([_.get_row_group_nums() for _ in tempsegs[i].sub_segments]) / (
                    tempsegs[i].sub_segments[0].num_of_blocks() * len(tempsegs[i].sub_segments))
            tempsegs[i].insert_threshold = current_block_density
        self.segments[segindex] = tempsegs[0]
        for i in range(len(tempsegs)-1, 0, -1):
            self.segments.insert(segindex + 1, tempsegs[i])


    def generateIndexFromFile(self):
        with open(self.dump_path, 'rb+') as f:
            self.segments = pickle.load(f)

    def _record_segment_access_inf(self, seg_idx, accessed_blocks):
        if seg_idx not in self.segment_access_blocks:
            self.segment_access_blocks[seg_idx] = [len(self.segments[seg_idx].sub_segments), 0, 0]
        self.segment_access_blocks[seg_idx][1] += 1
        self.segment_access_blocks[seg_idx][2] += accessed_blocks.count()

    def rough_range_search(self, start, end):
        # segment search
        start_idx = -1
        end_idx = -1
        for segment in self.segments:
            if segment.intersect(start, end):
                if start_idx == -1:
                    start_idx = self.segments.index(segment)
                    end_idx = start_idx
                else:
                    end_idx = self.segments.index(segment)
        # find row groups
        rowgrouparray = bitarray(self.segments[0].sub_segments[0].num_of_blocks())
        rowgrouparray.setall(0)
        row_groups = set()
        if -1 == start_idx:
            return row_groups
        if start_idx != end_idx:
            for _ in range(start_idx + 1, end_idx):
                if self.segments[_].unionrgs:
                    rowgrouparray |= self.segments[_].rgs
                    self._record_segment_access_inf(_, self.segments[_].rgs)
                else:
                    for sub_segment in self.segments[_].sub_segments:
                        self._record_segment_access_inf(_, sub_segment.row_groups)
                        rowgrouparray |= sub_segment.row_groups

        rowgrouparray |= self.edge_range_search(start_idx, end_idx, start, end
                                                             , self.segments[start_idx].rough_search
                                                             , self.segments[end_idx].rough_search)
        result_row_groups = set()
        for i in range(len(rowgrouparray)):
            if rowgrouparray[i] == 1:
                result_row_groups.add(self.file + "-" + str(i))
        return result_row_groups
        # row_groups_filter_by_min_max = []
        # for row_group in result_row_groups:
        #     if range_overlap(self.minmaxinfo[int(row_group.split("-")[1])]["min-max"], start, end):
        #         row_groups_filter_by_min_max.append(row_group)
        # return row_groups_filter_by_min_max


    def edge_range_search(self, start_idx, end_idx, start, end, start_search_func, end_search_func):
        rowgrouparray = bitarray(self.segments[0].sub_segments[0].num_of_blocks())
        rowgrouparray.setall(0)
        if start_idx == end_idx:
            if self.segments[start_idx].is_contained_by(start, end):
                rowgrouparray |= self.segments[start_idx].get_rowgroups()
                self._record_segment_access_inf(start_idx, self.segments[start_idx].get_rowgroups())
            else:
                rowgrouparray |= start_search_func(max(start, self.segments[start_idx].segment_range[0])
                                                          , min(end, self.segments[end_idx].segment_range[1]))
                self._record_segment_access_inf(start_idx, start_search_func(max(start, self.segments[start_idx].segment_range[0])
                                                          , min(end, self.segments[end_idx].segment_range[1])))
        else:
            # start
            if self.segments[start_idx].is_contained_by(start, self.segments[start_idx].segment_range[-1]):
                rowgrouparray |= self.segments[start_idx].get_rowgroups()
                self._record_segment_access_inf(start_idx, self.segments[start_idx].get_rowgroups())
            else:
                rowgrouparray |= start_search_func(max(start, self.segments[start_idx].segment_range[0])
                                                          , self.segments[start_idx].segment_range[-1])
                self._record_segment_access_inf(start_idx, start_search_func(max(start, self.segments[start_idx].segment_range[0])
                                                          , self.segments[start_idx].segment_range[-1]))
            # end
            if self.segments[end_idx].is_contained_by(self.segments[end_idx].segment_range[0], end):
                rowgrouparray |= self.segments[end_idx].get_rowgroups()
                self._record_segment_access_inf(end_idx, self.segments[end_idx].get_rowgroups())
            else:
                rowgrouparray |= end_search_func(self.segments[end_idx].segment_range[0]
                                                        , min(end, self.segments[end_idx].segment_range[1]))
                self._record_segment_access_inf(end_idx,
                                                end_search_func(self.segments[end_idx].segment_range[0]
                                                                , min(end, self.segments[end_idx].segment_range[1])))

        return rowgrouparray

    #todo other file type
    def indexParquet(self):
        """
        遍历self.file对应的parquet文件
        :return:
        datas：字典，key是self.column属性的值，value是值出现过的rowgroup集合
        _min：self.file中self.column属性的最小值
        _max：self.file中self.column属性的最大值
        num_of_row_groups：self.file中行组的个数
        """
        # get files
        # read data {column:{value:rowGroup}} todo: only numerical type
        datas = {}
        table = pp.ParquetFile(self.file)
        num_of_row_groups = table.num_row_groups
        for row_group_index in range(num_of_row_groups):
            row_group_contents = table.read_row_group(row_group_index, columns=[self.column])
            for record in row_group_contents.column(self.column):
                if str(record) == 'None':
                    continue
                record = getRecord(record)
                if record not in datas:
                    datas[record] = bitarray(num_of_row_groups)
                    datas[record].setall(0)
                datas[record][row_group_index] = 1
        return datas, num_of_row_groups

    def workloadRegenerateParquet(self, segs, workload_partition):
        # datas = {seg:{value:rowgroup}}
        datas = {}
        rgs = set()
        segs_2_assign_p = []
        for seg in segs:
            if workload_partition[seg] == 0:
                continue
            segs_2_assign_p.append(seg)
            datas[seg] = {}
            for subseg in seg.sub_segments:
                rgs = rgs.union(subseg.get_row_group_set())
        segs = segs_2_assign_p
        # get files
        # read data {column:{value:rowGroup}} todo: only numerical type
        # data {}
        table = pp.ParquetFile(self.file)
        num_of_row_groups = table.num_row_groups
        real_num_of_row_groups = self.segments[0].sub_segments[0].num_of_blocks()
        #print("Read blocks: {}, total blocks: {}".format(len(rgs), num_of_row_groups))
        if len(segs) <= 0:
            return datas, real_num_of_row_groups
        data, num_of_row_groups = self.indexParquet()
        sorted_segs = sorted(segs, key=lambda x:x.segment_range[0])
        seg_idx = 0
        for _ in sorted(data.keys()):
            if seg_idx >= len(segs):
                break
            present_seg = sorted_segs[seg_idx]
            if _ < present_seg.segment_range[0]:
                continue
            if _ >= present_seg.segment_range[0] and _ <= present_seg.segment_range[1]:
                datas[present_seg][_] = data[_]
            else:
                while True:
                    seg_idx += 1
                    if seg_idx >= len(segs):
                        #print("Wrong key: {}, not seg satisfied".format(_))
                        break
                    present_seg = sorted_segs[seg_idx]
                    if _ < present_seg.segment_range[0]:
                        break
                    if _ >= present_seg.segment_range[0] and _ <= present_seg.segment_range[1]:
                        datas[present_seg][_] = data[_]
                        break
        
        # for row_group_index in rgs:
        #     if row_group_index >= num_of_row_groups:
        #         continue
        #     row_group_contents = table.read_row_group(row_group_index, columns=[self.column])
        #     for record in row_group_contents.column(self.column):
        #         if str(record) == 'None':
        #             continue
        #         record = getRecord(record)
        #         for seg in segs:
        #             if record < seg.segment_range[0] or record > seg.segment_range[1]:
        #                 continue
        #             if record not in datas[seg]:
        #                 datas[seg][record] = bitarray(real_num_of_row_groups)
        #                 datas[seg][record].setall(0)
        #             datas[seg][record][row_group_index] = 1
        #             break

        return datas, real_num_of_row_groups

    def insertParquet(self, segindex):
        """
        遍历第segindex个segement对应的parquet块
        :return:
        datas：字典，key是self.column属性的值，value是值出现过的rowgroup集合
        _min：self.file中self.column属性的最小值
        _max：self.file中self.column属性的最大值
        num_of_row_groups：self.file中行组的个数
        """
        rgs = set()
        for subseg in self.segments[segindex].sub_segments:
            rgs = rgs.union(subseg.get_row_group_set())
        # get files
        # read data {column:{value:rowGroup}} todo: only numerical type
        datas = {}
        table = pp.ParquetFile(self.file)
        num_of_row_groups = table.num_row_groups
        real_num_of_row_groups = self.segments[segindex].sub_segments[0].num_of_blocks()
        for row_group_index in rgs:
            if row_group_index >= num_of_row_groups:
                continue
            row_group_contents = table.read_row_group(row_group_index, columns=[self.column])
            for record in row_group_contents.column(self.column):
                if str(record) == 'None':
                    continue
                record = getRecord(record)
                if record < self.segments[segindex].segment_range[0] or record > self.segments[segindex].segment_range[1]:
                    continue
                if record not in datas:
                    datas[record] = bitarray(real_num_of_row_groups)
                    datas[record].setall(0)
                datas[record][row_group_index] = 1
        for row_group_index in rgs:
            tempdata = self.insertdata.get(row_group_index, set())
            for record in tempdata:
                if record < self.segments[segindex].segment_range[0] or record > self.segments[segindex].segment_range[1]:
                    continue
                if record not in datas:
                    datas[record] = bitarray(real_num_of_row_groups)
                    datas[record].setall(0)
                datas[record][row_group_index] = 1
        return datas, real_num_of_row_groups

    #data：一个set，key是value，value是定位到file + rowGroup的信息
    def segmentData(self, data, num_of_row_groups):
        """
        :param data: 字典，key是属性存在的值，value是值出现的file+rowgroup集合
        :return:
        """
        # make segments
        segments = []
        rowgroups = []
        sl_high = sys.maxsize
        sl_low = 0
        segment = []
        rowgroup = bitarray(num_of_row_groups)
        rowgroup.setall(0)
        last_rgs = bitarray(num_of_row_groups)
        last_rgs.setall(0)
        y = 0
        prekey = None
        sort_data_keys = sorted(data.keys())
        total_gap = 0
        learned_gap = 0
        gap_list = []
        for key in sort_data_keys:
            belonged_rg = data[key]
            if 0 == len(segment):
                segment.append(key)
                rowgroup |= belonged_rg
                last_rgs = belonged_rg
                y = 0
            else:
                _y = y
                if prekey != None and key-prekey > 1:
                    total_gap += (key-prekey-1)
                    gap_list.append(key-prekey-1)
                    # _y += 2
                    if count_or(last_rgs, belonged_rg) > args.largegapth:
                        _y += 2
                    else:
                        _y += 1
                else:
                    if not subset(belonged_rg, last_rgs):
                        _y += 1
                _sl = _y / (key - segment[0])
                if _sl > sl_high or _sl < sl_low or (key - segment[-1]) > int(args.sieve_gap_percent * (sort_data_keys[-1] - sort_data_keys[0])) or (args.segment_error == 1 and _y != y):#最后一个条件新加的应对gap
                    # new segment
                    learned_gap += (key - segment[-1] - 1)
                    segments.append(segment)
                    rowgroups.append(rowgroup)
                    if len(segment) == 1:
                        tempsl = 1
                    else:
                        if y != 0:
                            tempsl = y / (segment[-1] - segment[0])
                        else:
                            tempsl = 1 / (segment[-1] - segment[0] + 1)
                    self.segments.append(Segment(tempsl, (segment[0], segment[-1])))
                    sl_high = sys.maxsize
                    sl_low = 0
                    segment = [key]
                    rowgroup = copy.copy(belonged_rg)
                    last_rgs = belonged_rg
                    y = 0
                else:
                    # update
                    _sl_high = (_y + args.segment_error) / (key - segment[0])
                    _sl_low = (_y - args.segment_error) / (key - segment[0])
                    sl_high = min(sl_high, _sl_high)
                    sl_low = max(sl_low, _sl_low)
                    segment.append(key)
                    rowgroup |= belonged_rg
                    last_rgs = belonged_rg
                    y = _y
            prekey = key
        # not global gap
        if len(segment) == 1:
            tempsl = 1
        else:
            if y != 0:
                tempsl = y / (segment[-1] - segment[0])
            else:
                tempsl = 1 / (segment[-1] - segment[0] + 1)
        rowgroups.append(rowgroup)
        segments.append(segment)
        self.segments.append(Segment(tempsl, (segment[0], segment[-1])))
        return segments, rowgroups, [sort_data_keys[0], sort_data_keys[-1]]


    def insertSegmentData(self, data, num_of_row_groups):
        """
        :param data: 字典，key是属性存在的值，value是值出现的file+rowgroup集合
        :return:
        """
        # make segments
        tempsegs = []
        segments = []
        rowgroups = []
        sl_high = sys.maxsize
        sl_low = 0
        segment = []
        rowgroup = bitarray(num_of_row_groups)
        rowgroup.setall(0)
        last_rgs = bitarray(num_of_row_groups)
        last_rgs.setall(0)
        y = 0
        prekey = None
        sort_data_keys = sorted(data.keys())
        total_gap = 0
        learned_gap = 0
        gap_list = []
        for key in sort_data_keys:
            belonged_rg = data[key]
            if 0 == len(segment):
                segment.append(key)
                rowgroup |= belonged_rg
                last_rgs = belonged_rg
                y = 0
            else:
                _y = y
                if prekey != None and key-prekey > 1:
                    total_gap += (key-prekey-1)
                    gap_list.append(key-prekey-1)
                    # _y += 2
                    if count_or(last_rgs, belonged_rg) > args.largegapth:
                        _y += 2
                    else:
                        _y += 1
                else:
                    if not subset(belonged_rg, last_rgs):
                        _y += 1
                _sl = _y / (key - segment[0])
                if _sl > sl_high or _sl < sl_low or (key - segment[-1]) > int(args.sieve_gap_percent * (sort_data_keys[-1] - sort_data_keys[0])) or (args.segment_error == 1 and _y != y):#最后一个条件新加的应对gap
                    # new segment
                    learned_gap += (key - segment[-1] - 1)
                    segments.append(segment)
                    rowgroups.append(rowgroup)
                    if len(segment) == 1:
                        tempsl = 1
                    else:
                        if y != 0:
                            tempsl = y / (segment[-1] - segment[0])
                        else:
                            tempsl = 1 / (segment[-1] - segment[0] + 1)
                    tempsegs.append(Segment(tempsl, (segment[0], segment[-1])))
                    sl_high = sys.maxsize
                    sl_low = 0
                    segment = [key]
                    rowgroup = copy.copy(belonged_rg)
                    last_rgs = belonged_rg
                    y = 0
                else:
                    # update
                    _sl_high = (_y + args.segment_error) / (key - segment[0])
                    _sl_low = (_y - args.segment_error) / (key - segment[0])
                    sl_high = min(sl_high, _sl_high)
                    sl_low = max(sl_low, _sl_low)
                    segment.append(key)
                    rowgroup |= belonged_rg
                    last_rgs = belonged_rg
                    y = _y
            prekey = key
        # not global gap
        if len(segment) == 1:
            tempsl = 1
        else:
            if y != 0:
                tempsl = y / (segment[-1] - segment[0])
            else:
                tempsl = 1 / (segment[-1] - segment[0] + 1)
        rowgroups.append(rowgroup)
        segments.append(segment)
        tempsegs.append(Segment(tempsl, (segment[0], segment[-1])))
        return segments, rowgroups, [sort_data_keys[0], sort_data_keys[-1]], tempsegs

    def indexOnTheLake(self, data, segments, column):
        # make column directory
        if not os.path.exists(self.index_directory + column + "/"):
            os.mkdir(self.index_directory + column + "/")
        # write root todo: line->offset
        f = open(self.index_directory + column + "/" + "root", "w+", encoding="utf-8")
        # todo: make b+ tree
        for segment in segments:
            f.write("{},{}\n".format(segment[0], segment[-1]))
        f.close()
        # write file
        for segment in segments:
            f = open(self.index_directory + column + "/" + "{}-{}".format(segment[0], segment[-1]), "w+", encoding="utf-8")
            # record learned index y = ax + b
            a = (len(segment) - 1) / (segment[-1] - segment[0])
            b = 1 # first line for learned index parameter
            f.write("{},{}\n".format(a, b))
            # record data
            for record in segment:
                paths = ""
                for _ in data[record]:
                    paths += _ + "|"
                    # if _ != data[record][-1]:
                    #     paths += _ + "|"
                    # else:
                    #     paths += _
                f.write("{},{}\n".format(record, paths))
            f.close()

    def update(self, _value, rgid):
        # new block
        self.insertnumaftreg += 1
        if rgid not in self.insertdata:
            self.insertdata[rgid] = set()
        self.insertdata[rgid].add(_value)
        curfile_rgnum = self.segments[0].sub_segments[0].num_of_blocks()
        if rgid >= curfile_rgnum:
            for i in range(len(self.segments)):
                for j in range(len(self.segments[i].sub_segments)):
                    self.segments[i].sub_segments[j].row_groups.append(0)

        insertflag = False
        for segindex in range(len(self.segments)):
            seg = self.segments[segindex]
            if _value >= seg.segment_range[0] and _value <= seg.segment_range[1]:
                insertflag = True
                subsegment = seg.sub_segments[seg.find_subsegment_idx(_value)]
                subsegment.add_row_group(rgid)
                # block density
                current_block_density = sum([_.get_row_group_nums() for _ in seg.sub_segments]) / (
                        curfile_rgnum * len(seg.sub_segments))
                if seg.insert_threshold < 0.05:
                    if current_block_density > seg.insert_threshold * 3:
                        self.regenerateIndex(segindex)
                        self.insertnumaftreg = 0
                else:
                    if current_block_density > seg.insert_threshold + 0.15:
                        self.regenerateIndex(segindex)
                        self.insertnumaftreg = 0
                break

    def regenerate_target_segs(self, segs, workload_partition):
        """
         遍历segement对应的parquet块
         :return:
         datas：字典，key是self.column属性的值，value是值出现过的rowgroup集合
         _min：self.file中self.column属性的最小值
         _max：self.file中self.column属性的最大值
         num_of_row_groups：self.file中行组的个数
         """
        #print("Total segs is {}, changed segs is {}".format(len(self.segments), len(segs)))
        cur_time = time.time()
        data, num_of_row_groups = self.workloadRegenerateParquet(segs, workload_partition)
        #print("obtain reading regenerate parquet time is {} s".format(time.time() - cur_time))

        cur_time = time.time()
        for seg in segs:
            rgs = seg.get_rowgroups()
            seg.sub_segments.clear()
            if workload_partition[seg] == 0:
                seg.build_middle_layer(workload_partition[seg], num_of_row_groups)
                seg.sub_segments[0].row_groups = rgs
            else:
                seg.build_middle_layer(workload_partition[seg], num_of_row_groups)
                for key in data[seg].keys():
                    seg.sub_segments[seg.find_subsegment_idx(key)].row_groups |= data[seg][key]
        #print("obtain assigning block time is {} s".format(time.time() - cur_time))
            # for key in range(seg.segment_range[0], seg.segment_range[-1]):
            #     if key in data[seg]:
            #         seg.sub_segments[seg.find_subsegment_idx(key)].row_groups |= data[seg][key]



    def assign_partition_num(self, segs, workload_inf, left_partition_num):

        #print("Total number of segs is: {}, Present Partition Num is {}".format(len(segs), left_partition_num))

        workload_based_score = {}
        total_workload_score = 0
        for seg in segs:
            if seg not in workload_inf:
                workload_based_score[seg] = 0
            else:
                workload_based_score[seg] = workload_inf[seg] * seg.get_rowgroups().count(1) * seg.seg_range()
                total_workload_score += workload_based_score[seg]

        workload_partition = {}

        ideal_segs = set()
        has_ideal_seg = True
        total_workload_score_bak = total_workload_score
        left_partition_num_bak = left_partition_num
        while has_ideal_seg:
            has_ideal_seg = False
            for seg in segs:
                if total_workload_score == 0:
                    break
                re_assgigned_partition_num = int(
                    left_partition_num * (workload_based_score[seg] / total_workload_score))
                ideal_partition_num = (seg.segment_range[-1] - seg.segment_range[0]) * seg.slope
                if ideal_partition_num == 0:
                    ideal_partition_num = 1
                if re_assgigned_partition_num > ideal_partition_num:
                    has_ideal_seg = True
                    ideal_segs.add(seg)
                    workload_partition[seg] = ideal_partition_num
                    left_partition_num -= ideal_partition_num
                    total_workload_score -= workload_based_score[seg]

        # if total_workload_score != 0:
        #     for _ in ideal_segs:
        #         if _ in segs:
        #             segs.remove(_)
        if total_workload_score == 0:
            total_workload_score = total_workload_score_bak
            left_partition_num = left_partition_num_bak
            ideal_segs.clear()

        #print("Ideals segs are: {}, assigned partition num is {}".format([self.segments.index(_) for _ in ideal_segs], [workload_partition[_] for _ in ideal_segs]))

        if total_workload_score == 0:
            return None, None

        # print("Ideal seg ids are {}".format([self.segments.index(_) for _ in ideal_segs]))
        left_segs = []
        for seg in segs:
            if seg not in ideal_segs:
                left_segs.append(seg)
                workload_partition[seg] = left_partition_num * (workload_based_score[seg] / total_workload_score)
                if abs(workload_partition[seg] - seg.partition_num()) < 1:
                    workload_partition[seg] = seg.partition_num()

       # print("left segs are:{}, assigned partition num is {}".format([self.segments.index(_) for _ in left_segs], [workload_partition[_] for _ in left_segs]))
        # print("Modified seg ids are {}".format([self.segments.index(_) for _ in workload_partition.keys()]))

        # for seg in segs:
        #     if seg not in ideal_segs:
        #         workload_partition[seg] = int(left_partition_num * (workload_based_score[seg] / total_workload_score))

        # filter segments need to be updated (greedy)
        # sort by number of changed partitions

        # block_score = {}
        # for seg in self.segments:
        #     seg_blocks = seg.get_rowgroup_id()
        #     for _ in seg_blocks:
        #         if _ not in block_score:
        #             block_score[_] = 0
        #         block_score[_] += 1
        #
        # seg_cost = {}
        # for seg in self.segments:
        #     seg_cost[seg] = sum([1 / block_score[_] for _ in seg.get_rowgroup_id()])
        #
        # # for seg in workload_partition.keys():
        # #     #print(self.segments.index(seg))
        # #     #print(seg_cost[seg])
        #
        # segs_by_update_degree = [seg for seg, p in
        #                          sorted(workload_partition.items(), key=lambda item: abs(item[1] - item[0].partition_num()) / seg_cost[item[0]])]

        segs_by_update_degree = [_[0]  for _ in workload_partition.items()]

        return segs_by_update_degree, workload_partition

    def _obtain_workload_feature(self, prelogfile):
        # access_feature: recorded with files
        workload_inf = {}
        for seg in self.segments:
            workload_inf[seg] = 0

        if isinstance(prelogfile, str):
            f = open(prelogfile, "r+", encoding="UTF-8")
            for line in f:
                if "selectivity" in line or "Selectivity" in line:
                    continue
                elif "range" in line or "point" in line:
                    tempv = line.strip().split(":")[1]
                    if "range" in line:
                        searchrange = [int(tempv.split(",")[0]), int(tempv.split(",")[1])]
                    else:
                        searchrange = [int(tempv), int(tempv)]
                for seg in self.segments:
                    if seg.intersect(searchrange[0], searchrange[1]):
                        workload_inf[seg] += 1
            f.close()
        elif isinstance(prelogfile, list):
            for _ in prelogfile:
                searchrange = [_[0], _[1]]
                for seg in self.segments:
                    if seg.intersect(searchrange[0], searchrange[1]):
                        workload_inf[seg] += 1

        # normalization by range
        avg_seg_length = float(sum([_.seg_range() for _ in self.segments]) / len(self.segments))

        # block_score
        block_score = {}
        for seg in self.segments:
            seg_blocks = seg.get_rowgroup_id()
            for _ in seg_blocks:
                if _ not in block_score:
                    block_score[_] = 0
                block_score[_] += 1

        # print("normalized seg ranges are {}".format([float(_.seg_range()) / avg_seg_length for _ in self.segments]))
        for seg in self.segments:
            seg_block_score = sum([1 / block_score[_] for _ in seg_blocks])
            # workload_inf[seg] = workload_inf[seg] / float(float(seg.seg_range()) / avg_seg_length) / seg_block_score
            workload_inf[seg] = workload_inf[seg] / seg.seg_range()
        # normalization by p_num
        # for seg in self.segments:
        #    workload_inf[seg] = workload_inf[seg] / len(seg.sub_segments)

        return workload_inf

    def workload_aware_update_filter_first(self, prelogfile):
        workload_inf = self._obtain_workload_feature(prelogfile=prelogfile)
        #print("present workload inf is : {}".format([workload_inf[_] for _ in workload_inf]))
        left_partition_num = args.partition_num

        # filter segments with avg access freq
        avg_access_freq = sum([workload_inf[_] for _ in workload_inf]) / len(workload_inf)
        #print("average acess freq is {}".format(avg_access_freq))
        segs_2_update = []
        workload_based_score = {}
        total_workload_score = 0

        block_score = {}
        for seg in self.segments:
            seg_blocks = seg.get_rowgroup_id()
            for _ in seg_blocks:
                if _ not in block_score:
                    block_score[_] = 0
                block_score[_] += 1

        for seg in self.segments:
            if seg not in workload_inf:
                continue
            else:
                if abs(workload_inf[seg] - avg_access_freq) > avg_access_freq * args.freq_threshold:
                    segs_2_update.append(seg)

                    seg_blocks = seg.get_rowgroup_id()
                    total_score = sum([1 / block_score[_] for _ in seg_blocks])

                    workload_based_score[seg] = workload_inf[seg] * seg.get_rowgroups().count(1) * seg.seg_range() * total_score
                    total_workload_score += workload_based_score[seg]
                else:
                    left_partition_num -= len(seg.sub_segments)

        workload_partition = {}
        # filter ideal segs
        total_workload_score_bak = total_workload_score
        left_partition_num_bak = left_partition_num
        ideal_segs = set()
        has_ideal_seg = True
        while has_ideal_seg:
            has_ideal_seg = False
            for seg in segs_2_update:
                if total_workload_score == 0:
                    break
                re_assgigned_partition_num = int(left_partition_num * (workload_based_score[seg] / total_workload_score))
                ideal_partition_num = int((seg.segment_range[-1] - seg.segment_range[0]) * seg.slope)
                if re_assgigned_partition_num > ideal_partition_num:
                    has_ideal_seg = True
                    ideal_segs.add(seg)
                    workload_partition[seg] = ideal_partition_num
                    left_partition_num -= ideal_partition_num
                    total_workload_score -= workload_based_score[seg]

        if total_workload_score != 0:
            for _ in ideal_segs:
                if _ in segs_2_update:
                    segs_2_update.remove(_)
        else:
            total_workload_score = total_workload_score_bak
            left_partition_num = left_partition_num_bak


        #print("Ideal seg ids are {}".format([self.segments.index(_) for _ in ideal_segs]))
        for seg in segs_2_update:
            # if seg not in ideal_segs:
            workload_partition[seg] = int(left_partition_num * (workload_based_score[seg] / total_workload_score))
        #print("Modified seg ids are {}".format([self.segments.index(_) for _ in workload_partition.keys()]))

        self.regenerate_target_segs(segs_2_update, workload_partition)

    def _benefit_estimation(self, _seg, segs, workload_partition, workload_inf):
        other_segs = [seg for seg in segs]
        if _seg in other_segs:
            other_segs.remove(_seg)

        # benefit from others
        avg_query_num = (sum([workload_inf[_] * _.seg_range() for _ in other_segs])) / len(other_segs)
        avg_block_num = (sum([_.get_rowgroups().count(1) for _ in other_segs])) / len(other_segs)
        avg_partition_num = (sum([len(_.sub_segments) for _ in other_segs]) ) / len(other_segs)
        avg_ideal_pnum = (sum([_.ideal_pnum for _ in other_segs]) ) / len(other_segs)
        block_per_query = (avg_block_num * (workload_partition[_seg] - _seg.partition_num()) / (len(other_segs)) /  avg_ideal_pnum)
        benefit1 = avg_query_num * block_per_query * len(other_segs) * 50000

#        print(
#            "Seg id: {}, change p num is {}, query_num is {}, block_num is {}, ideal_partition_num is {}, block_per_query is {}, benefit1 is {}".format(
#                self.segments.index(_seg), [_seg.partition_num(), workload_partition[_seg]],avg_query_num, avg_block_num, avg_ideal_pnum, block_per_query,
#               benefit1))

        # benefit from mine
        query_num = workload_inf[_seg] * _seg.seg_range()
        block_per_query = _seg.get_rowgroups().count(1) * (workload_partition[_seg] - _seg.partition_num() ) / _seg.ideal_pnum
        benefit2 = query_num * block_per_query * 50000
 #       print(
 #           "Seg id: {}, change p num is {}, query_num is {}, block_num is {}, partition_num is {}, block_per_query is {}, benefit is {}".format(
 #               self.segments.index(_seg), [_seg.partition_num(), workload_partition[_seg]], query_num, _seg.get_rowgroups().count(1), _seg.ideal_pnum,
 #               block_per_query, benefit2))

        return benefit2 - benefit1


    def _score_for_segs_by_workload(self, segs_by_update_degree, workload_partition, workload_inf):
        # cost
        block_score = {}
        for seg in segs_by_update_degree:
            # if workload_partition[seg] == 0 or workload_partition[seg] == 1:
            #     continue
            seg_blocks = seg.get_rowgroup_id()
            for _ in seg_blocks:
                if _ not in block_score:
                    block_score[_] = 0
                block_score[_] += 1
        # benefit
        increase_segs = []
        reduce_segs = []
        for seg in segs_by_update_degree:
            if seg.partition_num() > workload_partition[seg]:
                reduce_segs.append(seg)
            else:
                increase_segs.append(seg)

        for seg in segs_by_update_degree:
            if seg.partition_num() > workload_partition[seg]:
                # avg_query_num = (sum([workload_inf[_] * _.seg_range() for _ in self.segments]) - workload_inf[seg] * seg.seg_range()) / (len(self.segments) - 1)
                # avg_block_num = (sum([_.get_rowgroups().count(1) for _ in self.segments]) - seg.get_rowgroups().count(
                #     1)) / (len(self.segments) - 1)
                # avg_partition_num = (sum([len(_.sub_segments) for _ in self.segments]) - len(seg.sub_segments)) / (
                #             len(self.segments) - 1)
                # block_per_query = avg_block_num * (1 - avg_partition_num / (
                #             avg_partition_num + abs(seg.partition_num() - workload_partition[seg]) / (
                #                 len(self.segments) - 1)))
                # benefit = avg_query_num * block_per_query * (len(self.segments) - 1) *50000
                benefit = self._benefit_estimation(seg, increase_segs, workload_partition, workload_inf)
                seg.workload_benefit = benefit
                # print(
                #     "Reduce, Seg: {}, change p num is {}, query_num is {}, block_num is {}, partition_num is {}, block_per_query is {}, benefit is {}".format(
                #         self.segments.index(seg), [seg.partition_num(), workload_partition[seg]],avg_query_num, avg_block_num, avg_partition_num, block_per_query,
                #         benefit))
            else:
                # query_num = workload_inf[seg] * seg.seg_range()
                # block_per_query = seg.get_rowgroups().count(1) * (1 - seg.partition_num() / workload_partition[seg])
                # benefit = query_num * block_per_query * 50000
                benefit = self._benefit_estimation(seg, reduce_segs, workload_partition, workload_inf)
                seg.workload_benefit = benefit
                # print(
                #     "Add, Seg:{}, change p num is {}, query_num is {}, block_num is {}, partition_num is {}, block_per_query is {}, benefit is {}".format(
                #         self.segments.index(seg), [seg.partition_num(), workload_partition[seg]], query_num, seg.get_rowgroups().count(1), seg.partition_num(),
                #         block_per_query, benefit))

            cost = sum([1 / block_score[_] * 50000 for _ in segs_by_update_degree[0].get_rowgroup_id()])
            seg.workload_cost = cost

     #  # print("the length of segs 2 update before is {}".format(len(segs_by_update_degree)))
        segs_by_update_degree = sorted(segs_by_update_degree, key=lambda seg: seg.workload_benefit / seg.workload_cost)
      #  print("Benefits are :{}, costs are :{}".format([_.workload_benefit for _ in segs_by_update_degree], [_.workload_cost for _ in segs_by_update_degree]))
        return segs_by_update_degree

            # simple way
    # (sampling?) workload_inf:{seg_access_freq:{seg:freq}}
    def workload_aware_update(self, prelogfile):
        workload_inf = self._obtain_workload_feature(prelogfile=prelogfile)

        #("present workload inf is : {}".format([workload_inf[_] for _ in workload_inf]))
        if sum(list(workload_inf.values())) == 0:
            return self
        left_partition_num = args.partition_num
        segs_by_update_degree, workload_partition = self.assign_partition_num(self.segments, workload_inf, left_partition_num)
        if segs_by_update_degree is None:
            return self

        increase_segs = []
        reduce_segs = []
        for seg in segs_by_update_degree:
            if seg.partition_num() > workload_partition[seg]:
                reduce_segs.append(seg)
            else:
                increase_segs.append(seg)

        if len(reduce_segs) == 0 or len(increase_segs) == 0:
           # print("No need to regenerate segs!")
            return self


        segs_by_update_degree = self._score_for_segs_by_workload(segs_by_update_degree, workload_partition, workload_inf)
        # block_score = {}
        # for seg in self.segments:
        #     seg_blocks = seg.get_rowgroup_id()
        #     for _ in seg_blocks:
        #         if _ not in block_score:
        #             block_score[_] = 0
        #         block_score[_] += 1

        # filter (simplified)
        while True:
            if len(segs_by_update_degree) == 0:
                break

            increase_segs = []
            reduce_segs = []
            for seg in segs_by_update_degree:
                if seg.partition_num() > workload_partition[seg]:
                    reduce_segs.append(seg)
                else:
                    increase_segs.append(seg)

            if len(reduce_segs) == 0 or len(increase_segs) == 0:
              #  print("No need to regenerate segs!")
                return self

            # print("Benefits are : {}".format([seg.workload_benefit for seg in segs_by_update_degree]))
            #
            # print("Costs are : {}".format([seg.workload_cost for seg in segs_by_update_degree]))


            _seg = segs_by_update_degree[0]
            # if _seg.partition_num() > workload_partition[_seg]:
            #     avg_query_num = (sum([workload_inf[_]*_.seg_range() for _ in self.segments]) - workload_inf[_seg] * _seg.seg_range()) / (len(self.segments) - 1)
            #     avg_block_num = (sum([_.get_rowgroups().count(1) for _ in self.segments]) - _seg.get_rowgroups().count(1)) / (len(self.segments) - 1)
            #     avg_partition_num = (sum([len(_.sub_segments) for _ in self.segments]) - len(_seg.sub_segments)) / (len(self.segments) - 1)
            #     block_per_query = avg_block_num * (1 - avg_partition_num / (avg_partition_num + abs(_seg.partition_num() - workload_partition[_seg]) / (len(self.segments) - 1)))
            #     benefit = avg_query_num * block_per_query * 50000
            #     print("Reduce, Seg: {}, query_num is {}, block_num is {}, partition_num is {}, block_per_query is {}, benefit is {}".format(self.segments.index(_seg), avg_query_num, avg_block_num, avg_partition_num, block_per_query, benefit))
            # else:
            #     query_num = workload_inf[_seg] * _seg.seg_range()
            #     block_per_query  = _seg.get_rowgroups().count(1) * (1 - _seg.partition_num() / workload_partition[_seg])
            #     benefit = query_num * block_per_query * 50000
            #     print("Add, Seg:{}, query_num is {}, block_num is {}, partition_num is {}, block_per_query is {}, benefit is {}".format(self.segments.index(_seg), query_num, _seg.get_rowgroups().count(1), _seg.partition_num(), block_per_query, benefit))
            #
            # cost = sum([1 / block_score[_] * 50000 for _ in segs_by_update_degree[0].get_rowgroup_id()])
            # print("Cost is : {}".format(cost))
            # seg = segs_by_update_degree.pop(0)
            # if abs(seg.partition_num() - workload_partition[seg]) < args.p_num_change_threshold * args.partition_num:
           # print("benefit is : {}, cost is : {}".format(benefit, cost))
            if _seg.workload_benefit < _seg.workload_cost * args.partition_change_threshold:
            # if benefit < cost:
                # reassign
                left_partition_num -= segs_by_update_degree[0].partition_num()
                # print("Remove seg:{}, reduce partition num:{}, left partition num:{}".format(
                # self.segments.index(segs_by_update_degree[0]), segs_by_update_degree[0].partition_num(),
                # left_partition_num))
                segs_by_update_degree.pop(0)
                segs_by_update_degree, workload_partition = self.assign_partition_num(segs_by_update_degree, workload_inf, left_partition_num)
                if segs_by_update_degree is None:
               #     print("No satisfied blocks !")
                    return self

                increase_segs = []
                reduce_segs = []
                for seg in segs_by_update_degree:
                    if seg.partition_num() > workload_partition[seg]:
                        reduce_segs.append(seg)
                    else:
                        increase_segs.append(seg)

                if len(reduce_segs) == 0 or len(increase_segs) == 0:
                #    print("No need to regenerate segs!")
                    return self
                segs_by_update_degree = self._score_for_segs_by_workload(segs_by_update_degree, workload_partition,
                                                                         workload_inf)

            else:
          #      print("left segments are satisfied !")
                break

      #  print("regenerate segs are {}".format([self.segments.index(_) for _ in segs_by_update_degree]))
        # if benefit
        # regenerate
        self.regenerate_target_segs(segs_by_update_degree ,workload_partition)
        # if self.segments_regenerate_benefit(workload_inf, segs_by_update_degree, workload_partition) > args.benefit_improvement * self.segments_regenerate_cost(segs_by_update_degree, workload_partition):
        #
        #     # regenerate
        #     for seg in segs_by_update_degree:
        #         self.regenerate_target_seg(seg, workload_partition[seg])
        return self

    def segments_regenerate_cost(self, segs, workload_partition):
        cost = 0
        for seg in segs:
            cost += seg.get_rowgroups().count(1) * args.row_group_size + seg.seg_range() + workload_partition[seg]
        return cost

    def segments_regenerate_benefit(self, workload_inf, segs, workload_partition):
        benefit = 0
        for seg in segs:
            # access freq * seg false positive change

            # old false blocks
            old_false_partitions = 0
            if 1 / seg.slope >= seg.sub_segment_size:
                # bounded by error
                old_false_blocks = (1 - 1/2*args.segment_error) * seg.get_rowgroups().count(1) / seg.partition_num()
            else:
                old_false_blocks =  seg.get_rowgroups().count(1) / seg.partition_num()

            # new false blocks
            if 1 / seg.slope >=  max(int((seg.segment_range[1] - seg.segment_range[0] + 1) / workload_partition[seg]), 1):
                new_false_blocks = (1 - 1/2*args.segment_error) * seg.get_rowgroups().count(1) / workload_partition
            else:
                new_false_blocks = seg.get_rowgroups().count(1) / workload_partition

            benefit += (old_false_blocks - new_false_blocks) *workload_inf[seg] * args.row_group_size
            return benefit



    # #todo: verify
    # def worthy_regenerate(self, seg, new_partition_num, access_freq):
    #     old_partition_num = seg.partition_num()
    #     # regenerate_cost (scan reocrd time: scan all block records + map block 2 record + group records)
    #     regenerate_cots = seg.get_rowgroups().count(1) * args.row_group_size + seg.seg_range() + new_partition_num
    #     # regenerate_benefit train_model (access_freq * false positive * size)
    #     regenerate_benefit = access_freq *

class Reader:
    def __init__(self, index_directory):
        self.index_directory = index_directory if self.index_directory.endswith("/") else index_directory + "/"
        self.root_index = {}
        self.start()

    def start(self):
        columns = os.listdir(self.index_directory)
        column_files = [self.index_directory + _ for _ in columns]
        for column_file in column_files:
            column = column_file.split("/")[-1]
            self.root_index[column] = []
            f = open(column_file, "r+", encoding="utf-8")
            for line in f:
                # todo B+
                self.root_index[column].append(int(line.strip().split(",")[0]), int(line.strip().split(",")[1]))
            f.close()

    def indexFiles(self, column, value):
        # find file name
        segment = None
        for _ in self.root_index[column]:
            if value > _[0] and value < _[1]:
                segment = _
                break
        if segment is None:
       #     print("No such value")
            return
        file_name = self.index_directory + column + "/" + "{}-{}".format(segment[0], segment[-1])

        # predict line:
        # read learned index
        parameters = os.popen('sed -n {}p {}'.format(1, file_name)).read()
        parameters = parameters.strip().split(",")
        a = parameters[0], b = parameters[1]
        # predict position
        predicted_line = a * value + b
        # find real position
        predicted_line_content = os.popen('sed -n {}p {}'.format(predicted_line, file_name)).read()
        _value = predicted_line_content.strip().split(",")[0]
        if _value == value:
            return predicted_line_content.strip().split(",")[1]
        elif _value > value:
            while True:
                predicted_line -= 1
                predicted_line_content = os.popen('sed -n {}p {}'.format(predicted_line, file_name)).read()
                _value = predicted_line_content.strip().split(",")[0]
                if _value == value:
                    return predicted_line_content.strip().split(",")[1]
                elif _value < value:
                    return
        else:
            while True:
                predicted_line += 1
                predicted_line_content = os.popen('sed -n {}p {}'.format(predicted_line, file_name)).read()
                _value = predicted_line_content.strip().split(",")[0]
                if _value == value:
                    return predicted_line_content.strip().split(",")[1]
                elif _value > value:
                    return

if __name__ == "__main__":
    lakeIndex = LakeIndex(["orderkey"], "../../dataManager/tpch/data_50000/", "indexData", "serializedIndex")
    #lakeIndex.generateIndex()
    lakeIndex.generateIndexFromFile()
    result = lakeIndex.rough_range_search(327798978, 328416005)
    #print(len(result))
    #print(result)
