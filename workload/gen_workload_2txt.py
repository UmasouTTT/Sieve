import os
import random
import sys
sys.path.append("../")
from index.gapListIndex.minMaxIndex import *
from index.learnedIndexDemo.IndexOnTheLake import LakeIndex, RootLakeIndex
from index.gapListIndex.reversedIndex import ReversedIndex
from sklearn.mixture import GaussianMixture
from workload.util import *

def gen_workload(directory, column):
    """
    随机范围查+点查的负载生成，生成结果不会带opt索引的值
    :param directory:
    :param column:
    """
    files = os.listdir(directory)
    files = [directory + _ for _ in files]
    data_list = list()
    for file in files:
        table = pp.ParquetFile(file)
        num_of_row_groups = table.num_row_groups
        for row_group_index in range(num_of_row_groups):
            row_group_contents = table.read_row_group(row_group_index, columns=[column])
            for record in row_group_contents.column(column):
                # evaluate on int first todo: add other type
                if str(record) == 'None':
                    continue
                record = getRecord(record)
                data_list.append(record)
    data_list.sort()
    sizel = len(data_list)
    print("sizel is {}".format(sizel))
    selectivities = [0.00001, 0.0001, 0.001]
    cur_select_time = 1000
    for selectivity in selectivities:
        print("directory {}, column {}, selectivity {} start".format(directory, column, selectivity))
        for i in range(cur_select_time):
            step = int(sizel * selectivity)
            _start = random.randint(0, sizel - step)
            _end = min(_start + step, sizel - 1)
            print("range:{},{}".format(data_list[_start], data_list[_end]))
    # point gen
    for i in range(cur_select_time):
        _index = random.randint(0, sizel-1)
        print("point:{}".format(data_list[_index]))

def _obtain_data(directory, column):
    files = os.listdir(directory)
    files = [directory + _ for _ in files]
    individal_data = set()
    all_data = {}
    data_size = 0
    for file in files:
        table = pp.ParquetFile(file)
        num_of_row_groups = table.num_row_groups
        for row_group_index in range(num_of_row_groups):
            row_group_contents = table.read_row_group(row_group_index, columns=[column])
            for record in row_group_contents.column(column):
                # evaluate on int first todo: add other type
                if str(record) == 'None':
                    continue
                record = getRecord(record)
                data_size += 1
                if record not in all_data:
                    all_data[record] = 0
                all_data[record] += 1
    return all_data, sorted(all_data.keys()), data_size


def _real_center(data, target):
    for _ in range(0, len(data)):
        if data[_] >= target:
            return data[_]

    return data[-1]



# def gen_uniform_range_workload(directory, column, num_center=5, num_queries=50, selectivities=[0.00001, 0.0001, 0.001]):
#     data_list, recordmap, all_data = _obtain_data(directory, column)
#     print("Data range is {}-{}".format(data_list[0], data_list[-1]))
#     sizel = len(all_data)
#     print("sizel is {}, cardinality is {}".format(sizel, len(data_list)))
#     print("start fit Gauss model with {} gauss centers...".format(num_center))
#     gmm = GaussianMixture(n_components=num_center, random_state=6)
#     gmm.fit(np.array(all_data).reshape(-1, 1))
#     centers = gmm.means_.flatten()
#     centers = [_real_center(all_data, _) for _ in centers]
#     print("finish fitting! centers are: {}".format(centers))
#
#     skewed_queries = []
#     for _ in range(num_queries):
#         center = random.choice(centers)
#         range_size = random.choice(selectivities) * len(data_list)
#         range_start = all_data[max(all_data.index(center) - int(range_size/2), 0)]
#         range_end = all_data[min(all_data.index(center) + int(range_size/2), sizel-1)]
#
#         skewed_queries.append((range_start, range_end))
#
#         curset = set()
#         for i in range(range_start, range_end + 1):
#             if i in recordmap:
#                 curset = curset.union(recordmap[i])
#         print("range:{},{},{}".format(range_start, range_end, len(curset)))
#
#     return skewed_queries

def _find_key_range(data_dict, individual_data, key, step_size):
    # find start
    start_idx = individual_data.index(key)
    end_idx = start_idx
    start_step_size = step_size - data_dict[individual_data[start_idx]]
    end_step_size = step_size - data_dict[individual_data[end_idx]]
    while True:
        if start_idx <= 0 or start_step_size <= 0:
            break
        start_idx -= 1
        start_step_size -= data_dict[individual_data[start_idx]]
    while True:
        if end_idx >= len(individual_data)-1 or end_step_size <= 0:
            break
        end_idx += 1
        end_step_size -= data_dict[individual_data[end_idx]]

    return individual_data[start_idx], individual_data[end_idx]

def _random_find_center(data_dict, individual_data, data_size):
    center_idx = random.randint(0, data_size)
    center = individual_data[0]
    for _ in range(len(individual_data)):
        center = individual_data[_]
        center_idx -= data_dict[center]
        if center_idx <= 0:
            break
    assert center_idx <= 0
    return center




def generate_query_uniform(file, all_data, individual_data, data_size, selectivities=[0.00001], query_amount=1000):

    for selectivity in selectivities:
        print("selectivity {} start".format(selectivity))
        file.write("selectivity {} start\n".format(selectivity))

        for i in range(query_amount):
            # determin the cluster_bak center on each dimension
            cluster_center = []

            # center = random.choice(individual_data)
            center = _random_find_center(all_data, individual_data, data_size)
            cluster_center.append(center)

            range_size = selectivity * data_size
            range_lower, range_upper = _find_key_range(all_data, individual_data, center, range_size)

            # queries.append([range_lower, range_upper])

            print("range:{},{}".format(range_lower, range_upper))
            file.write("range:{},{}\n".format(range_lower, range_upper))

        return

def generate_query_point(file, all_data, individual_data, data_size, query_amount=1000):
    print("selectivity point start")
    file.write("selectivity point start\n")

    for i in range(query_amount):
        # determin the cluster_bak center on each dimension
        cluster_center = []

        # center = random.choice(individual_data)
        center = _random_find_center(all_data, individual_data, data_size)

        # queries.append([range_lower, range_upper])

        print("range:{},{}".format(center, center))
        file.write("range:{},{}\n".format(center, center))

    return

def generate_query_clustered_mix(file_train, file_test, all_data, individual_data, data_size, selectivities=[0.00001], randomseed=0, cluster_amount=50,
                             queries_in_each_cluster=10, percentage=1):
    file_train.write("Selectivity: {},{}\n".format(cluster_amount, queries_in_each_cluster))
    file_test.write("Selectivity: {},{}\n".format(cluster_amount, queries_in_each_cluster))
    random.seed(randomseed)
    # all_data, individual_data, data_size = _obtain_data(directory, column)
    # print("Data range is {}-{}".format(data_list[0], data_list[-1]))

    queries = []

    # for each cluster_bak
    for i in range(cluster_amount):

        # determin the cluster_bak center on each dimension
        cluster_center = []

        # center = random.choice(individual_data)
        center = _random_find_center(all_data, individual_data, data_size)
        cluster_center.append(center)

        for selectivity in selectivities:

            if selectivity == 0:
                range_lower = center
                range_upper  = center
                sigma = 10
            else:
                range_size = selectivity * data_size
                range_lower, range_upper = _find_key_range(all_data, individual_data, center, range_size)
                sigma = selectivity * data_size

            # for each query
            for k in range(queries_in_each_cluster):
                # determine if to let this query dimension invalid by percentage (i.e., cover the entire domain)
                possibility = random.uniform(0, 1)
                if possibility > percentage:
                    lower1D = individual_data[0]
                    upper1D = individual_data[-1]
                    queries.append([lower1D, upper1D])
                else:
                    # determin the lower bound
                    lower1D = int(random.gauss(range_lower, sigma))
                    upper1D = int(random.gauss(range_upper, sigma))
                    if lower1D <= individual_data[0]:
                        lower1D = individual_data[0]
                    if lower1D >= individual_data[-1]:
                        lower1D = individual_data[-1]
                    if upper1D <= individual_data[0]:
                        upper1D = individual_data[0]
                    if upper1D >= individual_data[-1]:
                        upper1D = individual_data[-1]
                    if lower1D > upper1D:
                        lower1D, upper1D = upper1D, lower1D
                    queries.append([lower1D, upper1D])

                if selectivity == 0:
                    lower1D = random.choice([lower1D, upper1D])
                    print("range:{},{}".format(lower1D, lower1D))
                    file_train.write("range:{},{}\n".format(lower1D, lower1D))
                else:
                    print("range:{},{}".format(lower1D, upper1D))
                    file_train.write("range:{},{}\n".format(lower1D, upper1D))

            for k in range(queries_in_each_cluster):
                # determine if to let this query dimension invalid by percentage (i.e., cover the entire domain)
                possibility = random.uniform(0, 1)
                if possibility > percentage:
                    lower1D = individual_data[0]
                    upper1D = individual_data[-1]
                    queries.append([lower1D, upper1D])
                else:
                    # determin the lower bound
                    lower1D = int(random.gauss(range_lower, sigma))
                    upper1D = int(random.gauss(range_upper, sigma))
                    if lower1D <= individual_data[0]:
                        lower1D = individual_data[0]
                    if lower1D >= individual_data[-1]:
                        lower1D = individual_data[-1]
                    if upper1D <= individual_data[0]:
                        upper1D = individual_data[0]
                    if upper1D >= individual_data[-1]:
                        upper1D = individual_data[-1]
                    if lower1D > upper1D:
                        lower1D, upper1D = upper1D, lower1D
                    queries.append([lower1D, upper1D])

                if selectivity == 0:
                    lower1D = random.choice([lower1D, upper1D])
                    print("range:{},{}".format(lower1D, lower1D))
                    file_test.write("range:{},{}\n".format(lower1D, lower1D))
                else:
                    print("range:{},{}".format(lower1D, upper1D))
                    file_test.write("range:{},{}\n".format(lower1D, upper1D))

    # return queries
    return


def generate_query_clustered(file, directory, column, all_data, individual_data, data_size, selectivities=[0.00001], randomseed=0, cluster_amount=50,
                             queries_in_each_cluster=10, percentage=1):

    random.seed(randomseed)
    # all_data, individual_data, data_size = _obtain_data(directory, column)
    # print("Data range is {}-{}".format(data_list[0], data_list[-1]))

    queries = []

    for selectivity in selectivities:
        if selectivity <= 0.00000001:
            print("selectivity point start")
            file.write("selectivity point start\n")
        else:
            print("selectivity {} start".format(selectivity))
            file.write("selectivity {} start\n".format(selectivity))
    # for each cluster_bak
        for i in range(cluster_amount):

            # determin the cluster_bak center on each dimension
            cluster_center = []

            # center = random.choice(individual_data)
            center = _random_find_center(all_data, individual_data, data_size)
            cluster_center.append(center)

            range_size = selectivity * data_size
            range_lower, range_upper = _find_key_range(all_data, individual_data, center, range_size)
            # range_lower = all_data[max(all_data.index(center) - int(range_size / 2), 0)]
            # range_upper = all_data[min(all_data.index(center) + int(range_size / 2), len(all_data) - 1)]
            # query_range = random.randrange(len(all_data) - 1)
            # range_lower = max(center - int(query_range/2), 0)
            # range_upper = min(center + int(query_range/2), all_data[-1])

            sigma = selectivity * data_size

            # for each query
            for k in range(queries_in_each_cluster):

                # determine if to let this query dimension invalid by percentage (i.e., cover the entire domain)
                possibility = random.uniform(0, 1)
                if possibility > percentage:
                    lower1D = individual_data[0]
                    upper1D = individual_data[-1]
                    queries.append([lower1D, upper1D])
                else:
                    # determin the lower bound
                    lower1D = int(random.gauss(range_lower, sigma))
                    upper1D = int(random.gauss(range_upper, sigma))
                    if lower1D <= individual_data[0]:
                        lower1D = individual_data[0]
                    if lower1D >= individual_data[-1]:
                        lower1D = individual_data[-1]
                    if upper1D <= individual_data[0]:
                        upper1D = individual_data[0]
                    if upper1D >= individual_data[-1]:
                        upper1D = individual_data[-1]
                    if lower1D > upper1D:
                        lower1D, upper1D = upper1D, lower1D
                    queries.append([lower1D, upper1D])

                # curset = set()
                # for i in range(lower1D, upper1D + 1):
                #     if i in recordmap:
                #         curset = curset.union(recordmap[i])

                # print("range:{},{},{}".format(lower1D, upper1D, len(curset)))
                print("range:{},{}".format(lower1D, upper1D))
                file.write("range:{},{}\n".format(lower1D, upper1D))

    # return queries
    return

def generate_point_query_clustered(file, directory, column, all_data, individual_data, data_size, randomseed=0, cluster_amount=50,
                             queries_in_each_cluster=10, percentage=1):

    random.seed(randomseed)
    # all_data, individual_data, data_size = _obtain_data(directory, column)
    # print("Data range is {}-{}".format(data_list[0], data_list[-1]))

    queries = []



    print("selectivity point start")
    file.write("selectivity point start\n")

    # for each cluster_bak
    for i in range(cluster_amount):

        # determin the cluster_bak center on each dimension
        cluster_center = []

        # center = random.choice(individual_data)
        center = _random_find_center(all_data, individual_data, data_size)
        cluster_center.append(center)

        range_size = 1
        range_lower = center
        range_upper = center
        # query_range = random.randrange(len(all_data) - 1)
        # range_lower = max(center - int(query_range/2), 0)
        # range_upper = min(center + int(query_range/2), all_data[-1])

        sigma = 10

        # for each query
        for k in range(queries_in_each_cluster):

            # determine if to let this query dimension invalid by percentage (i.e., cover the entire domain)
            possibility = random.uniform(0, 1)
            if possibility > percentage:
                lower1D = individual_data[0]
                upper1D = individual_data[-1]
                queries.append([lower1D, upper1D])
            else:
                # determin the lower bound
                lower1D = int(random.gauss(range_lower, sigma))
                upper1D = int(random.gauss(range_upper, sigma))
                if lower1D <= individual_data[0]:
                    lower1D = individual_data[0]
                if lower1D >= individual_data[-1]:
                    lower1D = individual_data[-1]
                if upper1D <= individual_data[0]:
                    upper1D = individual_data[0]
                if upper1D >= individual_data[-1]:
                    upper1D = individual_data[-1]
                if lower1D > upper1D:
                    lower1D, upper1D = upper1D, lower1D
                queries.append([lower1D, upper1D])

            # curset = set()
            # for i in range(lower1D, upper1D + 1):
            #     if i in recordmap:
            #         curset = curset.union(recordmap[i])

            # print("range:{},{},{}".format(lower1D, upper1D, len(curset)))
            print("range:{},{}".format(lower1D, upper1D))
            file.write("range:{},{}\n".format(lower1D, lower1D))

    # return queries
    return

def gen_uniform_workload(file_train, file_test, all_data, individual_data, data_size, selectivities=[0.00001, 0], train_query_amount=1000, test_query_amount=100):
    sizel = len(individual_data)
    for selectivity in selectivities:
        print("selectivity {} start".format(selectivity))
        file_train.write("selectivity {} start\n".format(selectivity))
        file_test.write("selectivity {} start\n".format(selectivity))
        if selectivity == 0:
            select_length = 1
        else:
            select_length = int(selectivity * sizel)

        train_loopstep = int(sizel / train_query_amount)
        test_loopstep = int(sizel / test_query_amount)

        train_start = random.randint(0, train_loopstep-1)
        test_start = random.randint(0, test_loopstep-1)

        for _ in range(train_query_amount):
            curends = min(train_start + select_length, sizel - 1)
            print("range:{},{}".format(individual_data[train_start], individual_data[curends]))
            file_train.write("range:{},{}\n".format(individual_data[train_start], individual_data[curends]))
            train_start += train_loopstep

        for _ in range(test_query_amount):
            curends = min(test_start + select_length, sizel - 1)
            print("range:{},{}".format(individual_data[test_start], individual_data[curends]))
            file_test.write("range:{},{}\n".format(individual_data[test_start], individual_data[curends]))
            test_start += test_loopstep



def gen_range_workload_with_selectivity(file, directory, column, selectivities=[0.00001]):
    """
    较为均匀的范围查负载生成，因为照顾了域值范围内每个均匀的小范围，生成结果带opt索引的值
    :param directory:
    :param column:
    :return:
    """
    # 生成这样的负载，列出所有唯一的值，选择度就是唯一值向后推的个数，然后选择500个查询。步长为切割为500份。
    data_list, all_data = _obtain_data(directory, column)
    sizel = len(all_data)
    print("sizel is {}".format(sizel))
    selectlen = [int(v * sizel) for v in selectivities]
    workload = [[] for i in range(3)]
    loopstep = int(sizel / 500)
    print("loop step is {}".format(loopstep))
    print("cur select step is {}".format(selectlen))
    curstart = random.randint(0, loopstep-1)
    while curstart < sizel:
        curends = [min(curstart + v, sizel - 1) for v in selectlen]
        for i in range(3):
            workload[i].append([data_list[curstart], data_list[curends[i]]])
        curstart += loopstep
    for j in range(3):
        selectivity = selectivities[j]
        if selectivity <= 0.0000001:
            print("selectivity point start")
            file.write("selectivity point start\n")
        else:
            print("selectivity {} start".format(selectivity))
            file.write("selectivity {} start\n".format(selectivity))

        for i in range(len(workload[0])):
            print("range:{},{}".format(workload[j][i][0], workload[j][i][1]))
            file.write("range:{},{}\n".format(workload[j][i][0], workload[j][i][1]))



def gen_range_workload(directory, column):
    """
    较为均匀的范围查负载生成，因为照顾了域值范围内每个均匀的小范围，生成结果带opt索引的值
    :param directory:
    :param column:
    :return:
    """
    # 生成这样的负载，列出所有唯一的值，选择度就是唯一值向后推的个数，然后选择500个查询。步长为切割为500份。
    data_list, recordmap, all_data = _obtain_data(directory, column)
    sizel = len(data_list)
    def getoptres(sindex, eindex):
        curset = set()
        for i in range(sindex, eindex+1):
            curset = curset.union(recordmap[data_list[i]])
        return len(curset)
    print("sizel is {}".format(sizel))
    selectivities = [0.00001, 0.0001, 0.001]
    selectlen = [int(v * sizel) for v in selectivities]
    workload = [[] for i in range(3)]
    optres = [[] for i in range(3)]
    loopstep = int(sizel / 500)
    print("loop step is {}".format(loopstep))
    print("cur select step is {}".format(selectlen))
    curstart = random.randint(0, loopstep-1)
    while curstart < sizel:
        curends = [min(curstart + v, sizel - 1) for v in selectlen]
        for i in range(3):
            workload[i].append([data_list[curstart], data_list[curends[i]]])
            optres[i].append(getoptres(curstart, curends[i]))
        curstart += loopstep
    for j in range(3):
        print("select {} workload".format(j+1))
        for i in range(len(workload[0])):
            print("search range is {}-{}, opt res is {}".format(workload[j][i][0], workload[j][i][1], optres[j][i]))
        print("opt avg is {}".format(sum(optres[j]) / len(optres[j])))

def gen_workload_opt(directory, column):
    """
    较为均匀的点查负载生成，因为照顾了域值范围内每个均匀的小范围，生成结果带opt索引的值
    :param directory:
    :param column:
    """
    files = os.listdir(directory)
    files = [directory + _ for _ in files]
    data_list = list()
    kvmap = {}
    for file in files:
        table = pp.ParquetFile(file)
        num_of_row_groups = table.num_row_groups
        for row_group_index in range(num_of_row_groups):
            row_group_contents = table.read_row_group(row_group_index, columns=[column])
            for record in row_group_contents.column(column):
                # evaluate on int first todo: add other type
                if str(record) == 'None':
                    continue
                record = getRecord(record)
                if record not in kvmap:
                    kvmap[record] = set()
                data_list.append(record)
                kvmap[record].add(file + "_" + str(row_group_index))
    data_list.sort()
    #生成2000个点查，步长为data_list长度/2000
    datal = len(data_list)
    step = int(datal / 2000)
    curindex = 0
    while curindex < datal:
        _key = data_list[curindex]
        _len = len(kvmap[_key])
        print("key is:{}".format(_key))
        curindex += step



if __name__=="__main__":

# *************************************************Cluster********************************************************

    directory = "/mydata/data/Maps/"
    f = open("./maps_workloadAware.workload", "w+")
    print("Start read data {}......".format(directory))
    all_data, individual_data, data_size = _obtain_data(directory, "lon")
    print("Read data finish !")
    generate_query_clustered(f, directory, "lon", all_data, individual_data, data_size, selectivities=[0.00001], randomseed=0, cluster_amount=20,
                             queries_in_each_cluster=50, percentage=1)
    generate_point_query_clustered(f, directory, "lon", all_data, individual_data, data_size, randomseed=0, cluster_amount=20,
                             queries_in_each_cluster=50, percentage=1)
    f.close()


    directory = "/mydata/data/StoreSales/"
    f = open("./storesales_workloadAware.workload", "w+")
    all_data, individual_data, data_size = _obtain_data(directory, "ss_ticket_number")
    generate_query_clustered(f, directory, "ss_ticket_number", all_data, individual_data, data_size, selectivities=[0.00001],
                         randomseed=0, cluster_amount=20,
                         queries_in_each_cluster=50, percentage=1)
    generate_point_query_clustered(f, directory, "ss_ticket_number", all_data, individual_data, data_size, randomseed=0,
                               cluster_amount=20,
                               queries_in_each_cluster=50, percentage=1)
    f.close()


    directory = "/mydata/data/Wikipedia/"
    f = open("./wiki_workloadAware.workload", "w+")
    print("Start read data {}......".format(directory))
    all_data, individual_data, data_size = _obtain_data(directory, "pagecount")
    print("Read data finish !")
    generate_query_clustered(f, directory, "pagecount", all_data, individual_data, data_size, selectivities=[0.00001], randomseed=0, cluster_amount=20,
                             queries_in_each_cluster=50, percentage=1)
    generate_point_query_clustered(f, directory, "pagecount", all_data, individual_data, data_size, randomseed=0, cluster_amount=20,
                             queries_in_each_cluster=50, percentage=1)
    f.close()


# *************************************************Uniform********************************************************

    # directory = "/mydata/data/Maps/"
    # f = open("./maps_uniform.workload", "w+")
    # print("Start read data {}......".format(directory))
    # all_data, individual_data, data_size = _obtain_data(directory, "lon")
    # print("Read data finish !")
    # generate_query_uniform(f, all_data, individual_data, data_size, selectivities=[0.00001], query_amount=1000)
    # generate_query_point(f, all_data, individual_data, data_size, query_amount = 1000)
    # f.close()
    #
    #
    # directory = "/mydata/data/StoreSales/"
    # f = open("./storesales_uniform.workload", "w+")
    # print("Start read data {}......".format(directory))
    # all_data, individual_data, data_size = _obtain_data(directory, "ss_ticket_number")
    # print("Read data finish !")
    # generate_query_uniform(f, all_data, individual_data, data_size, selectivities=[0.00001], query_amount=1000)
    # generate_query_point(f, all_data, individual_data, data_size, query_amount=1000)
    # f.close()
    #
    #
    # directory = "/mydata/data/Wikipedia/"
    # f = open("./wiki_uniform.workload", "w+")
    # print("Start read data {}......".format(directory))
    # all_data, individual_data, data_size = _obtain_data(directory, "pagecount")
    # print("Read data finish !")
    # generate_query_uniform(f, all_data, individual_data, data_size, selectivities=[0.00001], query_amount=1000)
    # generate_query_point(f, all_data, individual_data, data_size, query_amount=1000)
    # f.close()


# # *************************************************longterm mix********************************************************
#
    # directory = "/mydata/data_100/Maps/"
    # f = open("./maps_cluster_longterm_mix.workload", "w+")
    # print("Start read data {}......".format(directory))
    # all_data, individual_data, data_size = _obtain_data(directory, "lon")
    # print("Read data finish !")
    # generate_query_clustered_mix(f, all_data, individual_data, data_size, selectivities=[0.00001, 0.000001, 0.0000001, 0], randomseed=0, cluster_amount=10, queries_in_each_cluster=15)
    # generate_query_clustered_mix(f, all_data, individual_data, data_size, selectivities=[0.00001, 0.000001, 0.0000001, 0], randomseed=0, cluster_amount=20, queries_in_each_cluster=15)
    # generate_query_clustered_mix(f, all_data, individual_data, data_size, selectivities=[0.00001, 0.000001, 0.0000001, 0], randomseed=0, cluster_amount=30, queries_in_each_cluster=15)
    # f.close()
    #
    #
    # directory = "/mydata/data_100/StoreSales/"
    # f = open("./storesales_cluster_longterm_mix.workload", "w+")
    # print("Start read data {}......".format(directory))
    # all_data, individual_data, data_size = _obtain_data(directory, "ss_ticket_number")
    # print("Read data finish !")
    # generate_query_clustered_mix(f, all_data, individual_data, data_size, selectivities=[0.00001, 0.000001, 0.0000001, 0], randomseed=0, cluster_amount=10, queries_in_each_cluster=15)
    # generate_query_clustered_mix(f, all_data, individual_data, data_size, selectivities=[0.00001, 0.000001, 0.0000001, 0], randomseed=0, cluster_amount=20, queries_in_each_cluster=15)
    # generate_query_clustered_mix(f, all_data, individual_data, data_size, selectivities=[0.00001, 0.000001, 0.0000001, 0], randomseed=0, cluster_amount=30, queries_in_each_cluster=15)
    # f.close()
    #
    #
    # directory = "/mydata/data_100/Wikipedia/"
    # f = open("./wiki_cluster_longterm_mix.workload", "w+")
    # print("Start read data {}......".format(directory))
    # all_data, individual_data, data_size = _obtain_data(directory, "pagecount")
    # print("Read data finish !")
    # generate_query_clustered_mix(f, all_data, individual_data, data_size, selectivities=[0.00001, 0.000001, 0.0000001, 0], randomseed=0, cluster_amount=10, queries_in_each_cluster=15)
    # generate_query_clustered_mix(f, all_data, individual_data, data_size, selectivities=[0.00001, 0.000001, 0.0000001, 0], randomseed=0, cluster_amount=20, queries_in_each_cluster=15)
    # generate_query_clustered_mix(f, all_data, individual_data, data_size, selectivities=[0.00001, 0.000001, 0.0000001, 0], randomseed=0, cluster_amount=30, queries_in_each_cluster=15)
    # f.close()

    # # *************************************************mix********************************************************

    directory = "/mydata/data/Maps/"
    f_train = open("./maps_cluster_mix.workload", "w+")
    f_test = open("./maps_cluster_mix_test.workload", "w+")
    print("Start read data {}......".format(directory))
    all_data, individual_data, data_size = _obtain_data(directory, "lon")
    print("Read data finish !")
    generate_query_clustered_mix(f_train, f_test, all_data, individual_data, data_size, selectivities=[0.00001, 0.000001, 0.0000001, 0], randomseed=0, cluster_amount=10, queries_in_each_cluster=15)
    f_train.close()
    f_test.close()


    directory = "/mydata/data/StoreSales/"
    f_train = open("./storesales_cluster_mix.workload", "w+")
    f_test = open("./storesales_cluster_mix_test.workload", "w+")
    print("Start read data {}......".format(directory))
    all_data, individual_data, data_size = _obtain_data(directory, "ss_ticket_number")
    print("Read data finish !")
    generate_query_clustered_mix(f_train, f_test, all_data, individual_data, data_size, selectivities=[0.00001, 0.000001, 0.0000001, 0], randomseed=0, cluster_amount=10, queries_in_each_cluster=15)
    f_train.close()
    f_test.close()


    directory = "/mydata/data/Wikipedia/"
    f_train = open("./wiki_cluster_mix.workload", "w+")
    f_test = open("./wiki_cluster_mix_test.workload", "w+")
    print("Start read data {}......".format(directory))
    all_data, individual_data, data_size = _obtain_data(directory, "pagecount")
    print("Read data finish !")
    generate_query_clustered_mix(f_train, f_test, all_data, individual_data, data_size, selectivities=[0.00001, 0.000001, 0.0000001, 0], randomseed=0, cluster_amount=10, queries_in_each_cluster=15)
    f_train.close()
    f_test.close()

# # *************************************************uniform********************************************************
    directory = "/mydata/data/Maps/"
    f_train = open("./maps_uniform_train.workload", "w+")
    f_test = open("./maps_uniform_test.workload", "w+")
    print("Start read data {}......".format(directory))
    all_data, individual_data, data_size = _obtain_data(directory, "lon")
    print("Read data finish !")
    gen_uniform_workload(f_train, f_test, all_data, individual_data, data_size, selectivities=[0.00001, 0])
    f_train.close()
    f_test.close()


    directory = "/mydata/data/StoreSales/"
    f_train = open("./storesales_uniform_train.workload", "w+")
    f_test = open("./storesales_uniform_test.workload", "w+")
    print("Start read data {}......".format(directory))
    all_data, individual_data, data_size = _obtain_data(directory, "ss_ticket_number")
    print("Read data finish !")
    gen_uniform_workload(f_train, f_test, all_data, individual_data, data_size, selectivities=[0.00001, 0])
    f_train.close()
    f_test.close()


    directory = "/mydata/data/Wikipedia/"
    f_train = open("./wiki_uniform_train.workload", "w+")
    f_test = open("./wiki_uniform_test.workload", "w+")
    print("Start read data {}......".format(directory))
    all_data, individual_data, data_size = _obtain_data(directory, "pagecount")
    print("Read data finish !")
    gen_uniform_workload(f_train, f_test, all_data, individual_data, data_size, selectivities=[0.00001, 0])
    f_train.close()
    f_test.close()
