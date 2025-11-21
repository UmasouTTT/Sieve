import os
import random
import sys
sys.path.append("../")
from index.gapListIndex.minMaxIndex import *
from index.learnedIndexDemo.IndexOnTheLake import LakeIndex, RootLakeIndex
from index.gapListIndex.reversedIndex import ReversedIndex
from sklearn.mixture import GaussianMixture
from workload.util import *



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




def _find_key_range(data_dict, individual_data, key, step_size):
    # find start
    if key not in individual_data:
        return None, None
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




def generate_query_clustered_mix(file_train, file_test, all_data, individual_data, data_size, selectivities=[0.00001], randomseed=0, cluster_amount=50,
                             queries_in_each_cluster=10, percentage=1, centers = []):
    file_train.write("Selectivity: {},{}\n".format(cluster_amount, queries_in_each_cluster))
    file_test.write("Selectivity: {},{}\n".format(cluster_amount, queries_in_each_cluster))
    random.seed(randomseed)
    # all_data, individual_data, data_size = _obtain_data(directory, column)
    # print("Data range is {}-{}".format(data_list[0], data_list[-1]))

    queries = []

    # for each cluster_bak
    for center in centers:


        # center = random.choice(individual_data)
        # center = _random_find_center(all_data, individual_data, data_size)

        for selectivity in selectivities:

            if selectivity == 0:
                range_lower = center
                range_upper  = center
                sigma = 10
            else:
                range_size = selectivity * data_size
                range_lower, range_upper = _find_key_range(all_data, individual_data, center, range_size)
                if range_lower is None:
                    range_lower = center - selectivity * len(individual_data)
                    range_upper = center + selectivity * len(individual_data)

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





if __name__=="__main__":



    # # *************************************************mix********************************************************

    directory = "/mydata/data_100/Maps/"
    centers = [234249678.6, -1030958789.2, 214328595.0, -764486964.2, -819031138.4, 382261363.8, 1227888944.6, -822097779.0, 70217248.8, 1418739894.2, 231612590.8, 153236205.6, -1344921607.2, -13333558.2, -968023440.8, -837436007.2, 250259775.2, -805782188.0, -1634628661.0, 240112110.6]
    f_train = open("./maps_cluster_mix.workload", "w+")
    f_test = open("./maps_cluster_mix_test.workload", "w+")
    print("Start read data {}......".format(directory))
    all_data, individual_data, data_size = _obtain_data(directory, "lon")
    print("Read data finish !")
    generate_query_clustered_mix(f_train, f_test, all_data, individual_data, data_size, selectivities=[0.00001, 0.000001, 0.0000001, 0], randomseed=0, cluster_amount=10, queries_in_each_cluster=15, centers=centers)
    f_train.close()
    f_test.close()


    # directory = "/mydata/data/StoreSales/"
    # f_train = open("./storesales_cluster_mix.workload", "w+")
    # f_test = open("./storesales_cluster_mix_test.workload", "w+")
    # print("Start read data {}......".format(directory))
    # all_data, individual_data, data_size = _obtain_data(directory, "ss_ticket_number")
    # print("Read data finish !")
    # generate_query_clustered_mix(f_train, f_test, all_data, individual_data, data_size, selectivities=[0.00001, 0.000001, 0.0000001, 0], randomseed=0, cluster_amount=10, queries_in_each_cluster=15)
    # f_train.close()
    # f_test.close()


    directory = "/mydata/data_100/Wikipedia/"
    cetners = [1952419.6, 243588.8, 11276999.6, 509878.8, 427989.6, 2586807.8, 4624777.6, 421205.0, 1130419.8, 5850215.2, 1939940.8, 1572363.6, 34450.8, 817904.8, 25390939.8, 382784.8, 2019109.2, 458298.0, 2794.0, 1977241.6]
    f_train = open("./wiki_cluster_mix.workload", "w+")
    f_test = open("./wiki_cluster_mix_test.workload", "w+")
    print("Start read data {}......".format(directory))
    all_data, individual_data, data_size = _obtain_data(directory, "pagecount")
    print("Read data finish !")
    generate_query_clustered_mix(f_train, f_test, all_data, individual_data, data_size, selectivities=[0.00001, 0.000001, 0.0000001, 0], randomseed=0, cluster_amount=10, queries_in_each_cluster=15, centers=centers)
    f_train.close()
    f_test.close()

