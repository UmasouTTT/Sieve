import os  # 导入路径与目录工具，用于枚举数据文件和计算项目根目录。
import random  # 导入随机数工具，用于按高斯分布生成 workload 查询边界。
import sys  # 导入解释器环境工具，用于补充模块搜索路径。

PROJECT_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))  # 基于当前脚本位置计算项目根目录，避免受运行目录影响。
if PROJECT_ROOT not in sys.path:  # 如果项目根目录尚未加入模块搜索路径。
    sys.path.insert(0, PROJECT_ROOT)  # 将项目根目录插入到最前面，确保可以导入项目内模块。

from index.gapListIndex.minMaxIndex import *  # 导入最小最大值索引模块中的工具，主要复用其中的 Parquet 读取依赖与数据转换能力。
from index.gapListIndex.reversedIndex import ReversedIndex  # 导入倒排索引实现，当前文件未直接使用，但保留原脚本依赖风格。
from workload.util import *  # 导入 workload 工具函数，主要复用 getRecord 与 Parquet 相关依赖。



def _list_files(directory, max_files=None, file_offset=0):  # 根据目录与限制参数生成本次需要读取的文件列表。
    files = sorted(os.listdir(directory))  # 枚举目录下全部文件并排序，保证每次读取顺序稳定。
    files = files[file_offset:]  # 按偏移量跳过前面一部分文件，便于分批实验。
    if max_files is not None:  # 如果调用方显式限制最多读取多少个文件。
        files = files[:max_files]  # 只保留前 max_files 个文件，降低读取规模。
    return [directory + _ for _ in files]  # 按原脚本风格把目录和文件名拼接成完整路径列表。



def _obtain_data(directory, column, max_files=None, file_offset=0):  # 读取目标目录中指定列的全部值，并统计频次与总记录数。
    files = _list_files(directory, max_files=max_files, file_offset=file_offset)  # 先根据限制参数确定本轮要读取的文件集合。
    print("read data files {}, max_files {}, file_offset {}".format(len(files), max_files, file_offset))  # 输出本次实际读取的文件数量，便于观察规模控制是否生效。
    individal_data = set()  # 初始化不同取值集合，原脚本保留了该变量但后续未直接使用。
    all_data = {}  # 初始化值到出现次数的映射字典。
    data_size = 0  # 初始化总记录数统计。
    for file in files:  # 逐个遍历本轮需要读取的 Parquet 文件。
        table = pp.ParquetFile(file)  # 打开当前 Parquet 文件，准备按 row group 扫描。
        num_of_row_groups = table.num_row_groups  # 读取当前文件的 row group 数量。
        for row_group_index in range(num_of_row_groups):  # 逐个处理当前文件中的每个 row group。
            row_group_contents = table.read_row_group(row_group_index, columns=[column])  # 只读取目标列，减少无关 IO。
            for record in row_group_contents.column(column):  # 遍历当前 row group 中目标列的每条记录。
                # 先按整型字段处理，后续如果需要可扩展到其他类型。 
                if str(record) == 'None':  # 如果当前记录为空值。
                    continue  # 跳过空值，避免进入 workload 统计。
                record = getRecord(record)  # 将原始记录值转换为项目内部统一的可比较整数表示。
                data_size += 1  # 累加一条有效记录。
                if record not in all_data:  # 如果该值首次出现。
                    all_data[record] = 0  # 先初始化其出现次数为 0。
                all_data[record] += 1  # 累加该值的出现次数。
    return all_data, sorted(all_data.keys()), data_size  # 返回值频次字典、排序后的去重值列表以及总记录数。


def _real_center(data, target):  # 在有序数据中找到第一个不小于目标值的真实中心点。
    for _ in range(0, len(data)):  # 从头开始扫描有序数据列表。
        if data[_] >= target:  # 如果当前值已经不小于目标值。
            return data[_]  # 返回该值作为贴近目标的真实中心点。

    return data[-1]  # 如果所有值都小于目标值，则退化为返回最后一个值。




def _find_key_range(data_dict, individual_data, key, step_size):  # 以给定中心值为起点，向左右扩展直到覆盖指定数量的记录。
    # 查找起始边界。 
    if key not in individual_data:  # 如果中心值不在当前数据的去重值集合中。
        return None, None  # 返回空边界，表示无法基于真实键值扩展。
    start_idx = individual_data.index(key)  # 记录中心值在去重有序列表中的位置，作为左边界起点。
    end_idx = start_idx  # 右边界起点与左边界相同，初始都在中心值处。
    start_step_size = step_size - data_dict[individual_data[start_idx]]  # 左侧还需要继续覆盖的记录预算，先减去中心点自身出现次数。
    end_step_size = step_size - data_dict[individual_data[end_idx]]  # 右侧还需要继续覆盖的记录预算，先减去中心点自身出现次数。
    while True:  # 不断向左扩展，直到预算耗尽或到达最左端。
        if start_idx <= 0 or start_step_size <= 0:  # 如果已经到达最左端，或左侧预算已经用完。
            break  # 结束左扩展。
        start_idx -= 1  # 左边界向左移动一个离散值位置。
        start_step_size -= data_dict[individual_data[start_idx]]  # 扣减新纳入左边界值对应的记录数。
    while True:  # 不断向右扩展，直到预算耗尽或到达最右端。
        if end_idx >= len(individual_data)-1 or end_step_size <= 0:  # 如果已经到达最右端，或右侧预算已经用完。
            break  # 结束右扩展。
        end_idx += 1  # 右边界向右移动一个离散值位置。
        end_step_size -= data_dict[individual_data[end_idx]]  # 扣减新纳入右边界值对应的记录数。

    return individual_data[start_idx], individual_data[end_idx]  # 返回扩展完成后的左右边界值。

def _random_find_center(data_dict, individual_data, data_size):  # 按记录频次加权随机采样一个中心值。
    center_idx = random.randint(0, data_size)  # 在总记录数范围内随机采样一个目标位置。
    center = individual_data[0]  # 先默认中心值为最小键值。
    for _ in range(len(individual_data)):  # 依次遍历每个离散键值。
        center = individual_data[_]  # 把当前遍历到的键值记为候选中心。
        center_idx -= data_dict[center]  # 扣减该键值对应的记录数，相当于按频次展开后向前走。
        if center_idx <= 0:  # 如果目标位置已经落入当前键值对应的记录段。
            break  # 停止遍历，当前值就是抽中的中心。
    assert center_idx <= 0  # 断言随机游走最终一定命中某个键值。
    return center  # 返回按频次加权采样得到的中心值。




def generate_query_clustered_mix(file_train, file_test, all_data, individual_data, data_size, selectivities=[0.00001], randomseed=0, cluster_amount=50,
                             queries_in_each_cluster=10, percentage=1, centers = []):  # 依据给定中心点与选择率生成聚簇混合 workload。
    file_train.write("Selectivity: {},{}\n".format(cluster_amount, queries_in_each_cluster))  # 在训练 workload 文件头写入配置摘要。
    file_test.write("Selectivity: {},{}\n".format(cluster_amount, queries_in_each_cluster))  # 在测试 workload 文件头写入配置摘要。
    random.seed(randomseed)  # 固定随机种子，保证 workload 生成结果可复现。
    # all_data, individual_data, data_size = _obtain_data(directory, column)  # 这里保留了旧版直接在函数内读取数据的示例。
    # print("Data range is {}-{}".format(data_list[0], data_list[-1]))  # 这里保留了旧版输出数据范围的示例。

    queries = []  # 初始化查询列表，保留原脚本中的中间结果收集逻辑。

    # 遍历每个预设聚簇中心。 
    for center in centers:  # 依次围绕每个中心值生成一批训练与测试查询。


        # center = random.choice(individual_data)  # 旧版可选逻辑：直接从离散值中等概率随机选择中心。
        # center = _random_find_center(all_data, individual_data, data_size)  # 旧版可选逻辑：按频次加权随机选择中心。

        for selectivity in selectivities:  # 对每个中心值分别按多种选择率生成查询。

            if selectivity == 0:  # 如果当前希望生成点查询。
                range_lower = center  # 点查询的左边界就是中心值。
                range_upper  = center  # 点查询的右边界也就是中心值。
                sigma = 10  # 点查询场景下使用一个较小的高斯扰动尺度。
            else:  # 如果当前生成的是范围查询。
                range_size = selectivity * data_size  # 根据选择率和总记录数估算目标范围覆盖的记录数量。
                range_lower, range_upper = _find_key_range(all_data, individual_data, center, range_size)  # 根据记录频次扩展出真实键值范围。
                if range_lower is None:  # 如果中心值不在离散键值集合中，无法直接扩展真实边界。
                    range_lower = center - selectivity * len(individual_data)  # 用中心值减去一个与选择率成比例的估计量作为左边界。
                    range_upper = center + selectivity * len(individual_data)  # 用中心值加上一个与选择率成比例的估计量作为右边界。

                sigma = selectivity * data_size  # 用选择率乘总记录数作为高斯采样的标准差尺度。

            # 为训练集生成 queries_in_each_cluster 条查询。 
            for k in range(queries_in_each_cluster):  # 逐条生成当前聚簇、当前选择率下的训练查询。
                # 判断当前查询是否退化为覆盖整个值域的无效维度。 
                possibility = random.uniform(0, 1)  # 先生成一个 0 到 1 之间的随机数。
                if possibility > percentage:  # 如果随机数大于有效维度比例。
                    lower1D = individual_data[0]  # 左边界直接取全局最小值。
                    upper1D = individual_data[-1]  # 右边界直接取全局最大值。
                    queries.append([lower1D, upper1D])  # 把整域查询加入中间结果列表。
                else:  # 否则生成围绕中心范围波动的有效查询。
                    # 生成一维查询的左右边界。 
                    lower1D = int(random.gauss(range_lower, sigma))  # 从以左参考边界为均值的高斯分布中采样左端点。
                    upper1D = int(random.gauss(range_upper, sigma))  # 从以右参考边界为均值的高斯分布中采样右端点。
                    if lower1D <= individual_data[0]:  # 如果左端点小于等于全局最小值。
                        lower1D = individual_data[0]  # 将左端点钳制到最小值。
                    if lower1D >= individual_data[-1]:  # 如果左端点大于等于全局最大值。
                        lower1D = individual_data[-1]  # 将左端点钳制到最大值。
                    if upper1D <= individual_data[0]:  # 如果右端点小于等于全局最小值。
                        upper1D = individual_data[0]  # 将右端点钳制到最小值。
                    if upper1D >= individual_data[-1]:  # 如果右端点大于等于全局最大值。
                        upper1D = individual_data[-1]  # 将右端点钳制到最大值。
                    if lower1D > upper1D:  # 如果采样后左右端点顺序颠倒。
                        lower1D, upper1D = upper1D, lower1D  # 交换它们，保证左端点不大于右端点。
                    queries.append([lower1D, upper1D])  # 把当前训练查询加入中间结果列表。

                if selectivity == 0:  # 如果当前配置对应点查询。
                    lower1D = random.choice([lower1D, upper1D])  # 从两个端点中随机选择一个作为单点值。
                    print("range:{},{}".format(lower1D, lower1D))  # 在控制台输出当前训练点查询。
                    file_train.write("range:{},{}\n".format(lower1D, lower1D))  # 把当前训练点查询写入训练 workload 文件。
                else:  # 如果当前配置对应范围查询。
                    print("range:{},{}".format(lower1D, upper1D))  # 在控制台输出当前训练范围查询。
                    file_train.write("range:{},{}\n".format(lower1D, upper1D))  # 把当前训练范围查询写入训练 workload 文件。

            for k in range(queries_in_each_cluster):  # 逐条生成当前聚簇、当前选择率下的测试查询。
                # 判断当前查询是否退化为覆盖整个值域的无效维度。 
                possibility = random.uniform(0, 1)  # 先生成一个 0 到 1 之间的随机数。
                if possibility > percentage:  # 如果随机数大于有效维度比例。
                    lower1D = individual_data[0]  # 左边界直接取全局最小值。
                    upper1D = individual_data[-1]  # 右边界直接取全局最大值。
                    queries.append([lower1D, upper1D])  # 把整域查询加入中间结果列表。
                else:  # 否则生成围绕中心范围波动的有效查询。
                    # 生成一维查询的左右边界。 
                    lower1D = int(random.gauss(range_lower, sigma))  # 从以左参考边界为均值的高斯分布中采样左端点。
                    upper1D = int(random.gauss(range_upper, sigma))  # 从以右参考边界为均值的高斯分布中采样右端点。
                    if lower1D <= individual_data[0]:  # 如果左端点小于等于全局最小值。
                        lower1D = individual_data[0]  # 将左端点钳制到最小值。
                    if lower1D >= individual_data[-1]:  # 如果左端点大于等于全局最大值。
                        lower1D = individual_data[-1]  # 将左端点钳制到最大值。
                    if upper1D <= individual_data[0]:  # 如果右端点小于等于全局最小值。
                        upper1D = individual_data[0]  # 将右端点钳制到最小值。
                    if upper1D >= individual_data[-1]:  # 如果右端点大于等于全局最大值。
                        upper1D = individual_data[-1]  # 将右端点钳制到最大值。
                    if lower1D > upper1D:  # 如果采样后左右端点顺序颠倒。
                        lower1D, upper1D = upper1D, lower1D  # 交换它们，保证左端点不大于右端点。
                    queries.append([lower1D, upper1D])  # 把当前测试查询加入中间结果列表。

                if selectivity == 0:  # 如果当前配置对应点查询。
                    lower1D = random.choice([lower1D, upper1D])  # 从两个端点中随机选择一个作为单点值。
                    print("range:{},{}".format(lower1D, lower1D))  # 在控制台输出当前测试点查询。
                    file_test.write("range:{},{}\n".format(lower1D, lower1D))  # 把当前测试点查询写入测试 workload 文件。
                else:  # 如果当前配置对应范围查询。
                    print("range:{},{}".format(lower1D, upper1D))  # 在控制台输出当前测试范围查询。
                    file_test.write("range:{},{}\n".format(lower1D, upper1D))  # 把当前测试范围查询写入测试 workload 文件。

    # 这里保留原脚本结构，当前函数通过文件写出结果，不再显式返回 queries。 
    return  # 显式结束函数，表示 workload 已经写入到输出文件。





if __name__=="__main__":  # 只有直接运行该脚本时，才执行下面的数据读取与 workload 生成流程。



    # 混合聚簇 workload 生成入口。 

    directory = "/mydata/bigdata/data/Maps/"  # 指定 Maps 数据集目录。
    max_files = 10  # 指定本次最多读取的文件数量，避免全量读取过慢。
    file_offset = 0  # 指定文件读取偏移量，当前从排序后的第一个文件开始读。
    centers = [234249678.6, -1030958789.2, 214328595.0, -764486964.2, -819031138.4, 382261363.8, 1227888944.6, -822097779.0, 70217248.8, 1418739894.2, 231612590.8, 153236205.6, -1344921607.2, -13333558.2, -968023440.8, -837436007.2, 250259775.2, -805782188.0, -1634628661.0, 240112110.6]  # 预设 Maps 数据集的一组聚簇中心。
    f_train = open("./maps_cluster_mix.workload", "w+")  # 打开 Maps 训练 workload 输出文件。
    f_test = open("./maps_cluster_mix_test.workload", "w+")  # 打开 Maps 测试 workload 输出文件。
    print("Start read data {}......".format(directory))  # 输出开始读取 Maps 数据的日志。
    all_data, individual_data, data_size = _obtain_data(directory, "lon", max_files=max_files, file_offset=file_offset)  # 读取 Maps 数据集中经度列的频次统计与排序键值。
    print("Read data finish !")  # 输出 Maps 数据读取完成日志。
    generate_query_clustered_mix(f_train, f_test, all_data, individual_data, data_size, selectivities=[0.00001, 0.000001, 0.0000001, 0], randomseed=0, cluster_amount=10, queries_in_each_cluster=15, centers=centers)  # 为 Maps 数据集生成训练与测试混合聚簇 workload。
    f_train.close()  # 关闭 Maps 训练 workload 文件。
    f_test.close()  # 关闭 Maps 测试 workload 文件。


    directory = "/mydata/bigdata/data/StoreSales/"  # 指定 StoreSales 数据集目录。
    max_files = 10  # 指定本次最多读取的文件数量，避免全量读取过慢。
    file_offset = 0  # 指定文件读取偏移量，当前从排序后的第一个文件开始读。
    f_train = open("./storesales_cluster_mix.workload", "w+")  # 打开 StoreSales 训练 workload 输出文件。
    f_test = open("./storesales_cluster_mix_test.workload", "w+")  # 打开 StoreSales 测试 workload 输出文件。
    print("Start read data {}......".format(directory))  # 输出开始读取 StoreSales 数据的日志。
    all_data, individual_data, data_size = _obtain_data(directory, "ss_ticket_number", max_files=max_files, file_offset=file_offset)  # 读取 StoreSales 数据集中票号列的频次统计与排序键值。
    print("Read data finish !")  # 输出 StoreSales 数据读取完成日志。
    generate_query_clustered_mix(f_train, f_test, all_data, individual_data, data_size, selectivities=[0.00001, 0.000001, 0.0000001, 0], randomseed=0, cluster_amount=10, queries_in_each_cluster=15)  # 为 StoreSales 数据集生成训练与测试混合聚簇 workload。
    f_train.close()  # 关闭 StoreSales 训练 workload 文件。
    f_test.close()  # 关闭 StoreSales 测试 workload 文件。


    directory = "/mydata/bigdata/data/Wikipedia/"  # 指定 Wikipedia 数据集目录。
    max_files = 10  # 指定本次最多读取的文件数量，避免全量读取过慢。
    file_offset = 0  # 指定文件读取偏移量，当前从排序后的第一个文件开始读。
    cetners = [1952419.6, 243588.8, 11276999.6, 509878.8, 427989.6, 2586807.8, 4624777.6, 421205.0, 1130419.8, 5850215.2, 1939940.8, 1572363.6, 34450.8, 817904.8, 25390939.8, 382784.8, 2019109.2, 458298.0, 2794.0, 1977241.6]  # 预设 Wikipedia 数据集的一组聚簇中心，保留原脚本变量名写法。
    f_train = open("./wiki_cluster_mix.workload", "w+")  # 打开 Wikipedia 训练 workload 输出文件。
    f_test = open("./wiki_cluster_mix_test.workload", "w+")  # 打开 Wikipedia 测试 workload 输出文件。
    print("Start read data {}......".format(directory))  # 输出开始读取 Wikipedia 数据的日志。
    all_data, individual_data, data_size = _obtain_data(directory, "pagecount", max_files=max_files, file_offset=file_offset)  # 读取 Wikipedia 数据集中 pagecount 列的频次统计与排序键值。
    print("Read data finish !")  # 输出 Wikipedia 数据读取完成日志。
    generate_query_clustered_mix(f_train, f_test, all_data, individual_data, data_size, selectivities=[0.00001, 0.000001, 0.0000001, 0], randomseed=0, cluster_amount=10, queries_in_each_cluster=15, centers=centers)  # 为 Wikipedia 数据集生成训练与测试混合聚簇 workload。
    f_train.close()  # 关闭 Wikipedia 训练 workload 文件。
    f_test.close()  # 关闭 Wikipedia 测试 workload 文件。
