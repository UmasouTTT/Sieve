import os  # 导入目录与路径工具，用于列举数据文件。
import random  # 导入随机数工具，用于随机生成 workload 查询边界与中心点。
import sys  # 导入解释器环境工具，用于补充模块搜索路径。

PROJECT_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))  # 基于当前脚本位置计算项目根目录，避免受运行目录影响。
if PROJECT_ROOT not in sys.path:  # 如果项目根目录尚未加入模块搜索路径。
    sys.path.insert(0, PROJECT_ROOT)  # 将项目根目录插入到最前面，确保能够导入项目内模块。

from index.gapListIndex.minMaxIndex import *  # 导入最小最大值索引模块中的工具，主要复用其中的 Parquet 相关依赖。
from index.gapListIndex.reversedIndex import ReversedIndex  # 导入倒排索引实现，当前文件未直接使用，但保留原脚本依赖风格。
from workload.util import *  # 导入 workload 工具函数，主要复用 getRecord 与 Parquet 读取相关依赖。

def _list_files(directory, max_files=None, file_offset=0):  # 根据目录和限制参数生成待读取文件列表。
    files = sorted(os.listdir(directory))  # 枚举目录下全部文件并排序，保证读取顺序稳定。
    files = files[file_offset:]  # 根据偏移量跳过前面一部分文件，便于分批实验。
    if max_files is not None:  # 如果调用方显式限制最多读取的文件数。
        files = files[:max_files]  # 只保留前 max_files 个文件，缩小读取规模。
    return [directory + _ for _ in files]  # 按原脚本风格把目录和文件名拼接成完整路径列表。

class TrainPredictWorkloadWriter:
    def __init__(self, train_file, predict_file, chunk_size=50, train_size=45):
        self.train_file = train_file
        self.predict_file = predict_file
        self.chunk_size = chunk_size
        self.train_size = train_size
        self.buffer = []

    def write(self, line):
        if line.startswith("selectivity") or line.startswith("Selectivity"):
            self._flush()
            self.train_file.write(line)
            self.predict_file.write(line)
            return
        self.buffer.append(line)
        if len(self.buffer) >= self.chunk_size:
            self._flush()

    def _flush(self):
        if not self.buffer:
            return
        self.train_file.writelines(self.buffer[:self.train_size])
        if len(self.buffer) > self.train_size:
            self.predict_file.writelines(self.buffer[self.train_size:])
        self.buffer = []

    def close(self):
        self._flush()
        self.train_file.close()
        self.predict_file.close()

def gen_workload(directory, column, max_files=None, file_offset=0):  # 生成随机范围查询与点查询混合输出的基础 workload。
    """
    随机范围查+点查的负载生成，生成结果不会带opt索引的值
    :param directory:
    :param column:
    """
    files = _list_files(directory, max_files=max_files, file_offset=file_offset)  # 先按限制参数筛出本轮需要读取的文件。
    print("read data files {}, max_files {}, file_offset {}".format(len(files), max_files, file_offset))  # 输出本轮实际读取的文件数。
    data_list = list()  # 初始化数据值列表，用于保存目标列的全部有效记录。
    for file in files:  # 逐个遍历要读取的 Parquet 文件。
        table = pp.ParquetFile(file)  # 打开当前 Parquet 文件。
        num_of_row_groups = table.num_row_groups  # 获取当前文件的 row group 数量。
        for row_group_index in range(num_of_row_groups):  # 逐个扫描当前文件中的 row group。
            row_group_contents = table.read_row_group(row_group_index, columns=[column])  # 只读取目标列，减少无关 IO。
            for record in row_group_contents.column(column):  # 遍历当前 row group 中目标列的每条记录。
                # 先按整型字段处理，后续如果需要可扩展到其他类型。 
                if str(record) == 'None':  # 如果当前记录为空值。
                    continue  # 跳过空值记录。
                record = getRecord(record)  # 将原始记录转换为项目内部统一的整数表示。
                data_list.append(record)  # 将有效记录加入值列表。
    data_list.sort()  # 对全部值排序，便于按位置生成范围查询。
    sizel = len(data_list)  # 记录当前数据值总数量。
    print("sizel is {}".format(sizel))  # 输出当前值列表长度。
    selectivities = [0.00001, 0.0001, 0.001]  # 设定三档范围查询选择率。
    cur_select_time = 1000  # 设定每档选择率生成的查询数量。
    for selectivity in selectivities:  # 逐档生成范围查询。
        print("directory {}, column {}, selectivity {} start".format(directory, column, selectivity))  # 输出当前选择率开始生成的日志。
        for i in range(cur_select_time):  # 生成当前选择率下的多条范围查询。
            step = int(sizel * selectivity)  # 根据选择率换算本次查询覆盖的记录步长。
            _start = random.randint(0, sizel - step)  # 随机选择范围起点位置。
            _end = min(_start + step, sizel - 1)  # 根据步长计算范围终点位置，并防止越界。
            print("range:{},{}".format(data_list[_start], data_list[_end]))  # 输出当前范围查询的实际左右边界值。
    # 点查询生成部分。 
    for i in range(cur_select_time):  # 生成固定数量的点查询。
        _index = random.randint(0, sizel-1)  # 随机选择一个值位置。
        print("point:{}".format(data_list[_index]))  # 输出当前点查询值。

def _obtain_data(directory, column, max_files=None, file_offset=0):  # 读取目标目录指定列的值频次分布与总记录数。
    files = _list_files(directory, max_files=max_files, file_offset=file_offset)  # 先根据限制参数确定待读取文件集合。
    print("read data files {}, max_files {}, file_offset {}".format(len(files), max_files, file_offset))  # 输出本次读取规模信息。
    individal_data = set()  # 初始化不同取值集合，原脚本保留该变量但后续未直接使用。
    all_data = {}  # 初始化值到出现次数的映射字典。
    data_size = 0  # 初始化总记录数统计。
    for file in files:  # 逐个遍历待读取文件。
        table = pp.ParquetFile(file)  # 打开当前 Parquet 文件。
        num_of_row_groups = table.num_row_groups  # 获取当前文件的 row group 数量。
        for row_group_index in range(num_of_row_groups):  # 逐个扫描当前文件中的 row group。
            row_group_contents = table.read_row_group(row_group_index, columns=[column])  # 只读取目标列，减少无关 IO。
            for record in row_group_contents.column(column):  # 遍历当前 row group 中目标列的每条记录。
                # 先按整型字段处理，后续如果需要可扩展到其他类型。 
                if str(record) == 'None':  # 如果当前记录为空值。
                    continue  # 跳过空值。
                record = getRecord(record)  # 将原始记录值转换为统一整数表示。
                data_size += 1  # 累加一条有效记录。
                if record not in all_data:  # 如果该值首次出现。
                    all_data[record] = 0  # 先初始化其出现次数。
                all_data[record] += 1  # 累加该值对应的出现次数。
    return all_data, sorted(all_data.keys()), data_size  # 返回频次字典、去重排序键值列表和总记录数。


def _real_center(data, target):  # 在有序数据中找到第一个不小于目标值的真实中心点。
    for _ in range(0, len(data)):  # 从头开始扫描有序列表。
        if data[_] >= target:  # 如果当前值已经不小于目标值。
            return data[_]  # 返回该值作为真实中心点。

    return data[-1]  # 如果所有值都小于目标值，则退化为返回最后一个值。



# def gen_uniform_range_workload(directory, column, num_center=5, num_queries=50, selectivities=[0.00001, 0.0001, 0.001]):  # 旧版基于高斯混合模型的均匀范围负载生成示例，当前已注释保留。
#     data_list, recordmap, all_data = _obtain_data(directory, column)  # 读取目标列的值、映射与原始数据。
#     print("Data range is {}-{}".format(data_list[0], data_list[-1]))  # 输出数据值域范围。
#     sizel = len(all_data)  # 记录原始数据长度。
#     print("sizel is {}, cardinality is {}".format(sizel, len(data_list)))  # 输出数据量与基数信息。
#     print("start fit Gauss model with {} gauss centers...".format(num_center))  # 输出开始拟合高斯模型日志。
#     gmm = GaussianMixture(n_components=num_center, random_state=6)  # 构造高斯混合模型。
#     gmm.fit(np.array(all_data).reshape(-1, 1))  # 用原始数据拟合高斯混合模型。
#     centers = gmm.means_.flatten()  # 取出各高斯成分的均值作为中心。
#     centers = [_real_center(all_data, _) for _ in centers]  # 将连续中心值映射到真实存在的数据点。
#     print("finish fitting! centers are: {}".format(centers))  # 输出拟合完成后的中心点。
#
#     skewed_queries = []  # 初始化倾斜查询结果列表。
#     for _ in range(num_queries):  # 逐条生成倾斜查询。
#         center = random.choice(centers)  # 随机选择一个中心点。
#         range_size = random.choice(selectivities) * len(data_list)  # 随机选择范围大小。
#         range_start = all_data[max(all_data.index(center) - int(range_size/2), 0)]  # 计算左边界值。
#         range_end = all_data[min(all_data.index(center) + int(range_size/2), sizel-1)]  # 计算右边界值。
#
#         skewed_queries.append((range_start, range_end))  # 记录当前查询边界。
#
#         curset = set()  # 初始化命中记录集合。
#         for i in range(range_start, range_end + 1):  # 遍历范围内每个值。
#             if i in recordmap:  # 如果该值存在于记录映射中。
#                 curset = curset.union(recordmap[i])  # 将该值对应命中记录并入结果集合。
#         print("range:{},{},{}".format(range_start, range_end, len(curset)))  # 输出范围与命中记录数。
#
#     return skewed_queries  # 返回生成的倾斜查询。

def _find_key_range(data_dict, individual_data, key, step_size):  # 围绕中心值向左右扩展，直到覆盖给定记录数预算。
    # 查找起始边界。 
    start_idx = individual_data.index(key)  # 找到中心值在去重有序列表中的位置，作为左右边界起点。
    end_idx = start_idx  # 右边界起点与左边界一致，初始都在中心值处。
    start_step_size = step_size - data_dict[individual_data[start_idx]]  # 左扩展剩余预算，先减去中心值自身记录数。
    end_step_size = step_size - data_dict[individual_data[end_idx]]  # 右扩展剩余预算，先减去中心值自身记录数。
    while True:  # 持续向左扩展直到预算耗尽或到达最左端。
        if start_idx <= 0 or start_step_size <= 0:  # 如果已经到达最左边或预算已用尽。
            break  # 结束左扩展。
        start_idx -= 1  # 左边界向左移动一个离散键值。
        start_step_size -= data_dict[individual_data[start_idx]]  # 扣减新纳入左边界键值对应的记录数。
    while True:  # 持续向右扩展直到预算耗尽或到达最右端。
        if end_idx >= len(individual_data)-1 or end_step_size <= 0:  # 如果已经到达最右边或预算已用尽。
            break  # 结束右扩展。
        end_idx += 1  # 右边界向右移动一个离散键值。
        end_step_size -= data_dict[individual_data[end_idx]]  # 扣减新纳入右边界键值对应的记录数。

    return individual_data[start_idx], individual_data[end_idx]  # 返回扩展完成后的左右边界值。

def _random_find_center(data_dict, individual_data, data_size):  # 按记录频次加权随机选择一个中心值。
    center_idx = random.randint(0, data_size)  # 在总记录数范围内随机采样一个目标位置。
    center = individual_data[0]  # 先默认中心值为最小键值。
    for _ in range(len(individual_data)):  # 依次遍历每个离散键值。
        center = individual_data[_]  # 将当前键值记为候选中心。
        center_idx -= data_dict[center]  # 扣减该键值对应的记录数，相当于按频次展开后向前走。
        if center_idx <= 0:  # 如果目标位置已经命中当前键值段。
            break  # 停止遍历，当前键值就是采样结果。
    assert center_idx <= 0  # 断言采样过程最终一定落在某个键值上。
    return center  # 返回按频次加权采样得到的中心值。




def generate_query_uniform(file, all_data, individual_data, data_size, selectivities=[0.00001], query_amount=1000):  # 生成较均匀的一维范围查询 workload。

    for selectivity in selectivities:  # 逐个处理每一档选择率。
        print("selectivity {} start".format(selectivity))  # 输出当前选择率开始生成的日志。
        file.write("selectivity {} start\n".format(selectivity))  # 将当前选择率标记写入输出文件。

        for i in range(query_amount):  # 为当前选择率生成固定数量的查询。
            # 确定当前查询所属的聚簇中心。 
            cluster_center = []  # 保留原脚本结构，记录中心值列表。

            # center = random.choice(individual_data)  # 旧版可选逻辑：从离散值中等概率随机选一个中心。
            center = _random_find_center(all_data, individual_data, data_size)  # 按频次加权随机选取中心值。
            cluster_center.append(center)  # 将中心值加入中心列表。

            range_size = selectivity * data_size  # 根据选择率换算当前查询希望覆盖的记录数。
            range_lower, range_upper = _find_key_range(all_data, individual_data, center, range_size)  # 围绕中心值扩展得到查询边界。

            # queries.append([range_lower, range_upper])  # 这里保留旧版中间结果收集示例。

            print("range:{},{}".format(range_lower, range_upper))  # 输出当前范围查询边界。
            file.write("range:{},{}\n".format(range_lower, range_upper))  # 将当前范围查询写入输出文件。

        return  # 保留原脚本行为：只处理第一档选择率后立即返回。

def generate_query_point(file, all_data, individual_data, data_size, query_amount=1000):  # 生成点查询 workload。
    print("selectivity point start")  # 输出点查询生成开始日志。
    file.write("selectivity point start\n")  # 将点查询标记写入输出文件。

    for i in range(query_amount):  # 生成固定数量的点查询。
        # 确定当前查询所属的聚簇中心。 
        cluster_center = []  # 保留原脚本结构，记录中心值列表。

        # center = random.choice(individual_data)  # 旧版可选逻辑：从离散值中等概率随机选择中心。
        center = _random_find_center(all_data, individual_data, data_size)  # 按频次加权随机选择中心值。

        # queries.append([range_lower, range_upper])  # 这里保留旧版中间结果收集示例。

        print("range:{},{}".format(center, center))  # 输出当前点查询。
        file.write("range:{},{}\n".format(center, center))  # 将当前点查询写入输出文件。

    return  # 显式结束函数。

def generate_query_clustered_mix(file_train, file_test, all_data, individual_data, data_size, selectivities=[0.00001], randomseed=0, cluster_amount=50,
                             queries_in_each_cluster=10, percentage=1):  # 生成训练集与测试集拆分的混合聚簇 workload。
    file_train.write("Selectivity: {},{}\n".format(cluster_amount, queries_in_each_cluster))  # 在训练 workload 文件头写入配置摘要。
    file_test.write("Selectivity: {},{}\n".format(cluster_amount, queries_in_each_cluster))  # 在测试 workload 文件头写入配置摘要。
    random.seed(randomseed)  # 固定随机种子，保证结果可复现。
    # all_data, individual_data, data_size = _obtain_data(directory, column)  # 这里保留旧版在函数内部读取数据的示例。
    # print("Data range is {}-{}".format(data_list[0], data_list[-1]))  # 这里保留旧版输出数据范围的示例。

    queries = []  # 初始化查询列表，保留原脚本中的中间结果收集逻辑。

    # 逐个生成聚簇。 
    for i in range(cluster_amount):  # 依次生成指定数量的聚簇中心。

        # 确定当前聚簇中心。 
        cluster_center = []  # 保留原脚本结构，用列表记录当前聚簇中心。

        # center = random.choice(individual_data)  # 旧版可选逻辑：从离散值中等概率随机选中心。
        center = _random_find_center(all_data, individual_data, data_size)  # 按频次加权随机采样中心值。
        cluster_center.append(center)  # 将中心值加入当前聚簇中心列表。

        for selectivity in selectivities:  # 对每个聚簇分别按多种选择率生成查询。

            if selectivity == 0:  # 如果当前要生成点查询。
                range_lower = center  # 点查询左边界即为中心值。
                range_upper  = center  # 点查询右边界也为中心值。
                sigma = 10  # 点查询场景使用较小高斯扰动尺度。
            else:  # 如果当前要生成范围查询。
                range_size = selectivity * data_size  # 根据选择率和总记录数估算目标范围覆盖的记录数。
                range_lower, range_upper = _find_key_range(all_data, individual_data, center, range_size)  # 围绕中心值扩展出真实边界。
                sigma = selectivity * data_size  # 用选择率乘记录数作为高斯采样标准差。

            # 为训练集生成当前聚簇的多条查询。 
            for k in range(queries_in_each_cluster):  # 逐条生成当前聚簇、当前选择率下的训练查询。
                # 判断当前查询是否退化为覆盖整个值域的无效维度。 
                possibility = random.uniform(0, 1)  # 随机生成 0 到 1 之间的概率值。
                if possibility > percentage:  # 如果概率值大于有效维度比例。
                    lower1D = individual_data[0]  # 左边界直接取全局最小值。
                    upper1D = individual_data[-1]  # 右边界直接取全局最大值。
                    queries.append([lower1D, upper1D])  # 将整域查询加入中间结果列表。
                else:  # 否则生成围绕中心波动的有效查询。
                    # 生成一维查询的左右边界。 
                    lower1D = int(random.gauss(range_lower, sigma))  # 从以左参考边界为均值的高斯分布采样左端点。
                    upper1D = int(random.gauss(range_upper, sigma))  # 从以右参考边界为均值的高斯分布采样右端点。
                    if lower1D <= individual_data[0]:  # 如果左端点小于等于全局最小值。
                        lower1D = individual_data[0]  # 将左端点钳制到最小值。
                    if lower1D >= individual_data[-1]:  # 如果左端点大于等于全局最大值。
                        lower1D = individual_data[-1]  # 将左端点钳制到最大值。
                    if upper1D <= individual_data[0]:  # 如果右端点小于等于全局最小值。
                        upper1D = individual_data[0]  # 将右端点钳制到最小值。
                    if upper1D >= individual_data[-1]:  # 如果右端点大于等于全局最大值。
                        upper1D = individual_data[-1]  # 将右端点钳制到最大值。
                    if lower1D > upper1D:  # 如果左右端点顺序颠倒。
                        lower1D, upper1D = upper1D, lower1D  # 交换端点，保证左端点不大于右端点。
                    queries.append([lower1D, upper1D])  # 将当前训练查询加入中间结果列表。

                if selectivity == 0:  # 如果当前配置对应点查询。
                    lower1D = random.choice([lower1D, upper1D])  # 从两个端点中随机选一个作为单点值。
                    print("range:{},{}".format(lower1D, lower1D))  # 在控制台输出当前训练点查询。
                    file_train.write("range:{},{}\n".format(lower1D, lower1D))  # 将当前训练点查询写入训练输出文件。
                else:  # 如果当前配置对应范围查询。
                    print("range:{},{}".format(lower1D, upper1D))  # 在控制台输出当前训练范围查询。
                    file_train.write("range:{},{}\n".format(lower1D, upper1D))  # 将当前训练范围查询写入训练输出文件。

            for k in range(queries_in_each_cluster):  # 逐条生成当前聚簇、当前选择率下的测试查询。
                # 判断当前查询是否退化为覆盖整个值域的无效维度。 
                possibility = random.uniform(0, 1)  # 随机生成 0 到 1 之间的概率值。
                if possibility > percentage:  # 如果概率值大于有效维度比例。
                    lower1D = individual_data[0]  # 左边界直接取全局最小值。
                    upper1D = individual_data[-1]  # 右边界直接取全局最大值。
                    queries.append([lower1D, upper1D])  # 将整域查询加入中间结果列表。
                else:  # 否则生成围绕中心波动的有效查询。
                    # 生成一维查询的左右边界。 
                    lower1D = int(random.gauss(range_lower, sigma))  # 从以左参考边界为均值的高斯分布采样左端点。
                    upper1D = int(random.gauss(range_upper, sigma))  # 从以右参考边界为均值的高斯分布采样右端点。
                    if lower1D <= individual_data[0]:  # 如果左端点小于等于全局最小值。
                        lower1D = individual_data[0]  # 将左端点钳制到最小值。
                    if lower1D >= individual_data[-1]:  # 如果左端点大于等于全局最大值。
                        lower1D = individual_data[-1]  # 将左端点钳制到最大值。
                    if upper1D <= individual_data[0]:  # 如果右端点小于等于全局最小值。
                        upper1D = individual_data[0]  # 将右端点钳制到最小值。
                    if upper1D >= individual_data[-1]:  # 如果右端点大于等于全局最大值。
                        upper1D = individual_data[-1]  # 将右端点钳制到最大值。
                    if lower1D > upper1D:  # 如果左右端点顺序颠倒。
                        lower1D, upper1D = upper1D, lower1D  # 交换端点，保证左端点不大于右端点。
                    queries.append([lower1D, upper1D])  # 将当前测试查询加入中间结果列表。

                if selectivity == 0:  # 如果当前配置对应点查询。
                    lower1D = random.choice([lower1D, upper1D])  # 从两个端点中随机选一个作为单点值。
                    print("range:{},{}".format(lower1D, lower1D))  # 在控制台输出当前测试点查询。
                    file_test.write("range:{},{}\n".format(lower1D, lower1D))  # 将当前测试点查询写入测试输出文件。
                else:  # 如果当前配置对应范围查询。
                    print("range:{},{}".format(lower1D, upper1D))  # 在控制台输出当前测试范围查询。
                    file_test.write("range:{},{}\n".format(lower1D, upper1D))  # 将当前测试范围查询写入测试输出文件。

    # 这里保留原脚本结构，当前函数通过文件写出结果，不再显式返回 queries。 
    return  # 显式结束函数。


def generate_query_clustered(file, directory, column, all_data, individual_data, data_size, selectivities=[0.00001], randomseed=0, cluster_amount=50,
                             queries_in_each_cluster=10, percentage=1):  # 生成单文件输出形式的聚簇范围查询 workload。

    random.seed(randomseed)  # 固定随机种子，保证结果可复现。
    # all_data, individual_data, data_size = _obtain_data(directory, column)  # 这里保留旧版在函数内部读取数据的示例。
    # print("Data range is {}-{}".format(data_list[0], data_list[-1]))  # 这里保留旧版输出数据范围的示例。

    queries = []  # 初始化查询列表，保留原脚本中的中间结果收集逻辑。

    for selectivity in selectivities:  # 按多档选择率依次生成聚簇查询。
        if selectivity <= 0.00000001:  # 如果选择率极小，则将其视为点查询模式。
            print("selectivity point start")  # 输出点查询模式开始日志。
            file.write("selectivity point start\n")  # 将点查询模式标记写入输出文件。
        else:  # 否则按范围查询模式处理。
            print("selectivity {} start".format(selectivity))  # 输出当前选择率开始生成的日志。
            file.write("selectivity {} start\n".format(selectivity))  # 将当前选择率标记写入输出文件。
    # 逐个生成聚簇。 
        for i in range(cluster_amount):  # 依次生成指定数量的聚簇中心。

            # 确定当前聚簇中心。 
            cluster_center = []  # 保留原脚本结构，用列表记录中心值。

            # center = random.choice(individual_data)  # 旧版可选逻辑：从离散值中等概率随机选中心。
            center = _random_find_center(all_data, individual_data, data_size)  # 按频次加权随机选择中心值。
            cluster_center.append(center)  # 将中心值加入当前聚簇中心列表。

            range_size = selectivity * data_size  # 根据选择率换算当前范围应覆盖的记录数。
            range_lower, range_upper = _find_key_range(all_data, individual_data, center, range_size)  # 围绕中心值扩展得到范围边界。
            # range_lower = all_data[max(all_data.index(center) - int(range_size / 2), 0)]  # 旧版按原始列表位置计算左边界的示例。
            # range_upper = all_data[min(all_data.index(center) + int(range_size / 2), len(all_data) - 1)]  # 旧版按原始列表位置计算右边界的示例。
            # query_range = random.randrange(len(all_data) - 1)  # 旧版随机选范围长度的示例。
            # range_lower = max(center - int(query_range/2), 0)  # 旧版按数值距离估计左边界的示例。
            # range_upper = min(center + int(query_range/2), all_data[-1])  # 旧版按数值距离估计右边界的示例。

            sigma = selectivity * data_size  # 用选择率乘记录数作为高斯采样标准差。

            # 为当前聚簇生成多条查询。 
            for k in range(queries_in_each_cluster):  # 逐条生成当前聚簇、当前选择率下的查询。

                # 判断当前查询是否退化为覆盖整个值域的无效维度。 
                possibility = random.uniform(0, 1)  # 随机生成 0 到 1 之间的概率值。
                if possibility > percentage:  # 如果概率值大于有效维度比例。
                    lower1D = individual_data[0]  # 左边界直接取全局最小值。
                    upper1D = individual_data[-1]  # 右边界直接取全局最大值。
                    queries.append([lower1D, upper1D])  # 将整域查询加入中间结果列表。
                else:  # 否则生成围绕中心波动的有效查询。
                    # 生成一维查询的左右边界。 
                    lower1D = int(random.gauss(range_lower, sigma))  # 从以左边界为均值的高斯分布采样左端点。
                    upper1D = int(random.gauss(range_upper, sigma))  # 从以右边界为均值的高斯分布采样右端点。
                    if lower1D <= individual_data[0]:  # 如果左端点小于等于全局最小值。
                        lower1D = individual_data[0]  # 将左端点钳制到最小值。
                    if lower1D >= individual_data[-1]:  # 如果左端点大于等于全局最大值。
                        lower1D = individual_data[-1]  # 将左端点钳制到最大值。
                    if upper1D <= individual_data[0]:  # 如果右端点小于等于全局最小值。
                        upper1D = individual_data[0]  # 将右端点钳制到最小值。
                    if upper1D >= individual_data[-1]:  # 如果右端点大于等于全局最大值。
                        upper1D = individual_data[-1]  # 将右端点钳制到最大值。
                    if lower1D > upper1D:  # 如果左右端点顺序颠倒。
                        lower1D, upper1D = upper1D, lower1D  # 交换端点，保证左端点不大于右端点。
                    queries.append([lower1D, upper1D])  # 将当前查询加入中间结果列表。

                # curset = set()  # 旧版用于统计命中记录集合的示例。
                # for i in range(lower1D, upper1D + 1):  # 旧版遍历查询范围内离散值的示例。
                #     if i in recordmap:  # 旧版判断值是否存在于映射中的示例。
                #         curset = curset.union(recordmap[i])  # 旧版累积命中记录集合的示例。

                # print("range:{},{},{}".format(lower1D, upper1D, len(curset)))  # 旧版输出范围与命中记录数的示例。
                print("range:{},{}".format(lower1D, upper1D))  # 在控制台输出当前查询。
                file.write("range:{},{}\n".format(lower1D, upper1D))  # 将当前查询写入输出文件。

    # 这里保留原脚本结构，当前函数通过文件写出结果，不再显式返回 queries。 
    return  # 显式结束函数。

def generate_point_query_clustered(file, directory, column, all_data, individual_data, data_size, randomseed=0, cluster_amount=50,
                             queries_in_each_cluster=10, percentage=1):  # 生成聚簇点查询 workload。

    random.seed(randomseed)  # 固定随机种子，保证结果可复现。
    # all_data, individual_data, data_size = _obtain_data(directory, column)  # 这里保留旧版在函数内部读取数据的示例。
    # print("Data range is {}-{}".format(data_list[0], data_list[-1]))  # 这里保留旧版输出数据范围的示例。

    queries = []  # 初始化查询列表，保留原脚本中的中间结果收集逻辑。



    print("selectivity point start")  # 输出点查询模式开始日志。
    file.write("selectivity point start\n")  # 将点查询模式标记写入输出文件。

    # 逐个生成聚簇。 
    for i in range(cluster_amount):  # 依次生成指定数量的聚簇中心。

        # 确定当前聚簇中心。 
        cluster_center = []  # 保留原脚本结构，用列表记录当前聚簇中心。

        # center = random.choice(individual_data)  # 旧版可选逻辑：从离散值中等概率随机选中心。
        center = _random_find_center(all_data, individual_data, data_size)  # 按频次加权随机选择中心值。
        cluster_center.append(center)  # 将中心值加入当前聚簇中心列表。

        range_size = 1  # 点查询模式下保留一个长度变量，表示极小范围。
        range_lower = center  # 点查询左边界等于中心值。
        range_upper = center  # 点查询右边界等于中心值。
        # query_range = random.randrange(len(all_data) - 1)  # 旧版随机选择数值范围长度的示例。
        # range_lower = max(center - int(query_range/2), 0)  # 旧版按数值距离估计左边界的示例。
        # range_upper = min(center + int(query_range/2), all_data[-1])  # 旧版按数值距离估计右边界的示例。

        sigma = 10  # 点查询模式使用较小高斯扰动尺度。

        # 为当前聚簇生成多条查询。 
        for k in range(queries_in_each_cluster):  # 逐条生成当前聚簇下的点查询。

            # 判断当前查询是否退化为覆盖整个值域的无效维度。 
            possibility = random.uniform(0, 1)  # 随机生成 0 到 1 之间的概率值。
            if possibility > percentage:  # 如果概率值大于有效维度比例。
                lower1D = individual_data[0]  # 左边界直接取全局最小值。
                upper1D = individual_data[-1]  # 右边界直接取全局最大值。
                queries.append([lower1D, upper1D])  # 将整域查询加入中间结果列表。
            else:  # 否则生成围绕中心波动的有效点查询。
                # 生成一维查询的左右边界。 
                lower1D = int(random.gauss(range_lower, sigma))  # 从以中心值为均值的高斯分布采样左端点。
                upper1D = int(random.gauss(range_upper, sigma))  # 从以中心值为均值的高斯分布采样右端点。
                if lower1D <= individual_data[0]:  # 如果左端点小于等于全局最小值。
                    lower1D = individual_data[0]  # 将左端点钳制到最小值。
                if lower1D >= individual_data[-1]:  # 如果左端点大于等于全局最大值。
                    lower1D = individual_data[-1]  # 将左端点钳制到最大值。
                if upper1D <= individual_data[0]:  # 如果右端点小于等于全局最小值。
                    upper1D = individual_data[0]  # 将右端点钳制到最小值。
                if upper1D >= individual_data[-1]:  # 如果右端点大于等于全局最大值。
                    upper1D = individual_data[-1]  # 将右端点钳制到最大值。
                if lower1D > upper1D:  # 如果左右端点顺序颠倒。
                    lower1D, upper1D = upper1D, lower1D  # 交换端点，保证左端点不大于右端点。
                queries.append([lower1D, upper1D])  # 将当前查询加入中间结果列表。

            # curset = set()  # 旧版用于统计命中记录集合的示例。
            # for i in range(lower1D, upper1D + 1):  # 旧版遍历查询范围内离散值的示例。
            #     if i in recordmap:  # 旧版判断值是否存在于映射中的示例。
            #         curset = curset.union(recordmap[i])  # 旧版累积命中记录集合的示例。

            # print("range:{},{},{}".format(lower1D, upper1D, len(curset)))  # 旧版输出范围与命中记录数的示例。
            print("range:{},{}".format(lower1D, upper1D))  # 在控制台输出当前查询范围。
            file.write("range:{},{}\n".format(lower1D, lower1D))  # 将当前点查询写入输出文件，按单点形式输出。

    # 这里保留原脚本结构，当前函数通过文件写出结果，不再显式返回 queries。 
    return  # 显式结束函数。

def gen_uniform_range_workload_split(file_train, file_test, all_data, individual_data, data_size, selectivities=[0.00001], train_query_amount=1000, test_query_amount=100):  # 生成均匀扫描式范围查询训练/测试 workload。
    sizel = len(individual_data)  # 记录去重有序键值数量。
    for selectivity in selectivities:  # 对每一档选择率分别生成训练与测试查询。
        print("selectivity {} start".format(selectivity))  # 输出当前选择率开始生成的日志。
        file_train.write("selectivity {} start\n".format(selectivity))  # 将当前选择率标记写入训练输出文件。
        file_test.write("selectivity {} start\n".format(selectivity))  # 将当前选择率标记写入测试输出文件。
        select_length = max(1, int(selectivity * sizel))  # 根据选择率换算当前查询覆盖的离散值长度。

        train_loopstep = max(1, int(sizel / train_query_amount))  # 计算训练查询在值域上的均匀步长。
        test_loopstep = max(1, int(sizel / test_query_amount))  # 计算测试查询在值域上的均匀步长。

        train_start = random.randint(0, train_loopstep-1)  # 随机选择训练查询的起始偏移位置。
        test_start = random.randint(0, test_loopstep-1)  # 随机选择测试查询的起始偏移位置。

        for _ in range(train_query_amount):  # 逐条生成训练查询。
            curstart = min(train_start, sizel - 1)  # 计算当前训练查询的起始位置，并防止越界。
            curends = min(curstart + select_length, sizel - 1)  # 计算当前训练查询的结束位置，并防止越界。
            print("range:{},{}".format(individual_data[curstart], individual_data[curends]))  # 输出当前训练查询边界。
            file_train.write("range:{},{}\n".format(individual_data[curstart], individual_data[curends]))  # 将当前训练查询写入训练输出文件。
            train_start += train_loopstep  # 将训练起点向后推进一个均匀步长。

        for _ in range(test_query_amount):  # 逐条生成测试查询。
            curstart = min(test_start, sizel - 1)  # 计算当前测试查询的起始位置，并防止越界。
            curends = min(curstart + select_length, sizel - 1)  # 计算当前测试查询的结束位置，并防止越界。
            print("range:{},{}".format(individual_data[curstart], individual_data[curends]))  # 输出当前测试查询边界。
            file_test.write("range:{},{}\n".format(individual_data[curstart], individual_data[curends]))  # 将当前测试查询写入测试输出文件。
            test_start += test_loopstep  # 将测试起点向后推进一个均匀步长。

def gen_uniform_point_workload_split(file_train, file_test, all_data, individual_data, data_size, train_query_amount=1000, test_query_amount=100):  # 生成均匀扫描式点查询训练/测试 workload。
    sizel = len(individual_data)  # 记录去重有序键值数量。
    print("selectivity point start")  # 输出点查询开始生成的日志。
    file_train.write("selectivity point start\n")  # 将点查询标记写入训练输出文件。
    file_test.write("selectivity point start\n")  # 将点查询标记写入测试输出文件。

    train_loopstep = max(1, int(sizel / train_query_amount))  # 计算训练点查询在值域上的均匀步长。
    test_loopstep = max(1, int(sizel / test_query_amount))  # 计算测试点查询在值域上的均匀步长。

    train_start = random.randint(0, train_loopstep-1)  # 随机选择训练点查询的起始偏移位置。
    test_start = random.randint(0, test_loopstep-1)  # 随机选择测试点查询的起始偏移位置。

    for _ in range(train_query_amount):  # 逐条生成训练点查询。
        curstart = min(train_start, sizel - 1)  # 计算当前训练点查询位置，并防止越界。
        print("range:{},{}".format(individual_data[curstart], individual_data[curstart]))  # 输出当前训练点查询。
        file_train.write("range:{},{}\n".format(individual_data[curstart], individual_data[curstart]))  # 将当前训练点查询写入训练输出文件。
        train_start += train_loopstep  # 将训练点查询位置向后推进一个均匀步长。

    for _ in range(test_query_amount):  # 逐条生成测试点查询。
        curstart = min(test_start, sizel - 1)  # 计算当前测试点查询位置，并防止越界。
        print("range:{},{}".format(individual_data[curstart], individual_data[curstart]))  # 输出当前测试点查询。
        file_test.write("range:{},{}\n".format(individual_data[curstart], individual_data[curstart]))  # 将当前测试点查询写入测试输出文件。
        test_start += test_loopstep  # 将测试点查询位置向后推进一个均匀步长。

def gen_uniform_workload(file_train, file_test, all_data, individual_data, data_size, selectivities=[0.00001, 0], train_query_amount=1000, test_query_amount=100):  # 生成均匀扫描式的训练/测试 workload。
    sizel = len(individual_data)  # 记录去重有序键值数量。
    for selectivity in selectivities:  # 对每一档选择率分别生成训练与测试查询。
        print("selectivity {} start".format(selectivity))  # 输出当前选择率开始生成的日志。
        file_train.write("selectivity {} start\n".format(selectivity))  # 将当前选择率标记写入训练输出文件。
        file_test.write("selectivity {} start\n".format(selectivity))  # 将当前选择率标记写入测试输出文件。
        if selectivity == 0:  # 如果当前要生成点查询。
            select_length = 1  # 点查询按长度 1 处理。
        else:  # 如果当前要生成范围查询。
            select_length = int(selectivity * sizel)  # 根据选择率换算当前查询覆盖的离散值长度。

        train_loopstep = int(sizel / train_query_amount)  # 计算训练查询在值域上的均匀步长。
        test_loopstep = int(sizel / test_query_amount)  # 计算测试查询在值域上的均匀步长。

        train_start = random.randint(0, train_loopstep-1)  # 随机选择训练查询的起始偏移位置。
        test_start = random.randint(0, test_loopstep-1)  # 随机选择测试查询的起始偏移位置。

        for _ in range(train_query_amount):  # 逐条生成训练查询。
            curends = min(train_start + select_length, sizel - 1)  # 计算当前训练查询的结束位置，并防止越界。
            print("range:{},{}".format(individual_data[train_start], individual_data[curends]))  # 输出当前训练查询边界。
            file_train.write("range:{},{}\n".format(individual_data[train_start], individual_data[curends]))  # 将当前训练查询写入训练输出文件。
            train_start += train_loopstep  # 将训练起点向后推进一个均匀步长。

        for _ in range(test_query_amount):  # 逐条生成测试查询。
            curends = min(test_start + select_length, sizel - 1)  # 计算当前测试查询的结束位置，并防止越界。
            print("range:{},{}".format(individual_data[test_start], individual_data[curends]))  # 输出当前测试查询边界。
            file_test.write("range:{},{}\n".format(individual_data[test_start], individual_data[curends]))  # 将当前测试查询写入测试输出文件。
            test_start += test_loopstep  # 将测试起点向后推进一个均匀步长。



def gen_range_workload_with_selectivity(file, directory, column, selectivities=[0.00001]):  # 生成带选择率分组标记的较均匀范围查询 workload。
    """
    较为均匀的范围查负载生成，因为照顾了域值范围内每个均匀的小范围，生成结果带opt索引的值
    :param directory:
    :param column:
    :return:
    """
    # 生成这样的负载，列出所有唯一的值，选择度就是唯一值向后推的个数，然后选择500个查询。步长为切割为500份。 
    data_list, all_data = _obtain_data(directory, column)  # 按原脚本写法读取数据，保留现有接口假设。
    sizel = len(all_data)  # 记录原始数据长度。
    print("sizel is {}".format(sizel))  # 输出数据长度。
    selectlen = [int(v * sizel) for v in selectivities]  # 根据选择率换算各档查询长度。
    workload = [[] for i in range(3)]  # 初始化三档 workload 容器。
    loopstep = int(sizel / 500)  # 计算均匀扫过值域时的步长。
    print("loop step is {}".format(loopstep))  # 输出当前步长。
    print("cur select step is {}".format(selectlen))  # 输出各档选择率对应的长度。
    curstart = random.randint(0, loopstep-1)  # 随机选择起始位置偏移。
    while curstart < sizel:  # 持续沿值域向后推进，直到覆盖完整数据范围。
        curends = [min(curstart + v, sizel - 1) for v in selectlen]  # 计算各档选择率下当前查询的结束位置。
        for i in range(3):  # 逐档记录当前起点下的查询区间。
            workload[i].append([data_list[curstart], data_list[curends[i]]])  # 将当前档位的查询加入对应 workload 列表。
        curstart += loopstep  # 起点向后推进一个步长。
    for j in range(3):  # 逐档输出所有查询。
        selectivity = selectivities[j]  # 取出当前档位的选择率。
        if selectivity <= 0.0000001:  # 如果选择率极小，则视为点查询模式。
            print("selectivity point start")  # 输出点查询模式开始日志。
            file.write("selectivity point start\n")  # 将点查询模式标记写入输出文件。
        else:  # 否则按范围查询模式处理。
            print("selectivity {} start".format(selectivity))  # 输出当前选择率开始生成的日志。
            file.write("selectivity {} start\n".format(selectivity))  # 将当前选择率标记写入输出文件。

        for i in range(len(workload[0])):  # 逐条输出当前档位的全部查询。
            print("range:{},{}".format(workload[j][i][0], workload[j][i][1]))  # 在控制台输出当前查询边界。
            file.write("range:{},{}\n".format(workload[j][i][0], workload[j][i][1]))  # 将当前查询写入输出文件。


def gen_range_workload(directory, column):  # 生成带命中记录统计的均匀范围查询分析结果。
    """
    较为均匀的范围查负载生成，因为照顾了域值范围内每个均匀的小范围，生成结果带opt索引的值
    :param directory:
    :param column:
    :return:
    """
    # 生成这样的负载，列出所有唯一的值，选择度就是唯一值向后推的个数，然后选择500个查询。步长为切割为500份。 
    data_list, recordmap, all_data = _obtain_data(directory, column)  # 按原脚本接口读取数据列表、记录映射和原始数据。
    sizel = len(data_list)  # 记录去重数据长度。
    def getoptres(sindex, eindex):  # 根据位置范围统计当前查询命中的记录数量。
        curset = set()  # 初始化当前命中记录集合。
        for i in range(sindex, eindex+1):  # 遍历当前范围内所有离散值位置。
            curset = curset.union(recordmap[data_list[i]])  # 累积这些值对应的记录集合。
        return len(curset)  # 返回命中记录数。
    print("sizel is {}".format(sizel))  # 输出当前去重数据长度。
    selectivities = [0.00001, 0.0001, 0.001]  # 定义三档选择率。
    selectlen = [int(v * sizel) for v in selectivities]  # 根据选择率换算三档查询长度。
    workload = [[] for i in range(3)]  # 初始化三档查询区间列表。
    optres = [[] for i in range(3)]  # 初始化三档命中记录数列表。
    loopstep = int(sizel / 500)  # 计算均匀扫过值域的步长。
    print("loop step is {}".format(loopstep))  # 输出当前步长。
    print("cur select step is {}".format(selectlen))  # 输出各档选择率对应长度。
    curstart = random.randint(0, loopstep-1)  # 随机选择起始偏移位置。
    while curstart < sizel:  # 持续沿值域向后推进直至完成扫描。
        curends = [min(curstart + v, sizel - 1) for v in selectlen]  # 计算各档查询结束位置。
        for i in range(3):  # 逐档记录当前查询与命中数。
            workload[i].append([data_list[curstart], data_list[curends[i]]])  # 保存当前档位的查询范围。
            optres[i].append(getoptres(curstart, curends[i]))  # 保存当前档位查询对应的命中记录数。
        curstart += loopstep  # 将起点向后推进一个步长。
    for j in range(3):  # 逐档输出统计结果。
        print("select {} workload".format(j+1))  # 输出当前档位编号。
        for i in range(len(workload[0])):  # 逐条输出当前档位中的查询与命中结果。
            print("search range is {}-{}, opt res is {}".format(workload[j][i][0], workload[j][i][1], optres[j][i]))  # 输出查询边界与命中记录数。
        print("opt avg is {}".format(sum(optres[j]) / len(optres[j])))  # 输出当前档位的平均命中记录数。

def gen_workload_opt(directory, column, max_files=None, file_offset=0):  # 生成带 opt 索引视角的较均匀点查询分析结果。
    """
    较为均匀的点查负载生成，因为照顾了域值范围内每个均匀的小范围，生成结果带opt索引的值
    :param directory:
    :param column:
    """
    files = _list_files(directory, max_files=max_files, file_offset=file_offset)  # 先根据限制参数确定待读取文件集合。
    print("read data files {}, max_files {}, file_offset {}".format(len(files), max_files, file_offset))  # 输出本轮读取规模信息。
    data_list = list()  # 初始化数据值列表。
    kvmap = {}  # 初始化值到文件/row group 标识集合的映射。
    for file in files:  # 逐个遍历待读取文件。
        table = pp.ParquetFile(file)  # 打开当前 Parquet 文件。
        num_of_row_groups = table.num_row_groups  # 获取当前文件的 row group 数量。
        for row_group_index in range(num_of_row_groups):  # 逐个扫描当前文件中的 row group。
            row_group_contents = table.read_row_group(row_group_index, columns=[column])  # 只读取目标列，减少无关 IO。
            for record in row_group_contents.column(column):  # 遍历当前 row group 中目标列的每条记录。
                # 先按整型字段处理，后续如果需要可扩展到其他类型。 
                if str(record) == 'None':  # 如果当前记录为空值。
                    continue  # 跳过空值。
                record = getRecord(record)  # 将原始记录转换为统一整数表示。
                if record not in kvmap:  # 如果该值首次出现。
                    kvmap[record] = set()  # 先初始化其对应的文件/row group 集合。
                data_list.append(record)  # 将当前值加入值列表。
                kvmap[record].add(file + "_" + str(row_group_index))  # 记录该值出现在哪个文件和 row group 中。
    data_list.sort()  # 对值列表排序，便于按位置均匀取样。
    # 生成 2000 个点查，步长为 data_list 长度除以 2000。 
    datal = len(data_list)  # 记录当前值列表长度。
    step = int(datal / 2000)  # 计算均匀取样步长。
    curindex = 0  # 初始化当前取样位置。
    while curindex < datal:  # 持续沿值列表向后推进，直到遍历完成。
        _key = data_list[curindex]  # 取出当前位置对应的键值。
        _len = len(kvmap[_key])  # 计算该键值对应命中的文件/row group 数量。
        print("key is:{}".format(_key))  # 输出当前键值。
        curindex += step  # 位置向后推进一个步长。



if __name__=="__main__":  # 只有直接运行当前脚本时，才执行下面的数据读取与 workload 生成流程。

    max_files = 10  # 指定本次最多读取的文件数量，避免全量读取过慢。
    file_offset = 0  # 指定文件读取偏移量，当前从排序后的第一个文件开始读。

# *************************************************Cluster********************************************************

    # directory = "/mydata/bigdata/data/Maps/"  # 指定 Maps 数据集目录。
    # f_range = TrainPredictWorkloadWriter(open("./maps_workloadAware_range_train.workload", "w+"), open("./maps_workloadAware_range_test.workload", "w+"))  # 打开 Maps workload-aware 训练/测试范围查询输出文件。
    # f_point = TrainPredictWorkloadWriter(open("./maps_workloadAware_point_train.workload", "w+"), open("./maps_workloadAware_point_test.workload", "w+"))
    # print("Start read data {}......".format(directory))  # 输出开始读取 Maps 数据的日志。
    # all_data, individual_data, data_size = _obtain_data(directory, "lon", max_files=max_files, file_offset=file_offset)  # 读取 Maps 数据集中经度列的频次统计与排序键值。
    # print("Read data finish !")  # 输出 Maps 数据读取完成日志。
    # generate_query_clustered(f_range, directory, "lon", all_data, individual_data, data_size, selectivities=[0.00001], randomseed=0, cluster_amount=20,
    #                          queries_in_each_cluster=50, percentage=1)  # 为 Maps 数据集生成聚簇范围查询 workload。
    # generate_point_query_clustered(f_point, directory, "lon", all_data, individual_data, data_size, randomseed=0, cluster_amount=20,
    #                          queries_in_each_cluster=50, percentage=1)  # 为 Maps 数据集生成聚簇点查询 workload。
    # f_range.close()  # 关闭 Maps 输出文件。
    # f_point.close()  # 关闭 Maps 输出文件。


    # directory = "/mydata/bigdata/data/StoreSales/"  # 指定 StoreSales 数据集目录。
    # f_range = TrainPredictWorkloadWriter(open("./storesales_workloadAware_range_train.workload", "w+"), open("./storesales_workloadAware_range_test.workload", "w+"))  # 打开 StoreSales workload-aware 训练/测试范围查询输出文件。
    # f_point = TrainPredictWorkloadWriter(open("./storesales_workloadAware_point_train.workload", "w+"), open("./storesales_workloadAware_point_test.workload", "w+"))
    # all_data, individual_data, data_size = _obtain_data(directory, "ss_ticket_number", max_files=max_files, file_offset=file_offset)  # 读取 StoreSales 数据集票号列的频次统计与排序键值。
    # generate_query_clustered(f_range, directory, "ss_ticket_number", all_data, individual_data, data_size, selectivities=[0.00001],
    #                      randomseed=0, cluster_amount=20,
    #                      queries_in_each_cluster=50, percentage=1)  # 为 StoreSales 数据集生成聚簇范围查询 workload。
    # generate_point_query_clustered(f_point, directory, "ss_ticket_number", all_data, individual_data, data_size, randomseed=0,
    #                            cluster_amount=20,
    #                            queries_in_each_cluster=50, percentage=1)  # 为 StoreSales 数据集生成聚簇点查询 workload。
    # f_range.close()  # 关闭 StoreSales 输出文件。
    # f_point.close()

    # directory = "/mydata/bigdata/data/Wikipedia/"  # 指定 Wikipedia 数据集目录。
    # f_range = TrainPredictWorkloadWriter(open("./wiki_workloadAware_range_train.workload", "w+"), open("./wiki_workloadAware_range_test.workload", "w+"))  # 打开 Wikipedia workload-aware 训练/测试范围查询输出文件。
    # f_point = TrainPredictWorkloadWriter(open("./wiki_workloadAware_point_train.workload", "w+"), open("./wiki_workloadAware_point_test.workload", "w+"))
    # print("Start read data {}......".format(directory))  # 输出开始读取 Wikipedia 数据的日志。
    # all_data, individual_data, data_size = _obtain_data(directory, "pagecount", max_files=max_files, file_offset=file_offset)  # 读取 Wikipedia 数据集中 pagecount 列的频次统计与排序键值。
    # print("Read data finish !")  # 输出 Wikipedia 数据读取完成日志。 
    # generate_query_clustered(f_range, directory, "pagecount", all_data, individual_data, data_size, selectivities=[0.00001], randomseed=0, cluster_amount=20,
    #                          queries_in_each_cluster=50, percentage=1)  # 为 Wikipedia 数据集生成聚簇范围查询 workload。
    # generate_point_query_clustered(f_point, directory, "pagecount", all_data, individual_data, data_size, randomseed=0, cluster_amount=20,
    #                          queries_in_each_cluster=50, percentage=1)  # 为 Wikipedia 数据集生成聚簇点查询 workload。
    # f_range.close()  # 关闭 Wikipedia 输出文件。
    # f_point.close()  # 关闭 Wikipedia 输出文件。


# *************************************************Uniform********************************************************

    directory = "/mydata/bigdata/data/Maps/"  # 指定 Maps 数据集目录。
    f_range_train = open("./maps_uniform_range_train.workload", "w+")  # 打开 Maps 均匀范围查询训练输出文件。
    f_range_test = open("./maps_uniform_range_test.workload", "w+")  # 打开 Maps 均匀范围查询测试输出文件。
    f_point_train = open("./maps_uniform_point_train.workload", "w+")  # 打开 Maps 均匀点查询训练输出文件。
    f_point_test = open("./maps_uniform_point_test.workload", "w+")
    print("Start read data {}......".format(directory))  # 输出开始读取 Maps 数据的日志。
    all_data, individual_data, data_size = _obtain_data(directory, "lon", max_files=max_files, file_offset=file_offset)  # 读取 Maps 经度列数据。
    print("Read data finish !")  # 输出 Maps 数据读取完成日志。
    gen_uniform_range_workload_split(f_range_train, f_range_test, all_data, individual_data, data_size, selectivities=[0.00001], train_query_amount=1000, test_query_amount=100)  # 为 Maps 生成均匀范围查询 workload。
    gen_uniform_point_workload_split(f_point_train, f_point_test, all_data, individual_data, data_size, train_query_amount=1000, test_query_amount=100)  # 为 Maps 生成均匀点查询 workload。
    f_range_train.close()  # 关闭 Maps 均匀范围查询训练输出文件。
    f_range_test.close()  # 关闭 Maps 均匀范围查询测试输出文件。
    f_point_train.close()  # 关闭 Maps 均匀点查询训练输出文件。
    f_point_test.close()  # 关闭 Maps 均匀点查询测试输出文件。
    
    directory = "/mydata/bigdata/data/StoreSales/"  # 指定 StoreSales 数据集目录。
    f_range_train = open("./storesales_uniform_range_train.workload", "w+")  # 打开 StoreSales 均匀范围查询训练输出文件。
    f_range_test = open("./storesales_uniform_range_test.workload", "w+")  # 打开 StoreSales 均匀范围查询测试输出文件。
    f_point_train = open("./storesales_uniform_point_train.workload", "w+")  # 打开 StoreSales 均匀点查询训练输出文件。
    f_point_test = open("./storesales_uniform_point_test.workload", "w+")
    print("Start read data {}......".format(directory))  # 输出开始读取 StoreSales 数据的日志。
    all_data, individual_data, data_size = _obtain_data(directory, "ss_ticket_number", max_files=max_files, file_offset=file_offset)  # 读取 StoreSales 票号列数据。
    print("Read data finish !")  # 输出 StoreSales 数据读取完成日志。
    gen_uniform_range_workload_split(f_range_train, f_range_test, all_data, individual_data, data_size, selectivities=[0.00001], train_query_amount=1000, test_query_amount=100)  # 为 StoreSales 生成均匀范围查询 workload。
    gen_uniform_point_workload_split(f_point_train, f_point_test, all_data, individual_data, data_size, train_query_amount=1000, test_query_amount=100)  # 为 StoreSales 生成均匀点查询 workload。
    f_range_train.close()  # 关闭 StoreSales 均匀范围查询训练输出文件。
    f_range_test.close()  # 关闭 StoreSales 均匀范围查询测试输出文件。
    f_point_train.close()  # 关闭 StoreSales 均匀点查询训练输出文件。
    f_point_test.close()  # 关闭 StoreSales 均匀点查询测试输出文件。
    
    
    directory = "/mydata/bigdata/data/Wikipedia/"  # 指定 Wikipedia 数据集目录。
    f_range_train = open("./wiki_uniform_range_train.workload", "w+")  # 打开 Wikipedia 均匀范围查询训练输出文件。
    f_range_test = open("./wiki_uniform_range_test.workload", "w+")  # 打开 Wikipedia 均匀范围查询测试输出文件。
    f_point_train = open("./wiki_uniform_point_train.workload", "w+")  # 打开 Wikipedia 均匀点查询训练输出文件。
    f_point_test = open("./wiki_uniform_point_test.workload", "w+")
    print("Start read data {}......".format(directory))  # 输出开始读取 Wikipedia 数据的日志。
    all_data, individual_data, data_size = _obtain_data(directory, "pagecount", max_files=max_files, file_offset=file_offset)  # 读取 Wikipedia pagecount 列数据。
    print("Read data finish !")  # 输出 Wikipedia 数据读取完成日志。
    gen_uniform_range_workload_split(f_range_train, f_range_test, all_data, individual_data, data_size, selectivities=[0.00001], train_query_amount=1000, test_query_amount=100)  # 为 Wikipedia 生成均匀范围查询 workload。
    gen_uniform_point_workload_split(f_point_train, f_point_test, all_data, individual_data, data_size, train_query_amount=1000, test_query_amount=100)  # 为 Wikipedia 生成均匀点查询 workload。
    f_range_train.close()  # 关闭 Wikipedia 均匀范围查询训练输出文件。
    f_range_test.close()  # 关闭 Wikipedia 均匀范围查询测试输出文件。
    f_point_train.close()  # 关闭 Wikipedia 均匀点查询训练输出文件。
    f_point_test.close()  # 关闭 Wikipedia 均匀点查询测试输出文件。


# # *************************************************longterm mix********************************************************
#
    # directory = "/mydata/data_100/Maps/"  # 旧版 Maps 长期混合 workload 生成入口，当前保留注释。
    # f = open("./maps_cluster_longterm_mix.workload", "w+")  # 旧版 Maps 长期混合 workload 输出文件。
    # print("Start read data {}......".format(directory))  # 旧版 Maps 长期混合数据读取开始日志。
    # all_data, individual_data, data_size = _obtain_data(directory, "lon")  # 旧版读取 Maps 经度列数据。
    # print("Read data finish !")  # 旧版 Maps 数据读取完成日志。
    # generate_query_clustered_mix(f, all_data, individual_data, data_size, selectivities=[0.00001, 0.000001, 0.0000001, 0], randomseed=0, cluster_amount=10, queries_in_each_cluster=15)  # 旧版生成第一阶段长期混合查询。
    # generate_query_clustered_mix(f, all_data, individual_data, data_size, selectivities=[0.00001, 0.000001, 0.0000001, 0], randomseed=0, cluster_amount=20, queries_in_each_cluster=15)  # 旧版生成第二阶段长期混合查询。
    # generate_query_clustered_mix(f, all_data, individual_data, data_size, selectivities=[0.00001, 0.000001, 0.0000001, 0], randomseed=0, cluster_amount=30, queries_in_each_cluster=15)  # 旧版生成第三阶段长期混合查询。
    # f.close()  # 关闭旧版 Maps 长期混合 workload 文件。
    #
    #
    # directory = "/mydata/data_100/StoreSales/"  # 旧版 StoreSales 长期混合 workload 生成入口，当前保留注释。
    # f = open("./storesales_cluster_longterm_mix.workload", "w+")  # 旧版 StoreSales 长期混合 workload 输出文件。
    # print("Start read data {}......".format(directory))  # 旧版 StoreSales 长期混合数据读取开始日志。
    # all_data, individual_data, data_size = _obtain_data(directory, "ss_ticket_number")  # 旧版读取 StoreSales 票号列数据。
    # print("Read data finish !")  # 旧版 StoreSales 数据读取完成日志。
    # generate_query_clustered_mix(f, all_data, individual_data, data_size, selectivities=[0.00001, 0.000001, 0.0000001, 0], randomseed=0, cluster_amount=10, queries_in_each_cluster=15)  # 旧版生成第一阶段长期混合查询。
    # generate_query_clustered_mix(f, all_data, individual_data, data_size, selectivities=[0.00001, 0.000001, 0.0000001, 0], randomseed=0, cluster_amount=20, queries_in_each_cluster=15)  # 旧版生成第二阶段长期混合查询。
    # generate_query_clustered_mix(f, all_data, individual_data, data_size, selectivities=[0.00001, 0.000001, 0.0000001, 0], randomseed=0, cluster_amount=30, queries_in_each_cluster=15)  # 旧版生成第三阶段长期混合查询。
    # f.close()  # 关闭旧版 StoreSales 长期混合 workload 文件。
    #
    #
    # directory = "/mydata/data_100/Wikipedia/"  # 旧版 Wikipedia 长期混合 workload 生成入口，当前保留注释。
    # f = open("./wiki_cluster_longterm_mix.workload", "w+")  # 旧版 Wikipedia 长期混合 workload 输出文件。
    # print("Start read data {}......".format(directory))  # 旧版 Wikipedia 长期混合数据读取开始日志。
    # all_data, individual_data, data_size = _obtain_data(directory, "pagecount")  # 旧版读取 Wikipedia pagecount 列数据。
    # print("Read data finish !")  # 旧版 Wikipedia 数据读取完成日志。
    # generate_query_clustered_mix(f, all_data, individual_data, data_size, selectivities=[0.00001, 0.000001, 0.0000001, 0], randomseed=0, cluster_amount=10, queries_in_each_cluster=15)  # 旧版生成第一阶段长期混合查询。
    # generate_query_clustered_mix(f, all_data, individual_data, data_size, selectivities=[0.00001, 0.000001, 0.0000001, 0], randomseed=0, cluster_amount=20, queries_in_each_cluster=15)  # 旧版生成第二阶段长期混合查询。
    # generate_query_clustered_mix(f, all_data, individual_data, data_size, selectivities=[0.00001, 0.000001, 0.0000001, 0], randomseed=0, cluster_amount=30, queries_in_each_cluster=15)  # 旧版生成第三阶段长期混合查询。
    # f.close()  # 关闭旧版 Wikipedia 长期混合 workload 文件。

#     # # *************************************************mix_clustered********************************************************

    # directory = "/mydata/bigdata/data/Maps/"  # 指定 Maps 数据集目录。
    # f_train = open("./maps_cluster_mix.workload", "w+")  # 打开 Maps 混合训练 workload 输出文件。
    # f_test = open("./maps_cluster_mix_test.workload", "w+")  # 打开 Maps 混合测试 workload 输出文件。
    # print("Start read data {}......".format(directory))  # 输出开始读取 Maps 数据的日志。
    # all_data, individual_data, data_size = _obtain_data(directory, "lon", max_files=max_files, file_offset=file_offset)  # 读取 Maps 经度列的频次统计与排序键值。
    # print("Read data finish !")  # 输出 Maps 数据读取完成日志。
    # generate_query_clustered_mix(f_train, f_test, all_data, individual_data, data_size, selectivities=[0.00001, 0.000001, 0.0000001, 0], randomseed=0, cluster_amount=20, queries_in_each_cluster=15)  # 为 Maps 生成训练/测试拆分的混合聚簇 workload。
    # f_train.close()  # 关闭 Maps 训练输出文件。
    # f_test.close()  # 关闭 Maps 测试输出文件。


    # directory = "/mydata/bigdata/data/StoreSales/"  # 指定 StoreSales 数据集目录。
    # f_train = open("./storesales_cluster_mix.workload", "w+")  # 打开 StoreSales 混合训练 workload 输出文件。
    # f_test = open("./storesales_cluster_mix_test.workload", "w+")  # 打开 StoreSales 混合测试 workload 输出文件。
    # print("Start read data {}......".format(directory))  # 输出开始读取 StoreSales 数据的日志。
    # all_data, individual_data, data_size = _obtain_data(directory, "ss_ticket_number", max_files=max_files, file_offset=file_offset)  # 读取 StoreSales 票号列的频次统计与排序键值。
    # print("Read data finish !")  # 输出 StoreSales 数据读取完成日志。
    # generate_query_clustered_mix(f_train, f_test, all_data, individual_data, data_size, selectivities=[0.00001, 0.000001, 0.0000001, 0], randomseed=0, cluster_amount=20, queries_in_each_cluster=15)  # 为 StoreSales 生成训练/测试拆分的混合聚簇 workload。
    # f_train.close()  # 关闭 StoreSales 训练输出文件。
    # f_test.close()  # 关闭 StoreSales 测试输出文件。


    # directory = "/mydata/bigdata/data/Wikipedia/"  # 指定 Wikipedia 数据集目录。
    # f_train = open("./wiki_cluster_mix.workload", "w+")  # 打开 Wikipedia 混合训练 workload 输出文件。
    # f_test = open("./wiki_cluster_mix_test.workload", "w+")  # 打开 Wikipedia 混合测试 workload 输出文件。
    # print("Start read data {}......".format(directory))  # 输出开始读取 Wikipedia 数据的日志。
    # all_data, individual_data, data_size = _obtain_data(directory, "pagecount", max_files=max_files, file_offset=file_offset)  # 读取 Wikipedia pagecount 列的频次统计与排序键值。
    # print("Read data finish !")  # 输出 Wikipedia 数据读取完成日志。
    # generate_query_clustered_mix(f_train, f_test, all_data, individual_data, data_size, selectivities=[0.00001, 0.000001, 0.0000001, 0], randomseed=0, cluster_amount=20, queries_in_each_cluster=15)  # 为 Wikipedia 生成训练/测试拆分的混合聚簇 workload。
    # f_train.close()  # 关闭 Wikipedia 训练输出文件。
    # f_test.close()  # 关闭 Wikipedia 测试输出文件。

# # # *************************************************mix_uniform********************************************************
    # directory = "/mydata/bigdata/data/Maps/"  # 指定 Maps 数据集目录。
    # f_train = open("./maps_uniform_train.workload", "w+")  # 打开 Maps 均匀训练 workload 输出文件。
    # f_test = open("./maps_uniform_test.workload", "w+")  # 打开 Maps 均匀测试 workload 输出文件。
    # print("Start read data {}......".format(directory))  # 输出开始读取 Maps 数据的日志。
    # all_data, individual_data, data_size = _obtain_data(directory, "lon", max_files=max_files, file_offset=file_offset)  # 读取 Maps 经度列的频次统计与排序键值。
    # print("Read data finish !")  # 输出 Maps 数据读取完成日志。
    # gen_uniform_workload(f_train, f_test, all_data, individual_data, data_size, selectivities=[0.00001, 0])  # 为 Maps 生成均匀训练/测试 workload。
    # f_train.close()  # 关闭 Maps 均匀训练输出文件。
    # f_test.close()  # 关闭 Maps 均匀测试输出文件。


    # directory = "/mydata/bigdata/data/StoreSales/"  # 指定 StoreSales 数据集目录。
    # f_train = open("./storesales_uniform_train.workload", "w+")  # 打开 StoreSales 均匀训练 workload 输出文件。
    # f_test = open("./storesales_uniform_test.workload", "w+")  # 打开 StoreSales 均匀测试 workload 输出文件。
    # print("Start read data {}......".format(directory))  # 输出开始读取 StoreSales 数据的日志。
    # all_data, individual_data, data_size = _obtain_data(directory, "ss_ticket_number", max_files=max_files, file_offset=file_offset)  # 读取 StoreSales 票号列的频次统计与排序键值。
    # print("Read data finish !")  # 输出 StoreSales 数据读取完成日志。
    # gen_uniform_workload(f_train, f_test, all_data, individual_data, data_size, selectivities=[0.00001, 0])  # 为 StoreSales 生成均匀训练/测试 workload。
    # f_train.close()  # 关闭 StoreSales 均匀训练输出文件。
    # f_test.close()  # 关闭 StoreSales 均匀测试输出文件。


    # directory = "/mydata/bigdata/data/Wikipedia/"  # 指定 Wikipedia 数据集目录。
    # f_train = open("./wiki_uniform_train.workload", "w+")  # 打开 Wikipedia 均匀训练 workload 输出文件。
    # f_test = open("./wiki_uniform_test.workload", "w+")  # 打开 Wikipedia 均匀测试 workload 输出文件。
    # print("Start read data {}......".format(directory))  # 输出开始读取 Wikipedia 数据的日志。
    # all_data, individual_data, data_size = _obtain_data(directory, "pagecount", max_files=max_files, file_offset=file_offset)  # 读取 Wikipedia pagecount 列的频次统计与排序键值。
    # print("Read data finish !")  # 输出 Wikipedia 数据读取完成日志。
    # gen_uniform_workload(f_train, f_test, all_data, individual_data, data_size, selectivities=[0.00001, 0])  # 为 Wikipedia 生成均匀训练/测试 workload。
    # f_train.close()  # 关闭 Wikipedia 均匀训练输出文件。
    # f_test.close()  # 关闭 Wikipedia 均匀测试输出文件。
