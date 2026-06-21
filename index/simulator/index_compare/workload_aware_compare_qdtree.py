"""Qd-tree-only workload-aware 实验入口。

Qd-tree 使用 train prelog 学习 workload-aware 值域分区，再在 predict prelog
上重放查询。该脚本只保留 Qd-tree 构建、查询计时和返回数据行数统计。
"""

import sys  # 导入 sys，用于把项目根目录加入模块搜索路径。
import time  # 导入 time，用于统计索引构建和查询耗时。

sys.path.append("../../../")  # 将项目根目录加入 sys.path，方便从 index 包导入模块。

from param import args  # 导入全局实验参数，主要使用 args.row_group_size 和 args.qdtree_interval_extension。
from index.qdTreeIndex import RootQdTreeIndex  # 导入 Qd-tree 适配器，用于构建和查询索引。


def _parse_search_range(line):  # 从 workload 单行解析查询闭区间。
    """从 workload 的 range/point 行解析闭区间查询。"""
    stripped = line.strip()  # 去掉行首尾空白，避免换行影响判断。
    if stripped.startswith("range"):  # 判断当前行是否是范围查询。
        values = stripped.split(":", 1)[1].split(",")  # 取冒号后的两个端点 token。
        return [int(float(values[0])), int(float(values[1]))]  # 将端点转成整数闭区间并返回。
    if stripped.startswith("point"):  # 判断当前行是否是点查询。
        value = int(float(stripped.split(":", 1)[1].split(",")[0]))  # 解析点查询值，兼容浮点字符串。
        return [value, value]  # 将点查询转换成左右端点相同的闭区间。
    return None  # 非查询行返回 None，由调用方跳过。


def _selectivity_label(line):  # 从 selectivity 分段行中提取分段标签。
    """提取 selectivity 分段标签，兼容旧 workload 的 'selectivity x start' 格式。"""
    parts = line.strip().split()  # 按空白切分分段行。
    if len(parts) >= 3:  # 旧格式通常是 selectivity、数值、start 三段。
        return parts[-2]  # 返回倒数第二段，也就是 selectivity 数值。
    if parts:  # 如果不是旧格式但仍有 token。
        return parts[-1]  # 使用最后一个 token 作为分段标签。
    return "unknown"  # 空行或异常格式统一标成 unknown。


def _print_segment(datasetdir, column, label, query_count, row_count, search_time):  # 输出某个分段的平均指标。
    """输出某个 selectivity 分段下的 Qd-tree 平均指标。"""
    if query_count == 0:  # 如果当前分段没有查询。
        return  # 没有样本时不输出，避免除零。
    query_label = "{} rangesearch".format(label) if label else "all queries"  # 组装当前分段的显示标签。
    print("for dataset {}, column {}, {}, qdtree avg rows is {}, search time is {}".format(datasetdir, column, query_label, row_count / query_count, search_time / query_count))  # 输出该分段的平均访问行数和平均查询时间。


def _replay_workload(qdtree, prelog, column, datasetdir=None, emit_segments=False):  # 重放 workload 并统计 Qd-tree 指标。
    """重放 workload，返回整体平均查询时间和平均访问数据行数。"""
    total_rows = 0  # 累计所有查询返回的需要访问行数。
    total_time = 0  # 累计所有查询的 range_search 耗时。
    total_queries = 0  # 累计所有被执行的查询数量。

    segment_rows = 0  # 累计当前 selectivity 分段的访问行数。
    segment_time = 0  # 累计当前 selectivity 分段的查询耗时。
    segment_queries = 0  # 累计当前 selectivity 分段的查询数量。
    current_selectivity = ""  # 保存当前 selectivity 分段标签。

    with open(prelog, "r", encoding="UTF-8") as workload:  # 打开待评测的 workload 文件。
        for line in workload:  # 逐行读取 workload。
            if "selectivity" in line:  # selectivity 行只表示分段边界。
                if emit_segments:  # 如果调用方要求输出分段指标。
                    _print_segment(datasetdir, column, current_selectivity, segment_queries, segment_rows, segment_time)  # 在进入新分段前输出上一分段。
                current_selectivity = _selectivity_label(line)  # 记录新分段的 selectivity 标签。
                segment_rows = 0  # 重置新分段访问行数。
                segment_time = 0  # 重置新分段查询耗时。
                segment_queries = 0  # 重置新分段查询数量。
                continue  # 分段标记不是查询，不继续执行 range_search。

            searchrange = _parse_search_range(line)  # 尝试从当前行解析查询范围。
            if searchrange is None:  # 如果当前行不是 range/point 查询。
                continue  # 跳过非查询行。

            curtime = time.time()  # 记录当前查询开始时间。
            qdtreeans = qdtree.range_search(searchrange, column)  # 执行 Qd-tree 查询，返回相交叶子中的全部行。
            elapsed = time.time() - curtime  # 计算当前查询耗时。

            result_size = len(qdtreeans)  # 统计当前查询需要访问的数据行数量。
            total_rows += result_size  # 累加整体访问行数。
            total_time += elapsed  # 累加整体查询耗时。
            total_queries += 1  # 累加整体查询数量。
            segment_rows += result_size  # 累加当前分段访问行数。
            segment_time += elapsed  # 累加当前分段查询耗时。
            segment_queries += 1  # 累加当前分段查询数量。

    if emit_segments:  # 文件结束后，如果需要分段输出。
        _print_segment(datasetdir, column, current_selectivity, segment_queries, segment_rows, segment_time)  # 补输出最后一个分段。

    if total_queries == 0:  # 如果 workload 中没有任何查询。
        return 0, 0  # 返回 0 指标，避免除零。
    return total_time / total_queries, total_rows / total_queries  # 返回平均查询时间和平均访问行数。


def evaluate_performance(qdtree, prelog, column):  # 对外提供整体评测函数。
    """重放 workload，返回 Qd-tree 的平均查询时间和平均访问数据行数。"""
    return _replay_workload(qdtree, prelog, column)  # 默认不输出分段，只返回整体平均值。


def evaluate_performance_by_selectivity(qdtree, prelog, column, datasetdir):  # 对外提供按 selectivity 分段输出的评测函数。
    """按 selectivity 分段输出 Qd-tree 指标，并返回整体平均指标。"""
    return _replay_workload(qdtree, prelog, column, datasetdir=datasetdir, emit_segments=True)  # 打开分段输出并返回整体平均值。


def compareCurDataset_with_train(datasetdir, column, train_prelog, predict_prelog):  # 用 train/predict 拆分方式评测 Qd-tree。
    """用 train workload 构建 Qd-tree，用 predict workload 评测。"""
    qdtree = RootQdTreeIndex(datasetdir, [column], train_prelog, args.row_group_size, args.qdtree_interval_extension)  # 用训练 workload 创建 Qd-tree 适配器，半开右端点扩展量由外部参数控制。
    curtime = time.time()  # 记录索引构建开始时间。
    qdtree.generateIndexes()  # 构建 Qd-tree 叶子和叶子到数据行的映射。
    print("qdtree initialization time is {} s".format(time.time() - curtime))  # 输出 Qd-tree 构建耗时。

    qdtree_search_time, qdtree_rows = evaluate_performance_by_selectivity(qdtree, predict_prelog, column, datasetdir)  # 在预测 workload 上评测 Qd-tree。
    total_rows = qdtree.column_record_counts.get(column, 0)  # 取出该列进入 Qd-tree 的总数据量，作为访问比例分母。
    qdtree_rows_ratio = qdtree_rows / total_rows if total_rows else 0  # 计算整体平均访问行数占总行数的比例，空列时返回 0。
    print("for dataset {}, column {}, qdtree avg rows is {}, avg rows ratio is {}, search time is {}".format(datasetdir, column, qdtree_rows, qdtree_rows_ratio, qdtree_search_time))  # 输出整体平均访问行数、访问比例和平均查询时间。
    return qdtree  # 返回已构建的 Qd-tree，便于交互式复用或调试。


def compareCurDataset(datasetdir, column, prelogfile):  # 用同一份 prelog 构建并评测 Qd-tree。
    """用同一份 prelog 构建并评测 Qd-tree。"""
    qdtree = RootQdTreeIndex(datasetdir, [column], prelogfile, args.row_group_size, args.qdtree_interval_extension)  # 用当前 workload 创建 Qd-tree 适配器，半开右端点扩展量由外部参数控制。
    curtime = time.time()  # 记录索引构建开始时间。
    qdtree.generateIndexes()  # 构建 Qd-tree 索引。
    print("qdtree initialization time is {} s".format(time.time() - curtime))  # 输出 Qd-tree 构建耗时。

    qdtree_search_time, qdtree_rows = evaluate_performance_by_selectivity(qdtree, prelogfile, column, datasetdir)  # 在同一 workload 上重放查询。
    print("for dataset {}, column {}, qdtree avg rows is {}, search time is {}".format(datasetdir, column, qdtree_rows, qdtree_search_time))  # 输出整体平均访问行数和平均查询时间。
    return qdtree  # 返回已构建的 Qd-tree 适配器。


if __name__ == "__main__":  # 脚本直接运行时执行三数据集的 mix workload 实验。
    directorys = [  # 定义每组实验的数据集目录，与 columns 和 workload 列表一一对应。
        "/mydata/data_100/StoreSales/",  # cluster mix StoreSales 数据目录。
        "/mydata/data_100/Wikipedia/",  # cluster mix Wikipedia 数据目录。
        "/mydata/data_100/Maps/",  # cluster mix Maps 数据目录。
        "/mydata/data_100/StoreSales/",  # uniform mix StoreSales 数据目录。
        "/mydata/data_100/Wikipedia/",  # uniform mix Wikipedia 数据目录。
        "/mydata/data_100/Maps/",  # uniform mix Maps 数据目录。
    ]  # 数据集目录列表结束。

    columns = [  # 定义每组实验的索引列，与 directorys 一一对应。
        "ss_ticket_number",  # StoreSales 使用票号列。
        "pagecount",  # Wikipedia 使用 pagecount 列。
        "lon",  # Maps 使用经度列。
        "ss_ticket_number",  # StoreSales uniform mix 仍使用票号列。
        "pagecount",  # Wikipedia uniform mix 仍使用 pagecount 列。
        "lon",  # Maps uniform mix 仍使用经度列。
    ]  # 索引列列表结束。

    train_prelogs = [  # 定义用于训练 Qd-tree 分区的 workload 列表。
        "./prelogs/100GB/cluster/mix/with_predict/train/storesales_cluster_mix.workload",  # StoreSales cluster mix 训练 workload。
        "./prelogs/100GB/cluster/mix/with_predict/train/wiki_cluster_mix.workload",  # Wikipedia cluster mix 训练 workload。
        "./prelogs/100GB/cluster/mix/with_predict/train/maps_cluster_mix.workload",  # Maps cluster mix 训练 workload。
        "./prelogs/100GB/uniform/mix/with_predict/train/storesales_uniform_mix.workload",  # StoreSales uniform mix 训练 workload。
        "./prelogs/100GB/uniform/mix/with_predict/train/wiki_uniform_mix.workload",  # Wikipedia uniform mix 训练 workload。
        "./prelogs/100GB/uniform/mix/with_predict/train/maps_uniform_mix.workload",  # Maps uniform mix 训练 workload。
    ]  # 训练 workload 列表结束。

    predict_prelogs = [  # 定义与训练 workload 一一对应的预测 workload 列表。
        "./prelogs/100GB/cluster/mix/with_predict/predict/storesales_cluster_mix.workload",  # StoreSales cluster mix 预测 workload。
        "./prelogs/100GB/cluster/mix/with_predict/predict/wiki_cluster_mix.workload",  # Wikipedia cluster mix 预测 workload。
        "./prelogs/100GB/cluster/mix/with_predict/predict/maps_cluster_mix.workload",  # Maps cluster mix 预测 workload。
        "./prelogs/100GB/uniform/mix/with_predict/predict/storesales_uniform_mix.workload",  # StoreSales uniform mix 预测 workload。
        "./prelogs/100GB/uniform/mix/with_predict/predict/wiki_uniform_mix.workload",  # Wikipedia uniform mix 预测 workload。
        "./prelogs/100GB/uniform/mix/with_predict/predict/maps_uniform_mix.workload",  # Maps uniform mix 预测 workload。
    ]  # 预测 workload 列表结束。

    for datasetdir, column, train_prelog, predict_prelog in zip(directorys, columns, train_prelogs, predict_prelogs):  # 逐组运行 train/predict 实验。
        print("test on prelog {}".format(train_prelog))  # 输出当前正在评测的训练 workload。
        compareCurDataset_with_train(datasetdir, column, train_prelog, predict_prelog)  # 构建并评测当前 workload 对应的 Qd-tree。
