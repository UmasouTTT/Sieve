"""StoreSales / ss_ticket_number 列的 SPA-only workload-aware 实验入口。  # 对齐 workload_aware_compare_ss_qdtree.py。

该脚本复用同目录下 workload_aware_compare_spa.py 中的通用 replay/统计逻辑，  # 避免三份数据集重复维护同一套 SPA 评测函数。
这里只负责声明 StoreSales 的数据目录、索引列和 train/predict workload 列表。  # 结构与现有 qdtree dataset-specific 脚本一致。
"""

import os  # 导入路径工具，用于把同目录加入模块搜索路径。
import sys  # 导入 sys，用于调整模块搜索路径。

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))  # 获取当前 index_compare 脚本目录。
if SCRIPT_DIR not in sys.path:  # 避免重复插入同目录路径。
    sys.path.insert(0, SCRIPT_DIR)  # 加入同目录，方便导入通用 SPA compare 模块。

from workload_aware_compare_spa import compareCurDataset_with_train  # 复用 SPA 的通用 train/predict 评测函数。


if __name__ == "__main__":  # 脚本直接运行时执行 StoreSales 默认实验。
    directory = "/mydata/bigdata/data/StoreSales/"  # StoreSales 数据集目录，与 ss_qdtree 脚本保持一致。
    column = "ss_ticket_number"  # StoreSales workload 使用票号列。
    max_files = 10  # 默认读取前 1 个文件，和非 Maps qdtree 脚本的轻量入口保持一致。
    file_offset = 0  # 默认从第 0 个文件开始读取。

    train_prelogs = [  # 训练 workload 列表。
        "./prelogs/100GB/uniform/with_predict/train/storesales_uniform_range.workload",  # uniform range 训练 workload。
        "./prelogs/100GB/uniform/with_predict/train/storesales_uniform_point.workload",  # uniform point 训练 workload。
        "./prelogs/100GB/cluster/with_predict/train/storesales_workloadAware.workload",  # cluster range 训练 workload。
        "./prelogs/100GB/cluster/with_predict/train/storesales_workloadAware_point.workload",  # cluster point 训练 workload。
        "./prelogs/100GB/cluster/mix/with_predict/train/storesales_cluster_mix.workload",  # cluster mix 训练 workload。
        "./prelogs/100GB/uniform/mix/with_predict/train/storesales_uniform_mix.workload",  # uniform mix 训练 workload。
    ]  # 训练 workload 列表结束。

    predict_prelogs = [  # 预测 workload 列表。
        "./prelogs/100GB/uniform/with_predict/predict/storesales_uniform_range.workload",  # uniform range 测试 workload。
        "./prelogs/100GB/uniform/with_predict/predict/storesales_uniform_point.workload",  # uniform point 测试 workload。
        "./prelogs/100GB/cluster/with_predict/predict/storesales_workloadAware.workload",  # cluster range 测试 workload。
        "./prelogs/100GB/cluster/with_predict/predict/storesales_workloadAware_point.workload",  # cluster point 测试 workload。
        "./prelogs/100GB/cluster/mix/with_predict/predict/storesales_cluster_mix.workload",  # cluster mix 测试 workload。
        "./prelogs/100GB/uniform/mix/with_predict/predict/storesales_uniform_mix.workload",  # uniform mix 测试 workload。
    ]  # 预测 workload 列表结束。

    for train_prelog, predict_prelog in zip(train_prelogs, predict_prelogs):  # 逐组运行 train/predict 实验。
        print("\ntest on prelog {}".format(train_prelog))  # 输出当前训练 workload。
        compareCurDataset_with_train(directory, column, train_prelog, predict_prelog, max_files=max_files, file_offset=file_offset)  # 预热并评测当前 workload。
