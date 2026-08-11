"""Wikipedia / pagecount 列的 SPA-only workload-aware 实验入口。  # 对齐 workload_aware_compare_wiki_qdtree.py。

该脚本复用同目录下 workload_aware_compare_spa.py 中的通用 replay/统计逻辑，  # 三个数据集共享同一套 SPA 评测流程。
这里只声明 Wikipedia 的数据目录、索引列和 train/predict workload 列表。  # 方便直接与 qdtree 版本做结果对照。
"""

import os  # 导入路径工具，用于把同目录加入模块搜索路径。
import sys  # 导入 sys，用于调整模块搜索路径。

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))  # 获取当前 index_compare 脚本目录。
if SCRIPT_DIR not in sys.path:  # 避免重复插入同目录路径。
    sys.path.insert(0, SCRIPT_DIR)  # 加入同目录，方便导入通用 SPA compare 模块。

from workload_aware_compare_spa import run_workloads_in_parallel  # 复用 SPA 的通用 train/predict 并行评测函数。


if __name__ == "__main__":  # 脚本直接运行时执行 Wikipedia 默认实验。
    directory = "/mydata/bigdata/data/Wikipedia/"  # Wikipedia 数据集目录，与 wiki_qdtree 脚本保持一致。
    column = "pagecount"  # Wikipedia workload 使用 pagecount 列。
    max_files = 10  # 默认读取前 10 个文件，和非 Maps qdtree 脚本的轻量入口保持一致。
    file_offset = 0  # 默认从第 0 个文件开始读取。

    train_prelogs = [  # 训练 workload 列表。
        # "./prelogs/100GB/uniform/with_predict/train/wiki_uniform_range.workload",  # uniform range 训练 workload。
        # "./prelogs/100GB/uniform/with_predict/train/wiki_uniform_point.workload",  # uniform point 训练 workload。
        # "./prelogs/100GB/cluster/with_predict/train/wiki_workloadAware.workload",  # cluster range 训练 workload。
        # "./prelogs/100GB/cluster/with_predict/train/wiki_workloadAware_point.workload",  # cluster point 训练 workload。
        # "./prelogs/100GB/cluster/mix/with_predict/train/wiki_cluster_mix.workload",  # cluster mix 训练 workload。
        "./prelogs/100GB/uniform/mix/with_predict/train/wiki_uniform_mix.workload",  # uniform mix 训练 workload。
        
        # "./prelogs/100GB/cluster/mix/with_predict/predict/test.workload"
    ]  # 训练 workload 列表结束。

    predict_prelogs = [  # 预测 workload 列表。
        # "./prelogs/100GB/uniform/with_predict/predict/wiki_uniform_range.workload",  # uniform range 测试 workload。
        # "./prelogs/100GB/uniform/with_predict/predict/wiki_uniform_point.workload",  # uniform point 测试 workload。
        # "./prelogs/100GB/cluster/with_predict/predict/wiki_workloadAware.workload",  # cluster range 测试 workload。
        # "./prelogs/100GB/cluster/with_predict/predict/wiki_workloadAware_point.workload",  # cluster point 测试 workload。
        # "./prelogs/100GB/cluster/mix/with_predict/predict/wiki_cluster_mix.workload",  # cluster mix 测试 workload。
        "./prelogs/100GB/uniform/mix/with_predict/predict/wiki_uniform_mix.workload",  # uniform mix 测试 workload。
        # "./prelogs/100GB/cluster/mix/with_predict/predict/test.workload"
        
        # "./prelogs/100GB/cluster/mix/with_predict/predict/test.workload"
    ]  # 预测 workload 列表结束。

    run_workloads_in_parallel(
        directory,
        column,
        train_prelogs,
        predict_prelogs,
        max_files=max_files,
        file_offset=file_offset,
        dataset_name="wiki_spa",
        max_index_bytes= 85595112.375 / 0.62 * 64 / 38
    )

#  * 64 / 38