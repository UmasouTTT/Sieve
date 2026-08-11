"""Maps / lon 列的 SPA-only workload-aware 实验入口。  # 对齐 workload_aware_compare_maps_qdtree.py。"""

import os  # 导入路径工具，用于把同目录加入模块搜索路径。
import sys  # 导入 sys，用于调整模块搜索路径。

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))  # 获取当前 index_compare 脚本目录。
if SCRIPT_DIR not in sys.path:  # 避免重复插入同目录路径。
    sys.path.insert(0, SCRIPT_DIR)  # 加入同目录，方便导入通用 SPA compare 模块。

from workload_aware_compare_spa import run_workloads_in_parallel  # 复用 SPA 的通用 train/predict 并行评测函数。


if __name__ == "__main__":  # 脚本直接运行时执行 Maps 默认实验。
    directory = "/mydata/bigdata/data/Maps/"  # Maps 数据集目录，与 maps_qdtree 脚本保持一致。
    column = "lon"  # Maps 实验使用 lon 列。
    max_files = 10  # 默认读取前 10 个 Parquet 文件，便于先跑通小规模实验。
    file_offset = 0  # 默认从第 0 个文件开始读取。

    train_prelogs = [  # 训练 workload 列表。
        # "./prelogs/my_new1/uniform/train/maps_uniform_range_train.workload",  # uniform range 训练 workload。
        # "./prelogs/my_new1/uniform/train/maps_uniform_point_train.workload",  # uniform point 训练 workload。
        # "./prelogs/my_new1/cluster/train/maps_workloadAware_range_train.workload",  # cluster range 训练 workload。
        # "./prelogs/my_new1/cluster/train/maps_workloadAware_point_train.workload",  # cluster point 训练 workload。
        # "./prelogs/my_new1/mix/train/maps_cluster_mix_train.workload",  # cluster mix 训练 workload。
        # "./prelogs/my_new1/mix/train/maps_uniform_mix_train.workload",  # uniform mix 训练 workload。
        
        
        # "./prelogs/100GB/uniform/with_predict/train/maps_uniform_range.workload",  # uniform range 训练 workload。
        # "./prelogs/100GB/uniform/with_predict/train/maps_uniform_point.workload",  # uniform point 训练 workload。
        # "./prelogs/100GB/cluster/with_predict/train/maps_workloadAware.workload",  # cluster range 训练 workload。
        # "./prelogs/100GB/cluster/with_predict/train/maps_workloadAware_point.workload",  # cluster point 训练 workload。
        "./prelogs/100GB/cluster/mix/with_predict/train/maps_cluster_mix.workload",  # cluster mix 训练 workload。
        "./prelogs/100GB/uniform/mix/with_predict/train/maps_uniform_mix.workload",  # uniform mix 训练 workload。
    ]  # 训练 workload 列表结束。

    predict_prelogs = [  # 预测 workload 列表。
        # "./prelogs/my_new1/uniform/test/maps_uniform_range_test.workload",  # uniform range 测试 workload。
        # "./prelogs/my_new1/uniform/test/maps_uniform_point_test.workload",  # uniform point 测试 workload。
        # "./prelogs/my_new1/cluster/test/maps_workloadAware_range_test.workload",  # cluster range 测试 workload。
        # "./prelogs/my_new1/cluster/test/maps_workloadAware_point_test.workload",  # cluster point 测试 workload。
        # "./prelogs/my_new1/mix/test/maps_cluster_mix_test.workload",  # cluster mix 测试 workload。
        # "./prelogs/my_new1/mix/test/maps_uniform_mix_test.workload",  # uniform mix 测试 workload。
        
        # "./prelogs/100GB/uniform/with_predict/predict/maps_uniform_range.workload",  # uniform range 测试 workload。
        # "./prelogs/100GB/uniform/with_predict/predict/maps_uniform_point.workload",  # uniform point 测试 workload。
        # "./prelogs/100GB/cluster/with_predict/predict/maps_workloadAware.workload",  # cluster range 测试 workload。
        # "./prelogs/100GB/cluster/with_predict/predict/maps_workloadAware_point.workload",  # cluster point 测试 workload。
        "./prelogs/100GB/cluster/mix/with_predict/predict/maps_cluster_mix.workload",  # cluster mix 测试 workload。
        "./prelogs/100GB/uniform/mix/with_predict/predict/maps_uniform_mix.workload",  # uniform mix 测试 workload。
    ]  # 预测 workload 列表结束。

    run_workloads_in_parallel(
        directory,
        column,
        train_prelogs,
        predict_prelogs,
        max_files=max_files,
        file_offset=file_offset,
        dataset_name="maps_spa",
        max_index_bytes=120067696 / 0.62 * 64 / 32
    )
# * 64 / 32