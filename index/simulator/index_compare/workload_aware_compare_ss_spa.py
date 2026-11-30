"""StoreSales / ss_ticket_number 列的 SPA-only workload-aware 实验入口。  # 对齐 workload_aware_compare_ss_qdtree.py。

该脚本复用同目录下 workload_aware_compare_spa.py 中的通用 replay/统计逻辑，  # 避免三份数据集重复维护同一套 SPA 评测函数。
这里只负责声明 StoreSales 的数据目录、索引列和 train/predict workload 列表。  # 结构与现有 qdtree dataset-specific 脚本一致。
"""

import os
import sys

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
if SCRIPT_DIR not in sys.path:
    sys.path.insert(0, SCRIPT_DIR)

from workload_aware_compare_spa import run_workloads_in_parallel


if __name__ == "__main__":
    directory = "/mydata/bigdata/data/StoreSales/"
    column = "ss_ticket_number"
    max_files = 10
    file_offset = 0

    train_prelogs = [
        "./prelogs/100GB/uniform/mix/with_predict/train/storesales_uniform_mix.workload",
    ]

    predict_prelogs = [
        "./prelogs/100GB/uniform/mix/with_predict/predict/storesales_uniform_mix.workload",
    ]

    run_workloads_in_parallel(
        directory,
        column,
        train_prelogs,
        predict_prelogs,
        max_files=max_files,
        file_offset=file_offset,
        dataset_name="ss_spa",
        max_index_bytes=73686808.5 / 0.62
    )
