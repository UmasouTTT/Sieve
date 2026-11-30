"""Maps / lon 列的 SPA-only workload-aware 实验入口。  # 对齐 workload_aware_compare_maps_qdtree.py。"""

import os
import sys

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
if SCRIPT_DIR not in sys.path:
    sys.path.insert(0, SCRIPT_DIR)

from workload_aware_compare_spa import run_workloads_in_parallel


if __name__ == "__main__":
    directory = "/mydata/bigdata/data/Maps/"
    column = "lon"
    max_files = 10
    file_offset = 0

    train_prelogs = [
        
        
        "./prelogs/100GB/cluster/mix/with_predict/train/maps_cluster_mix.workload",
        "./prelogs/100GB/uniform/mix/with_predict/train/maps_uniform_mix.workload",
    ]

    predict_prelogs = [
        
        "./prelogs/100GB/cluster/mix/with_predict/predict/maps_cluster_mix.workload",
        "./prelogs/100GB/uniform/mix/with_predict/predict/maps_uniform_mix.workload",
    ]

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
